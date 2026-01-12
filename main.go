package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/joho/godotenv"
)

var cleanupRunning atomic.Bool

type RetentionConfig struct {
	Table         string
	TimestampCol  string
	RetentionDays int
}

type Config struct {
	DatabaseURL string
	BatchSize   int
	DryRun      bool
	Verbose     bool
	Interval    time.Duration
	Retentions  []RetentionConfig
}

func main() {
	// Load .env file if present (ignore error if not found)
	_ = godotenv.Load()

	cfg := loadConfig()

	if len(cfg.Retentions) == 0 {
		log.Fatal("No retention configs provided. Set RETENTION env var")
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Handle graceful shutdown in a separate goroutine
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)
	go func() {
		sig := <-sigChan
		log.Printf("Received signal %v, shutting down gracefully...", sig)
		cancel()
	}()

	pool, err := pgxpool.New(ctx, cfg.DatabaseURL)
	if err != nil {
		log.Fatalf("Failed to connect to database: %v", err)
	}
	defer pool.Close()

	if err := pool.Ping(ctx); err != nil {
		log.Fatalf("Failed to ping database: %v", err)
	}

	log.Println("Connected to database")
	log.Printf("Running cleanup every %s", cfg.Interval)

	if cfg.DryRun {
		log.Println("DRY RUN MODE - No data will be deleted")
	}

	// Run immediately on startup
	runCleanup(ctx, pool, cfg)

	// Schedule periodic runs
	ticker := time.NewTicker(cfg.Interval)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			runCleanup(ctx, pool, cfg)
		case <-ctx.Done():
			log.Println("Shutdown complete")
			return
		}
	}
}

func runCleanup(ctx context.Context, pool *pgxpool.Pool, cfg Config) {
	if !cleanupRunning.CompareAndSwap(false, true) {
		log.Println("Cleanup already running, skipping this run")
		return
	}
	defer cleanupRunning.Store(false)

	log.Println("Starting cleanup run...")

	for _, retention := range cfg.Retentions {
		select {
		case <-ctx.Done():
			log.Println("Cleanup interrupted by shutdown")
			return
		default:
			if err := processTable(ctx, pool, retention, cfg); err != nil {
				log.Printf("Error processing table %s: %v", retention.Table, err)
			}
		}
	}

	log.Println("Cleanup run completed")
}

func loadConfig() Config {
	cfg := Config{}

	cfg.DatabaseURL = os.Getenv("DATABASE_URL")
	if cfg.DatabaseURL == "" {
		log.Fatal("DATABASE_URL environment variable is required")
	}

	cfg.BatchSize = getEnvInt("BATCH_SIZE", 10000)
	cfg.DryRun = getEnvBool("DRY_RUN", false)
	cfg.Verbose = getEnvBool("VERBOSE", false)

	intervalStr := os.Getenv("INTERVAL")
	if intervalStr == "" {
		intervalStr = "1h"
	}
	interval, err := time.ParseDuration(intervalStr)
	if err != nil {
		log.Fatalf("Invalid INTERVAL value '%s': %v", intervalStr, err)
	}
	cfg.Interval = interval

	// Parse RETENTION env var
	// Format: table:column:duration,table:column:duration,...
	retentionStr := os.Getenv("RETENTION")
	if retentionStr != "" {
		configs := strings.Split(retentionStr, ",")
		for _, r := range configs {
			r = strings.TrimSpace(r)
			if r == "" {
				continue
			}
			rc, err := parseRetentionConfig(r)
			if err != nil {
				log.Fatalf("Invalid retention config '%s': %v", r, err)
			}
			cfg.Retentions = append(cfg.Retentions, rc)
		}
	}

	return cfg
}

func getEnvInt(key string, defaultVal int) int {
	val := os.Getenv(key)
	if val == "" {
		return defaultVal
	}
	i, err := strconv.Atoi(val)
	if err != nil {
		log.Printf("Warning: invalid %s value '%s', using default %d", key, val, defaultVal)
		return defaultVal
	}
	return i
}

func getEnvBool(key string, defaultVal bool) bool {
	val := os.Getenv(key)
	if val == "" {
		return defaultVal
	}
	val = strings.ToLower(val)
	return val == "true" || val == "1" || val == "yes"
}

func parseRetentionConfig(s string) (RetentionConfig, error) {
	parts := strings.Split(s, ":")
	if len(parts) != 3 {
		return RetentionConfig{}, fmt.Errorf("expected format table:column:duration, got %s", s)
	}

	table := strings.TrimSpace(parts[0])
	col := strings.TrimSpace(parts[1])
	duration := strings.TrimSpace(parts[2])

	days, err := parseDuration(duration)
	if err != nil {
		return RetentionConfig{}, err
	}

	return RetentionConfig{
		Table:         table,
		TimestampCol:  col,
		RetentionDays: days,
	}, nil
}

// tableIdentifier converts a table name (optionally schema-qualified) to a pgx.Identifier
// e.g., "logs" -> {"logs"}, "pm.logs" -> {"pm", "logs"}
func tableIdentifier(table string) pgx.Identifier {
	parts := strings.Split(table, ".")
	return pgx.Identifier(parts)
}

func parseDuration(s string) (int, error) {
	s = strings.ToLower(strings.TrimSpace(s))

	if len(s) < 2 {
		return 0, fmt.Errorf("invalid duration format: %s", s)
	}

	unit := s[len(s)-1:]
	valueStr := s[:len(s)-1]

	// Handle multi-char units like "mo" for months
	if strings.HasSuffix(s, "mo") {
		unit = "mo"
		valueStr = s[:len(s)-2]
	}

	value, err := strconv.Atoi(valueStr)
	if err != nil {
		return 0, fmt.Errorf("invalid number in duration: %s", s)
	}

	switch unit {
	case "d":
		return value, nil
	case "w":
		return value * 7, nil
	case "mo":
		return value * 30, nil
	case "m":
		return value * 30, nil // m = months
	case "y":
		return value * 365, nil
	default:
		return 0, fmt.Errorf("unknown duration unit: %s (use d=days, w=weeks, m/mo=months, y=years)", unit)
	}
}

func processTable(ctx context.Context, pool *pgxpool.Pool, retention RetentionConfig, cfg Config) error {
	cutoffTime := time.Now().AddDate(0, 0, -retention.RetentionDays)

	log.Printf("Processing table: %s", retention.Table)
	log.Printf("  Retention: %d days (cutoff: %s)", retention.RetentionDays, cutoffTime.Format(time.RFC3339))
	log.Printf("  Timestamp column: %s", retention.TimestampCol)

	// Get count of rows to delete
	tableIdent := tableIdentifier(retention.Table)
	countQuery := fmt.Sprintf(
		`SELECT COUNT(*) FROM %s WHERE %s < $1`,
		tableIdent.Sanitize(),
		pgx.Identifier{retention.TimestampCol}.Sanitize(),
	)

	var totalCount int64
	if err := pool.QueryRow(ctx, countQuery, cutoffTime).Scan(&totalCount); err != nil {
		return fmt.Errorf("failed to count rows: %w", err)
	}

	log.Printf("  Rows to delete: %d", totalCount)

	if cfg.DryRun {
		log.Printf("  [DRY RUN] Would delete %d rows", totalCount)
		return nil
	}

	if totalCount == 0 {
		log.Printf("  No rows to delete")
		return nil
	}

	// Delete in batches using ctid for efficient pagination
	deleted := int64(0)
	startTime := time.Now()

	for deleted < totalCount {
		// Check for context cancellation
		select {
		case <-ctx.Done():
			log.Printf("  Interrupted: deleted %d/%d rows before shutdown", deleted, totalCount)
			return ctx.Err()
		default:
		}

		// Use a subquery with LIMIT for batch deletion
		// This is more efficient than OFFSET for large deletes
		deleteQuery := fmt.Sprintf(
			`DELETE FROM %s
			 WHERE ctid IN (
				 SELECT ctid FROM %s
				 WHERE %s < $1
				 LIMIT $2
			 )`,
			tableIdent.Sanitize(),
			tableIdent.Sanitize(),
			pgx.Identifier{retention.TimestampCol}.Sanitize(),
		)

		result, err := pool.Exec(ctx, deleteQuery, cutoffTime, cfg.BatchSize)
		if err != nil {
			return fmt.Errorf("failed to delete batch: %w", err)
		}

		rowsAffected := result.RowsAffected()
		if rowsAffected == 0 {
			break
		}

		deleted += rowsAffected

		log.Printf("  Deleted %d/%d rows so far", deleted, totalCount)

		if cfg.Verbose {
			elapsed := time.Since(startTime)
			rate := float64(deleted) / elapsed.Seconds()
			remaining := float64(totalCount-deleted) / rate
			log.Printf("  Progress: %d/%d (%.1f%%) - %.0f rows/sec - ETA: %s",
				deleted, totalCount,
				float64(deleted)/float64(totalCount)*100,
				rate,
				time.Duration(remaining*float64(time.Second)).Round(time.Second),
			)
		}
	}

	elapsed := time.Since(startTime)
	rate := float64(deleted) / elapsed.Seconds()

	log.Printf("  Completed: deleted %d rows in %s (%.0f rows/sec)", deleted, elapsed.Round(time.Millisecond), rate)

	return nil
}

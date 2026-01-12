package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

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
	Retentions  []RetentionConfig
}

func main() {
	cfg := parseFlags()

	if len(cfg.Retentions) == 0 {
		log.Fatal("No retention configs provided. Use -retention flag")
	}

	ctx := context.Background()

	pool, err := pgxpool.New(ctx, cfg.DatabaseURL)
	if err != nil {
		log.Fatalf("Failed to connect to database: %v", err)
	}
	defer pool.Close()

	if err := pool.Ping(ctx); err != nil {
		log.Fatalf("Failed to ping database: %v", err)
	}

	log.Println("Connected to database")

	if cfg.DryRun {
		log.Println("DRY RUN MODE - No data will be deleted")
	}

	for _, retention := range cfg.Retentions {
		if err := processTable(ctx, pool, retention, cfg); err != nil {
			log.Printf("Error processing table %s: %v", retention.Table, err)
		}
	}

	log.Println("Data cleanup completed")
}

func parseFlags() Config {
	cfg := Config{}

	flag.StringVar(&cfg.DatabaseURL, "db", os.Getenv("DATABASE_URL"), "PostgreSQL connection string")
	flag.IntVar(&cfg.BatchSize, "batch", 10000, "Batch size for deletes")
	flag.BoolVar(&cfg.DryRun, "dry-run", false, "Show what would be deleted without deleting")
	flag.BoolVar(&cfg.Verbose, "verbose", false, "Enable verbose logging")

	var retentionFlags multiFlag
	flag.Var(&retentionFlags, "retention", "Retention config: table:column:duration (e.g., logs:timestamp:30d, events:created_at:1y)")

	flag.Parse()

	if cfg.DatabaseURL == "" {
		log.Fatal("Database URL required. Use -db flag or DATABASE_URL env var")
	}

	for _, r := range retentionFlags {
		rc, err := parseRetentionConfig(r)
		if err != nil {
			log.Fatalf("Invalid retention config '%s': %v", r, err)
		}
		cfg.Retentions = append(cfg.Retentions, rc)
	}

	return cfg
}

type multiFlag []string

func (m *multiFlag) String() string {
	return strings.Join(*m, ", ")
}

func (m *multiFlag) Set(value string) error {
	*m = append(*m, value)
	return nil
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
	countQuery := fmt.Sprintf(
		`SELECT COUNT(*) FROM %s WHERE %s < $1`,
		pgx.Identifier{retention.Table}.Sanitize(),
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
		// Use a subquery with LIMIT for batch deletion
		// This is more efficient than OFFSET for large deletes
		deleteQuery := fmt.Sprintf(
			`DELETE FROM %s
			 WHERE ctid IN (
				 SELECT ctid FROM %s
				 WHERE %s < $1
				 LIMIT $2
			 )`,
			pgx.Identifier{retention.Table}.Sanitize(),
			pgx.Identifier{retention.Table}.Sanitize(),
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

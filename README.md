# dataclean

`dataclean` is a small Postgres cleanup daemon that periodically deletes rows older than a configured retention window.

## Configuration

Set configuration via environment variables (see `.env.example`):

- `DATABASE_URL` (required): Postgres connection string.
- `RETENTION` (required): Comma-separated retention rules in the form `table:timestamp_column:duration`.
  - Examples: `logs:created_at:30d`, `pm.logs:created_at:90d`
  - Duration units: `d` (days), `w` (weeks), `m`/`mo` (months, treated as 30 days), `y` (years, treated as 365 days)
- `INTERVAL` (default `1h`): How often to run cleanup (Go duration, e.g. `30m`, `24h`).
- `BATCH_SIZE` (default `10000`): Delete batch size.
- `DRY_RUN` (default `false`): If `true`, logs what would be deleted without deleting.
- `VERBOSE` (default `false`): If `true`, prints progress/ETA during deletes.

## Run

From source:

```bash
go build -o dataclean .
DATABASE_URL=postgres://... RETENTION=logs:created_at:30d ./dataclean
```

With an env file:

```bash
cp .env.example .env
./dataclean
```

On startup, `dataclean` runs once immediately, then repeats every `INTERVAL`. If a run is still in progress, the next tick is skipped.

## Docker

Build:

```bash
docker build -t dataclean .
```

Run:

```bash
docker run --rm --env-file .env dataclean
```

## Notes

- Deletes are performed in batches using `ctid` to avoid `OFFSET` scans on large tables.
- Use `DRY_RUN=true` first to validate retention rules before enabling deletes.

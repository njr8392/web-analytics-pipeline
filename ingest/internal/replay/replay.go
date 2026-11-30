// Package replay copies daily GA4 event tables from a source dataset into a raw
// dataset, one table per day, as if each day's data had just arrived.
//
// Each day is written with CREATE OR REPLACE TABLE, so running the same day twice
// replaces the table instead of duplicating rows (the load is idempotent).
package replay

import (
	"context"
	"fmt"
	"regexp"
	"sync"
	"time"
)

// Runner runs one SQL statement and reports what it cost. The BigQuery
// implementation lives in internal/bq; tests use a fake.
type Runner interface {
	Run(ctx context.Context, sql string) (Stats, error)
}

// Stats describes a finished job.
type Stats struct {
	BytesProcessed int64
}

// Config says where to read from and where to write.
type Config struct {
	SourceProject string
	SourceDataset string
	DestProject   string
	DestDataset   string
	TablePrefix   string // "events_" for GA4 daily tables

	Concurrency int           // days processed at the same time (>= 1)
	MaxAttempts int           // tries per day, including the first (>= 1)
	Backoff     time.Duration // wait before retry 2; doubles each retry
}

// Result is the outcome for one day.
type Result struct {
	Day      time.Time
	Attempts int
	Stats    Stats
	Err      error
	Duration time.Duration
}

var (
	projectRe = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_-]*$`)
	datasetRe = regexp.MustCompile(`^[A-Za-z0-9_]+$`)
	prefixRe  = regexp.MustCompile(`^[A-Za-z0-9_]*$`)
)

// Validate checks the config. The names go straight into SQL, so they are
// restricted to characters BigQuery allows in identifiers.
func (c Config) Validate() error {
	if !projectRe.MatchString(c.SourceProject) || !projectRe.MatchString(c.DestProject) {
		return fmt.Errorf("invalid project id (source %q, destination %q)", c.SourceProject, c.DestProject)
	}
	if !datasetRe.MatchString(c.SourceDataset) || !datasetRe.MatchString(c.DestDataset) {
		return fmt.Errorf("invalid dataset name (source %q, destination %q)", c.SourceDataset, c.DestDataset)
	}
	if !prefixRe.MatchString(c.TablePrefix) {
		return fmt.Errorf("invalid table prefix %q", c.TablePrefix)
	}
	if c.Concurrency < 1 {
		return fmt.Errorf("concurrency must be at least 1, got %d", c.Concurrency)
	}
	if c.MaxAttempts < 1 {
		return fmt.Errorf("attempts must be at least 1, got %d", c.MaxAttempts)
	}
	return nil
}

// BuildSQL returns the statement that copies one day's table.
func BuildSQL(c Config, day time.Time) string {
	suffix := day.Format("20060102")
	return fmt.Sprintf(
		"CREATE OR REPLACE TABLE `%s.%s.%s%s` AS\nSELECT * FROM `%s.%s.%s%s`",
		c.DestProject, c.DestDataset, c.TablePrefix, suffix,
		c.SourceProject, c.SourceDataset, c.TablePrefix, suffix,
	)
}

// Run copies every day in days, up to cfg.Concurrency at a time. One day
// failing does not stop the others. Results are returned in the same order as days.
// Call cfg.Validate first.
func Run(ctx context.Context, r Runner, cfg Config, days []time.Time) []Result {
	results := make([]Result, len(days))
	sem := make(chan struct{}, cfg.Concurrency)
	var wg sync.WaitGroup

	for i, d := range days {
		sem <- struct{}{} // wait for a free slot
		wg.Add(1)
		go func(i int, d time.Time) {
			defer wg.Done()
			defer func() { <-sem }()
			results[i] = replayDay(ctx, r, cfg, d)
		}(i, d)
	}
	wg.Wait()
	return results
}

// replayDay runs one day, retrying on any error except cancellation.
//
// Known simplification: a permanent error (for example a source table that does
// not exist) is retried too. Telling transient errors from permanent ones needs the
// BigQuery client's error types and is a planned follow-up.
func replayDay(ctx context.Context, r Runner, cfg Config, day time.Time) Result {
	start := time.Now()
	sql := BuildSQL(cfg, day)
	res := Result{Day: day}

	for attempt := 1; attempt <= cfg.MaxAttempts; attempt++ {
		res.Attempts = attempt
		stats, err := r.Run(ctx, sql)
		if err == nil {
			res.Stats = stats
			res.Err = nil
			break
		}
		res.Err = err
		if ctx.Err() != nil || attempt == cfg.MaxAttempts {
			break
		}
		select {
		case <-time.After(cfg.Backoff * time.Duration(1<<(attempt-1))):
		case <-ctx.Done():
		}
	}

	res.Duration = time.Since(start)
	return res
}

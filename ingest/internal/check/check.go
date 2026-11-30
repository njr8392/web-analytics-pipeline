// Package check verifies that copied daily tables in the raw dataset match their
// source tables: the table exists, it is not empty, the row count is the same, and the
// schema is the same. It reads table metadata only, so a check scans no data.
package check

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/njr8392/web-analytics-pipeline/ingest/internal/replay"
)

// TableInfo is what the checker needs to know about one table.
type TableInfo struct {
	Exists bool
	Rows   int64
	// Fields lists every field as "path:TYPE" or "path:TYPE:REPEATED", including
	// nested fields (for example "event_params.key:STRING"), in schema order.
	Fields []string
}

// Inspector reads table metadata. The BigQuery implementation lives in
// internal/bq; tests use a fake. A missing table is not an error: it returns
// TableInfo{Exists: false}.
type Inspector interface {
	Inspect(ctx context.Context, project, dataset, table string) (TableInfo, error)
}

// Finding is the result for one day.
type Finding struct {
	Day        time.Time
	Table      string
	DestRows   int64
	SourceRows int64
	Problems   []string // empty when the day is healthy
	Err        error    // set when the metadata could not be read at all
}

// OK reports whether the day passed every check.
func (f Finding) OK() bool { return f.Err == nil && len(f.Problems) == 0 }

// Run checks every day in days, up to cfg.Concurrency at a time. Results are
// returned in the same order as days. Call cfg.Validate first.
func Run(ctx context.Context, in Inspector, cfg replay.Config, days []time.Time) []Finding {
	findings := make([]Finding, len(days))
	sem := make(chan struct{}, cfg.Concurrency)
	var wg sync.WaitGroup

	for i, d := range days {
		sem <- struct{}{}
		wg.Add(1)
		go func(i int, d time.Time) {
			defer wg.Done()
			defer func() { <-sem }()
			findings[i] = checkDay(ctx, in, cfg, d)
		}(i, d)
	}
	wg.Wait()
	return findings
}

func checkDay(ctx context.Context, in Inspector, cfg replay.Config, day time.Time) Finding {
	table := cfg.TablePrefix + day.Format("20060102")
	f := Finding{Day: day, Table: table}

	dest, err := in.Inspect(ctx, cfg.DestProject, cfg.DestDataset, table)
	if err != nil {
		f.Err = err
		return f
	}
	src, err := in.Inspect(ctx, cfg.SourceProject, cfg.SourceDataset, table)
	if err != nil {
		f.Err = err
		return f
	}

	f.DestRows, f.SourceRows = dest.Rows, src.Rows
	f.Problems = compare(dest, src)
	return f
}

// compare returns a plain-English list of everything wrong with dest, given src.
func compare(dest, src TableInfo) []string {
	if !dest.Exists {
		return []string{"table is missing from the destination dataset"}
	}
	if !src.Exists {
		return []string{"source table not found, so it cannot be compared"}
	}

	var problems []string
	if dest.Rows == 0 {
		problems = append(problems, "destination table is empty")
	}
	if dest.Rows != src.Rows {
		problems = append(problems, fmt.Sprintf(
			"row count mismatch: destination has %d rows, source has %d", dest.Rows, src.Rows))
	}

	missing := notIn(src.Fields, dest.Fields)
	extra := notIn(dest.Fields, src.Fields)
	if len(missing) > 0 || len(extra) > 0 {
		problems = append(problems, fmt.Sprintf(
			"schema differs: missing from destination [%s]; extra in destination [%s]",
			summarize(missing), summarize(extra)))
	}
	return problems
}

// notIn returns the items of a that are not in b, in order.
func notIn(a, b []string) []string {
	seen := make(map[string]bool, len(b))
	for _, x := range b {
		seen[x] = true
	}
	var out []string
	for _, x := range a {
		if !seen[x] {
			out = append(out, x)
		}
	}
	return out
}

// summarize joins up to five items and says how many more there were.
func summarize(items []string) string {
	const limit = 5
	if len(items) <= limit {
		return strings.Join(items, ", ")
	}
	return fmt.Sprintf("%s, and %d more", strings.Join(items[:limit], ", "), len(items)-limit)
}

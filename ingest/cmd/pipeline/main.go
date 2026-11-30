// Command pipeline is the ingestion tool for the web analytics project.
//
// Usage:
//
//	pipeline replay --project <id> --from 2020-12-01 [--to 2020-12-31] [flags]
//
// replay copies each day's GA4 events table from the public sample dataset into
// your own raw dataset (default "raw"), as if that day's data had just arrived.
// Running a day twice replaces it, so reruns never create duplicates.
package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"time"

	"github.com/njr8392/web-analytics-pipeline/ingest/internal/bq"
	"github.com/njr8392/web-analytics-pipeline/ingest/internal/dates"
	"github.com/njr8392/web-analytics-pipeline/ingest/internal/replay"
)

const (
	defaultSourceProject = "bigquery-public-data"
	defaultSourceDataset = "ga4_obfuscated_sample_ecommerce"
)

// The public sample only has these days; anything else fails fast instead of
// producing a confusing "table not found" from BigQuery.
var (
	sampleFirst = time.Date(2020, 11, 1, 0, 0, 0, 0, time.UTC)
	sampleLast  = time.Date(2021, 1, 31, 0, 0, 0, 0, time.UTC)
)

func main() {
	if len(os.Args) < 2 {
		usage()
		os.Exit(2)
	}
	switch os.Args[1] {
	case "replay":
		os.Exit(runReplay(os.Args[2:]))
	default:
		fmt.Fprintf(os.Stderr, "unknown command %q\n\n", os.Args[1])
		usage()
		os.Exit(2)
	}
}

func usage() {
	fmt.Fprintln(os.Stderr, "usage: pipeline replay --project <id> --from YYYY-MM-DD [--to YYYY-MM-DD] [flags]")
}

func runReplay(args []string) int {
	fs := flag.NewFlagSet("replay", flag.ContinueOnError)
	project := fs.String("project", os.Getenv("GCP_PROJECT"), "your Google Cloud project id (default: $GCP_PROJECT)")
	destDataset := fs.String("dest-dataset", "raw", "dataset to write into (must already exist)")
	srcProject := fs.String("source-project", defaultSourceProject, "project holding the source tables")
	srcDataset := fs.String("source-dataset", defaultSourceDataset, "dataset holding the source tables")
	from := fs.String("from", "", "first date to copy, YYYY-MM-DD (required)")
	to := fs.String("to", "", "last date to copy, YYYY-MM-DD (default: same as --from)")
	concurrency := fs.Int("concurrency", 4, "days copied at the same time")
	attempts := fs.Int("attempts", 3, "tries per day, including the first")
	location := fs.String("location", "US", "BigQuery location of both datasets")
	dryRun := fs.Bool("dry-run", false, "print the SQL for each day without running it")
	if err := fs.Parse(args); err != nil {
		return 2
	}

	if *project == "" {
		fmt.Fprintln(os.Stderr, "error: pass --project or set GCP_PROJECT")
		return 2
	}
	if *from == "" {
		fmt.Fprintln(os.Stderr, "error: --from is required")
		return 2
	}
	if *to == "" {
		*to = *from
	}

	start, err := dates.Parse(*from)
	if err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		return 2
	}
	end, err := dates.Parse(*to)
	if err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		return 2
	}
	days, err := dates.Range(start, end)
	if err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		return 2
	}
	if *srcProject == defaultSourceProject && *srcDataset == defaultSourceDataset {
		if start.Before(sampleFirst) || end.After(sampleLast) {
			fmt.Fprintf(os.Stderr, "error: the public sample only covers %s to %s\n",
				sampleFirst.Format(dates.Layout), sampleLast.Format(dates.Layout))
			return 2
		}
	}

	cfg := replay.Config{
		SourceProject: *srcProject,
		SourceDataset: *srcDataset,
		DestProject:   *project,
		DestDataset:   *destDataset,
		TablePrefix:   "events_",
		Concurrency:   *concurrency,
		MaxAttempts:   *attempts,
		Backoff:       2 * time.Second,
	}
	if err := cfg.Validate(); err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		return 2
	}

	if *dryRun {
		for _, d := range days {
			fmt.Printf("-- %s\n%s;\n\n", d.Format(dates.Layout), replay.BuildSQL(cfg, d))
		}
		return 0
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()

	runner, err := bq.New(ctx, *project, *location)
	if err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		return 1
	}
	defer runner.Close()

	fmt.Printf("copying %d day(s) from %s.%s into %s.%s\n",
		len(days), cfg.SourceProject, cfg.SourceDataset, cfg.DestProject, cfg.DestDataset)

	results := replay.Run(ctx, runner, cfg, days)

	failed := 0
	var totalBytes int64
	for _, r := range results {
		if r.Err != nil {
			failed++
			fmt.Printf("%s  FAILED after %d attempt(s): %v\n", r.Day.Format(dates.Layout), r.Attempts, r.Err)
			continue
		}
		totalBytes += r.Stats.BytesProcessed
		fmt.Printf("%s  ok  attempts=%d  bytes=%d  took=%s\n",
			r.Day.Format(dates.Layout), r.Attempts, r.Stats.BytesProcessed, r.Duration.Round(time.Millisecond))
	}
	fmt.Printf("done: %d ok, %d failed, %d bytes processed\n", len(results)-failed, failed, totalBytes)

	if failed > 0 {
		return 1
	}
	return 0
}

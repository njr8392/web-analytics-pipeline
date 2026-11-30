// Command pipeline is the ingestion tool for the web analytics project.
//
// Usage:
//
//	pipeline replay --project <id> --from 2020-12-01 [--to 2020-12-31] [flags]
//	pipeline check  --project <id> --from 2020-12-01 [--to 2020-12-31] [flags]
//
// replay copies each day's GA4 events table from the public sample dataset into
// your own raw dataset (default "raw"), as if that day's data had just arrived.
// Running a day twice replaces it, so reruns never create duplicates.
//
// check compares each copied day with its source table: the table exists, is not
// empty, and has the same row count and schema. It exits non-zero if any day fails,
// so a scheduler can alert on it. It reads table metadata only and scans no data.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"time"

	"github.com/njr8392/web-analytics-pipeline/ingest/internal/bq"
	"github.com/njr8392/web-analytics-pipeline/ingest/internal/check"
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
	case "check":
		os.Exit(runCheck(os.Args[2:]))
	case "freshness":
		os.Exit(runFreshness(os.Args[2:]))
	default:
		fmt.Fprintf(os.Stderr, "unknown command %q\n\n", os.Args[1])
		usage()
		os.Exit(2)
	}
}

func usage() {
	fmt.Fprintln(os.Stderr, "usage:")
	fmt.Fprintln(os.Stderr, "  pipeline replay --project <id> --from YYYY-MM-DD [--to YYYY-MM-DD] [flags]")
	fmt.Fprintln(os.Stderr, "  pipeline check  --project <id> --from YYYY-MM-DD [--to YYYY-MM-DD] [flags]")
	fmt.Fprintln(os.Stderr, "  pipeline freshness --project <id> --expect-through YYYY-MM-DD|yesterday [flags]")
}

// common holds the flags shared by every command.
type common struct {
	project     *string
	destDataset *string
	srcProject  *string
	srcDataset  *string
	location    *string
	from        *string
	to          *string
	concurrency *int
}

func registerCommon(fs *flag.FlagSet) *common {
	return &common{
		project:     fs.String("project", os.Getenv("GCP_PROJECT"), "your Google Cloud project id (default: $GCP_PROJECT)"),
		destDataset: fs.String("dest-dataset", "raw", "dataset holding the copied tables"),
		srcProject:  fs.String("source-project", defaultSourceProject, "project holding the source tables"),
		srcDataset:  fs.String("source-dataset", defaultSourceDataset, "dataset holding the source tables"),
		location:    fs.String("location", "US", "BigQuery location of both datasets"),
		from:        fs.String("from", "", "first date, YYYY-MM-DD (required)"),
		to:          fs.String("to", "", "last date, YYYY-MM-DD (default: same as --from)"),
		concurrency: fs.Int("concurrency", 4, "days processed at the same time"),
	}
}

// resolve validates the shared flags and returns the config and the days to process.
func (c *common) resolve(attempts int) (replay.Config, []time.Time, error) {
	if *c.project == "" {
		return replay.Config{}, nil, errors.New("pass --project or set GCP_PROJECT")
	}
	if *c.from == "" {
		return replay.Config{}, nil, errors.New("--from is required")
	}
	to := *c.to
	if to == "" {
		to = *c.from
	}

	start, err := dates.Parse(*c.from)
	if err != nil {
		return replay.Config{}, nil, err
	}
	end, err := dates.Parse(to)
	if err != nil {
		return replay.Config{}, nil, err
	}
	days, err := dates.Range(start, end)
	if err != nil {
		return replay.Config{}, nil, err
	}
	if *c.srcProject == defaultSourceProject && *c.srcDataset == defaultSourceDataset {
		if start.Before(sampleFirst) || end.After(sampleLast) {
			return replay.Config{}, nil, fmt.Errorf("the public sample only covers %s to %s",
				sampleFirst.Format(dates.Layout), sampleLast.Format(dates.Layout))
		}
	}

	cfg := replay.Config{
		SourceProject: *c.srcProject,
		SourceDataset: *c.srcDataset,
		DestProject:   *c.project,
		DestDataset:   *c.destDataset,
		TablePrefix:   "events_",
		Concurrency:   *c.concurrency,
		MaxAttempts:   attempts,
		Backoff:       2 * time.Second,
	}
	if err := cfg.Validate(); err != nil {
		return replay.Config{}, nil, err
	}
	return cfg, days, nil
}

func runReplay(args []string) int {
	fs := flag.NewFlagSet("replay", flag.ContinueOnError)
	c := registerCommon(fs)
	attempts := fs.Int("attempts", 3, "tries per day, including the first")
	dryRun := fs.Bool("dry-run", false, "print the SQL for each day without running it")
	if err := fs.Parse(args); err != nil {
		return 2
	}

	cfg, days, err := c.resolve(*attempts)
	if err != nil {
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

	runner, err := bq.New(ctx, cfg.DestProject, *c.location)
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

func runCheck(args []string) int {
	fs := flag.NewFlagSet("check", flag.ContinueOnError)
	c := registerCommon(fs)
	if err := fs.Parse(args); err != nil {
		return 2
	}

	cfg, days, err := c.resolve(1)
	if err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		return 2
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()

	inspector, err := bq.NewInspector(ctx, cfg.DestProject)
	if err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		return 1
	}
	defer inspector.Close()

	fmt.Printf("checking %d day(s): %s.%s against %s.%s\n",
		len(days), cfg.DestProject, cfg.DestDataset, cfg.SourceProject, cfg.SourceDataset)

	findings := check.Run(ctx, inspector, cfg, days)

	failed := 0
	for _, f := range findings {
		day := f.Day.Format(dates.Layout)
		switch {
		case f.Err != nil:
			failed++
			fmt.Printf("%s  ERROR  %v\n", day, f.Err)
		case !f.OK():
			failed++
			fmt.Printf("%s  FAILED\n", day)
			for _, p := range f.Problems {
				fmt.Printf("    - %s\n", p)
			}
		default:
			fmt.Printf("%s  ok  rows=%d\n", day, f.DestRows)
		}
	}
	fmt.Printf("done: %d ok, %d failed\n", len(findings)-failed, failed)

	if failed > 0 {
		return 1
	}
	return 0
}

func runFreshness(args []string) int {
	fs := flag.NewFlagSet("freshness", flag.ContinueOnError)
	project := fs.String("project", os.Getenv("GCP_PROJECT"), "your Google Cloud project id (default: $GCP_PROJECT)")
	dataset := fs.String("dest-dataset", "raw", "dataset holding the copied tables")
	expect := fs.String("expect-through", "", "newest day that should exist: YYYY-MM-DD or \"yesterday\" (required)")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if *project == "" {
		fmt.Fprintln(os.Stderr, "error: pass --project or set GCP_PROJECT")
		return 2
	}
	if *expect == "" {
		fmt.Fprintln(os.Stderr, "error: --expect-through is required")
		return 2
	}
	expectThrough, err := check.ParseExpect(*expect, time.Now())
	if err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		return 2
	}
	cfg := replay.Config{
		SourceProject: defaultSourceProject, SourceDataset: defaultSourceDataset,
		DestProject: *project, DestDataset: *dataset,
		TablePrefix: "events_", Concurrency: 1, MaxAttempts: 1,
	}
	if err := cfg.Validate(); err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		return 2
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()

	lister, err := bq.NewLister(ctx, cfg.DestProject)
	if err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		return 1
	}
	defer lister.Close()

	res, err := check.Freshness(ctx, lister, cfg.DestProject, cfg.DestDataset, cfg.TablePrefix, expectThrough)
	if err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		return 1
	}
	if res.Tables > 0 {
		fmt.Printf("%d daily table(s) in %s.%s, %s to %s\n", res.Tables, cfg.DestProject, cfg.DestDataset,
			res.Oldest.Format(dates.Layout), res.Newest.Format(dates.Layout))
	}
	if res.OK() {
		fmt.Printf("fresh: latest day %s, expected through %s\n", res.Newest.Format(dates.Layout), expectThrough.Format(dates.Layout))
		return 0
	}
	for _, p := range res.Problems {
		fmt.Printf("STALE: %s\n", p)
	}
	return 1
}

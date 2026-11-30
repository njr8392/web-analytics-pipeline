// Package bq runs SQL on BigQuery. It is the only package that imports the
// BigQuery client, so the rest of the code can be tested without it.
package bq

import (
	"context"
	"fmt"

	"cloud.google.com/go/bigquery"

	"github.com/njr8392/web-analytics-pipeline/ingest/internal/replay"
)

// Runner implements replay.Runner on BigQuery.
type Runner struct {
	client   *bigquery.Client
	location string
}

var _ replay.Runner = (*Runner)(nil)

// New connects with your application-default credentials
// (gcloud auth application-default login). No key files are used.
func New(ctx context.Context, project, location string) (*Runner, error) {
	c, err := bigquery.NewClient(ctx, project)
	if err != nil {
		return nil, fmt.Errorf("create bigquery client: %w", err)
	}
	return &Runner{client: c, location: location}, nil
}

// Close releases the client.
func (r *Runner) Close() error { return r.client.Close() }

// Run executes one statement and waits for it to finish.
func (r *Runner) Run(ctx context.Context, sql string) (replay.Stats, error) {
	q := r.client.Query(sql)
	q.Location = r.location

	job, err := q.Run(ctx)
	if err != nil {
		return replay.Stats{}, fmt.Errorf("start job: %w", err)
	}
	status, err := job.Wait(ctx)
	if err != nil {
		return replay.Stats{}, fmt.Errorf("wait for job %s: %w", job.ID(), err)
	}
	if err := status.Err(); err != nil {
		return replay.Stats{}, fmt.Errorf("job %s failed: %w", job.ID(), err)
	}

	var processed int64
	if status.Statistics != nil {
		processed = status.Statistics.TotalBytesProcessed
	}
	return replay.Stats{BytesProcessed: processed}, nil
}

package bq

import (
	"context"
	"fmt"

	"cloud.google.com/go/bigquery"
	"google.golang.org/api/iterator"

	"github.com/njr8392/web-analytics-pipeline/ingest/internal/check"
)

// Lister implements check.Lister by listing table names (metadata only, free).
type Lister struct {
	client *bigquery.Client
}

var _ check.Lister = (*Lister)(nil)

// NewLister connects with your application-default credentials.
func NewLister(ctx context.Context, project string) (*Lister, error) {
	c, err := bigquery.NewClient(ctx, project)
	if err != nil {
		return nil, fmt.Errorf("create bigquery client: %w", err)
	}
	return &Lister{client: c}, nil
}

// Close releases the client.
func (l *Lister) Close() error { return l.client.Close() }

// ListTables returns the table IDs in a dataset.
func (l *Lister) ListTables(ctx context.Context, project, dataset string) ([]string, error) {
	it := l.client.DatasetInProject(project, dataset).Tables(ctx)
	var names []string
	for {
		t, err := it.Next()
		if err == iterator.Done {
			return names, nil
		}
		if err != nil {
			return nil, fmt.Errorf("list tables in %s.%s: %w", project, dataset, err)
		}
		names = append(names, t.TableID)
	}
}

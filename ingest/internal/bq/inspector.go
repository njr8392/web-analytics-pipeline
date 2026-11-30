package bq

import (
	"context"
	"errors"
	"fmt"
	"net/http"

	"cloud.google.com/go/bigquery"
	"google.golang.org/api/googleapi"

	"github.com/njr8392/web-analytics-pipeline/ingest/internal/check"
)

// Inspector implements check.Inspector by reading table metadata from BigQuery.
// Reading metadata scans no data, so checks are free.
type Inspector struct {
	client *bigquery.Client
}

var _ check.Inspector = (*Inspector)(nil)

// NewInspector connects with your application-default credentials.
func NewInspector(ctx context.Context, project string) (*Inspector, error) {
	c, err := bigquery.NewClient(ctx, project)
	if err != nil {
		return nil, fmt.Errorf("create bigquery client: %w", err)
	}
	return &Inspector{client: c}, nil
}

// Close releases the client.
func (i *Inspector) Close() error { return i.client.Close() }

// Inspect returns a table's row count and flattened schema. A table that does not
// exist is reported as Exists: false, not as an error.
func (i *Inspector) Inspect(ctx context.Context, project, dataset, table string) (check.TableInfo, error) {
	md, err := i.client.DatasetInProject(project, dataset).Table(table).Metadata(ctx)
	if err != nil {
		var gerr *googleapi.Error
		if errors.As(err, &gerr) && gerr.Code == http.StatusNotFound {
			return check.TableInfo{Exists: false}, nil
		}
		return check.TableInfo{}, fmt.Errorf("read metadata for %s.%s.%s: %w", project, dataset, table, err)
	}
	return check.TableInfo{
		Exists: true,
		Rows:   int64(md.NumRows),
		Fields: flatten("", md.Schema),
	}, nil
}

// flatten lists every field, nested ones included, as "path:TYPE[:REPEATED]".
func flatten(prefix string, s bigquery.Schema) []string {
	var out []string
	for _, f := range s {
		name := f.Name
		if prefix != "" {
			name = prefix + "." + f.Name
		}
		desc := fmt.Sprintf("%s:%s", name, f.Type)
		if f.Repeated {
			desc += ":REPEATED"
		}
		out = append(out, desc)
		if len(f.Schema) > 0 {
			out = append(out, flatten(name, f.Schema)...)
		}
	}
	return out
}

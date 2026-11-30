package check

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/njr8392/web-analytics-pipeline/ingest/internal/replay"
)

// fakeInspector serves canned table info keyed by "project.dataset.table".
type fakeInspector struct {
	tables map[string]TableInfo
	errs   map[string]error
}

func (f *fakeInspector) Inspect(ctx context.Context, project, dataset, table string) (TableInfo, error) {
	key := project + "." + dataset + "." + table
	if err, ok := f.errs[key]; ok {
		return TableInfo{}, err
	}
	return f.tables[key], nil // a missing key gives TableInfo{Exists: false}
}

func testConfig() replay.Config {
	return replay.Config{
		SourceProject: "src-proj",
		SourceDataset: "src_ds",
		DestProject:   "dest-proj",
		DestDataset:   "raw",
		TablePrefix:   "events_",
		Concurrency:   2,
		MaxAttempts:   1,
	}
}

func day(d int) time.Time { return time.Date(2020, 12, d, 0, 0, 0, 0, time.UTC) }

func good(rows int64) TableInfo {
	return TableInfo{Exists: true, Rows: rows, Fields: []string{"event_date:STRING", "event_params:RECORD:REPEATED", "event_params.key:STRING"}}
}

func newFake() *fakeInspector {
	return &fakeInspector{tables: map[string]TableInfo{}, errs: map[string]error{}}
}

func TestHealthyDay(t *testing.T) {
	f := newFake()
	f.tables["dest-proj.raw.events_20201201"] = good(100)
	f.tables["src-proj.src_ds.events_20201201"] = good(100)

	got := Run(context.Background(), f, testConfig(), []time.Time{day(1)})

	if !got[0].OK() {
		t.Fatalf("expected a healthy day, got problems %v, err %v", got[0].Problems, got[0].Err)
	}
	if got[0].DestRows != 100 || got[0].SourceRows != 100 {
		t.Errorf("row counts not recorded: %+v", got[0])
	}
}

func TestMissingDestinationTable(t *testing.T) {
	f := newFake()
	f.tables["src-proj.src_ds.events_20201201"] = good(100)

	got := Run(context.Background(), f, testConfig(), []time.Time{day(1)})

	if got[0].OK() || !strings.Contains(got[0].Problems[0], "missing from the destination") {
		t.Errorf("expected a missing-table problem, got %+v", got[0])
	}
}

func TestMissingSourceTable(t *testing.T) {
	f := newFake()
	f.tables["dest-proj.raw.events_20201201"] = good(100)

	got := Run(context.Background(), f, testConfig(), []time.Time{day(1)})

	if got[0].OK() || !strings.Contains(got[0].Problems[0], "source table not found") {
		t.Errorf("expected a missing-source problem, got %+v", got[0])
	}
}

func TestEmptyDestination(t *testing.T) {
	f := newFake()
	empty := good(0)
	f.tables["dest-proj.raw.events_20201201"] = empty
	f.tables["src-proj.src_ds.events_20201201"] = empty

	got := Run(context.Background(), f, testConfig(), []time.Time{day(1)})

	if got[0].OK() || !strings.Contains(strings.Join(got[0].Problems, ";"), "empty") {
		t.Errorf("expected an empty-table problem, got %+v", got[0])
	}
}

func TestRowCountMismatch(t *testing.T) {
	f := newFake()
	f.tables["dest-proj.raw.events_20201201"] = good(99)
	f.tables["src-proj.src_ds.events_20201201"] = good(100)

	got := Run(context.Background(), f, testConfig(), []time.Time{day(1)})

	if got[0].OK() || !strings.Contains(got[0].Problems[0], "destination has 99 rows, source has 100") {
		t.Errorf("expected a row-count problem, got %+v", got[0])
	}
}

func TestSchemaDifference(t *testing.T) {
	f := newFake()
	dest := good(100)
	dest.Fields = []string{"event_date:STRING", "surprise:INTEGER"} // lost the nested fields, gained one
	f.tables["dest-proj.raw.events_20201201"] = dest
	f.tables["src-proj.src_ds.events_20201201"] = good(100)

	got := Run(context.Background(), f, testConfig(), []time.Time{day(1)})

	if got[0].OK() {
		t.Fatal("expected a schema problem")
	}
	msg := strings.Join(got[0].Problems, ";")
	if !strings.Contains(msg, "event_params.key:STRING") || !strings.Contains(msg, "surprise:INTEGER") {
		t.Errorf("schema message should name the differing fields, got: %s", msg)
	}
}

func TestInspectorErrorIsReportedNotHidden(t *testing.T) {
	f := newFake()
	f.errs["dest-proj.raw.events_20201201"] = errors.New("permission denied")
	f.tables["dest-proj.raw.events_20201202"] = good(5)
	f.tables["src-proj.src_ds.events_20201202"] = good(5)

	got := Run(context.Background(), f, testConfig(), []time.Time{day(1), day(2)})

	if got[0].Err == nil || got[0].OK() {
		t.Errorf("day 1 should carry the error, got %+v", got[0])
	}
	if !got[1].OK() {
		t.Errorf("day 2 should still be checked and pass, got %+v", got[1])
	}
}

func TestResultsKeepInputOrder(t *testing.T) {
	f := newFake()
	days := []time.Time{day(3), day(1), day(2)}

	got := Run(context.Background(), f, testConfig(), days)

	for i, d := range days {
		if !got[i].Day.Equal(d) {
			t.Errorf("result %d is for %v, want %v", i, got[i].Day, d)
		}
	}
}

func TestSummarizeTruncates(t *testing.T) {
	got := summarize([]string{"a", "b", "c", "d", "e", "f", "g"})
	if !strings.Contains(got, "and 2 more") {
		t.Errorf("got %q", got)
	}
}

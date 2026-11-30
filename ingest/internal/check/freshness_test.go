package check

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"
)

type fakeLister struct {
	names []string
	err   error
}

func (f fakeLister) ListTables(ctx context.Context, project, dataset string) ([]string, error) {
	return f.names, f.err
}

func d(y int, m time.Month, day int) time.Time { return time.Date(y, m, day, 0, 0, 0, 0, time.UTC) }

func TestFreshnessUpToDate(t *testing.T) {
	l := fakeLister{names: []string{"events_20201229", "events_20201230", "events_20201231"}}
	r, err := Freshness(context.Background(), l, "p", "raw", "events_", d(2020, 12, 31))
	if err != nil || !r.OK() {
		t.Fatalf("expected fresh, got %+v err %v", r, err)
	}
	if r.Tables != 3 || !r.Newest.Equal(d(2020, 12, 31)) || !r.Oldest.Equal(d(2020, 12, 29)) {
		t.Errorf("wrong summary: %+v", r)
	}
}

func TestFreshnessBehind(t *testing.T) {
	l := fakeLister{names: []string{"events_20201227", "events_20201228"}}
	r, _ := Freshness(context.Background(), l, "p", "raw", "events_", d(2020, 12, 31))
	if r.OK() || r.DaysBehind != 3 || !strings.Contains(r.Problems[0], "3 day(s) behind") {
		t.Errorf("expected 3 days behind, got %+v", r)
	}
}

func TestFreshnessNewerThanExpectedIsFine(t *testing.T) {
	l := fakeLister{names: []string{"events_20201231"}}
	r, _ := Freshness(context.Background(), l, "p", "raw", "events_", d(2020, 12, 30))
	if !r.OK() || r.DaysBehind != 0 {
		t.Errorf("a newer table than expected should pass, got %+v", r)
	}
}

func TestFreshnessGapInTheMiddle(t *testing.T) {
	l := fakeLister{names: []string{"events_20201228", "events_20201231"}}
	r, _ := Freshness(context.Background(), l, "p", "raw", "events_", d(2020, 12, 31))
	if r.OK() || len(r.Gaps) != 2 {
		t.Fatalf("expected 2 missing days, got %+v", r)
	}
	if !strings.Contains(strings.Join(r.Problems, ";"), "2020-12-29, 2020-12-30") {
		t.Errorf("gap message should list the days: %v", r.Problems)
	}
}

func TestFreshnessEmptyDataset(t *testing.T) {
	r, _ := Freshness(context.Background(), fakeLister{}, "p", "raw", "events_", d(2020, 12, 31))
	if r.OK() || !strings.Contains(r.Problems[0], "no events_YYYYMMDD tables") {
		t.Errorf("expected an empty-dataset problem, got %+v", r)
	}
}

func TestFreshnessIgnoresOtherTables(t *testing.T) {
	l := fakeLister{names: []string{"events_20201231", "events_intraday_20201231", "events_backup", "users_20201201", "events_20201399"}}
	r, _ := Freshness(context.Background(), l, "p", "raw", "events_", d(2020, 12, 31))
	if r.Tables != 1 || !r.OK() {
		t.Errorf("only events_20201231 should count, got %+v", r)
	}
}

func TestFreshnessListError(t *testing.T) {
	if _, err := Freshness(context.Background(), fakeLister{err: errors.New("denied")}, "p", "raw", "events_", d(2020, 12, 31)); err == nil {
		t.Error("expected the list error to be returned")
	}
}

func TestParseExpect(t *testing.T) {
	now := time.Date(2020, 12, 31, 3, 0, 0, 0, time.UTC)
	got, err := ParseExpect("yesterday", now)
	if err != nil || !got.Equal(d(2020, 12, 30)) {
		t.Errorf("yesterday: got %v err %v", got, err)
	}
	got, err = ParseExpect("2020-12-15", now)
	if err != nil || !got.Equal(d(2020, 12, 15)) {
		t.Errorf("date: got %v err %v", got, err)
	}
	if _, err := ParseExpect("tomorrow", now); err == nil {
		t.Error("expected an error for an unknown keyword")
	}
}

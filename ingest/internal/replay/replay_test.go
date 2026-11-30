package replay

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"
)

// fakeRunner stands in for BigQuery.
type fakeRunner struct {
	mu          sync.Mutex
	calls       map[string]int // sql -> times called
	failFirst   map[string]int // sql substring -> number of initial failures to inject
	alwaysFail  string         // sql substring that always fails
	delay       time.Duration
	inFlight    int
	maxInFlight int
}

func newFake() *fakeRunner {
	return &fakeRunner{calls: map[string]int{}, failFirst: map[string]int{}}
}

func (f *fakeRunner) Run(ctx context.Context, sql string) (Stats, error) {
	f.mu.Lock()
	f.calls[sql]++
	n := f.calls[sql]
	f.inFlight++
	if f.inFlight > f.maxInFlight {
		f.maxInFlight = f.inFlight
	}
	f.mu.Unlock()
	defer func() {
		f.mu.Lock()
		f.inFlight--
		f.mu.Unlock()
	}()

	if f.delay > 0 {
		time.Sleep(f.delay)
	}
	if f.alwaysFail != "" && strings.Contains(sql, f.alwaysFail) {
		return Stats{}, errors.New("permanent failure")
	}
	for sub, k := range f.failFirst {
		if strings.Contains(sql, sub) && n <= k {
			return Stats{}, errors.New("transient failure")
		}
	}
	return Stats{BytesProcessed: 100}, nil
}

func testConfig() Config {
	return Config{
		SourceProject: "bigquery-public-data",
		SourceDataset: "ga4_obfuscated_sample_ecommerce",
		DestProject:   "my-project-123",
		DestDataset:   "raw",
		TablePrefix:   "events_",
		Concurrency:   2,
		MaxAttempts:   3,
		Backoff:       0,
	}
}

func day(y int, m time.Month, d int) time.Time {
	return time.Date(y, m, d, 0, 0, 0, 0, time.UTC)
}

func TestBuildSQL(t *testing.T) {
	got := BuildSQL(testConfig(), day(2020, 12, 1))
	want := "CREATE OR REPLACE TABLE `my-project-123.raw.events_20201201` AS\n" +
		"SELECT * FROM `bigquery-public-data.ga4_obfuscated_sample_ecommerce.events_20201201`"
	if got != want {
		t.Errorf("got:\n%s\nwant:\n%s", got, want)
	}
}

func TestValidate(t *testing.T) {
	if err := testConfig().Validate(); err != nil {
		t.Fatalf("valid config rejected: %v", err)
	}
	bad := testConfig()
	bad.DestDataset = "raw; DROP TABLE x"
	if bad.Validate() == nil {
		t.Error("expected an error for a dataset name containing SQL")
	}
	bad = testConfig()
	bad.Concurrency = 0
	if bad.Validate() == nil {
		t.Error("expected an error for zero concurrency")
	}
	bad = testConfig()
	bad.MaxAttempts = 0
	if bad.Validate() == nil {
		t.Error("expected an error for zero attempts")
	}
}

func TestRerunIsIdempotent(t *testing.T) {
	f := newFake()
	days := []time.Time{day(2020, 12, 1)}

	Run(context.Background(), f, testConfig(), days)
	Run(context.Background(), f, testConfig(), days)

	if len(f.calls) != 1 {
		t.Fatalf("expected the same single statement both times, got %d distinct statements", len(f.calls))
	}
	for sql, n := range f.calls {
		if n != 2 {
			t.Errorf("statement ran %d times, want 2", n)
		}
		if !strings.HasPrefix(sql, "CREATE OR REPLACE TABLE") {
			t.Errorf("statement must replace, not append: %s", sql)
		}
	}
}

func TestRetrySucceedsAfterFailures(t *testing.T) {
	f := newFake()
	f.failFirst["events_20201201"] = 2 // fails twice, then succeeds

	res := Run(context.Background(), f, testConfig(), []time.Time{day(2020, 12, 1)})

	if res[0].Err != nil {
		t.Fatalf("expected success after retries, got %v", res[0].Err)
	}
	if res[0].Attempts != 3 {
		t.Errorf("attempts = %d, want 3", res[0].Attempts)
	}
	if res[0].Stats.BytesProcessed != 100 {
		t.Errorf("stats not recorded: %+v", res[0].Stats)
	}
}

func TestRetryGivesUp(t *testing.T) {
	f := newFake()
	f.alwaysFail = "events_20201201"
	cfg := testConfig()
	cfg.MaxAttempts = 2

	res := Run(context.Background(), f, cfg, []time.Time{day(2020, 12, 1)})

	if res[0].Err == nil {
		t.Fatal("expected an error")
	}
	if res[0].Attempts != 2 {
		t.Errorf("attempts = %d, want 2", res[0].Attempts)
	}
}

func TestOneFailureDoesNotStopOtherDays(t *testing.T) {
	f := newFake()
	f.alwaysFail = "events_20201202"
	days := []time.Time{day(2020, 12, 1), day(2020, 12, 2), day(2020, 12, 3)}

	res := Run(context.Background(), f, testConfig(), days)

	if res[0].Err != nil || res[2].Err != nil {
		t.Errorf("days 1 and 3 should succeed: %v / %v", res[0].Err, res[2].Err)
	}
	if res[1].Err == nil {
		t.Error("day 2 should fail")
	}
	for i, d := range days {
		if !res[i].Day.Equal(d) {
			t.Errorf("result %d is for %v, want %v (order must match input)", i, res[i].Day, d)
		}
	}
}

func TestConcurrencyLimit(t *testing.T) {
	f := newFake()
	f.delay = 20 * time.Millisecond
	cfg := testConfig()
	cfg.Concurrency = 2

	var days []time.Time
	for i := 1; i <= 6; i++ {
		days = append(days, day(2020, 12, i))
	}
	Run(context.Background(), f, cfg, days)

	if f.maxInFlight > 2 {
		t.Errorf("max concurrent jobs = %d, want at most 2", f.maxInFlight)
	}
	if f.maxInFlight < 1 {
		t.Errorf("no jobs ran")
	}
}

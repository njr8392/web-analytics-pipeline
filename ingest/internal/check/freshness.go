package check

import (
	"context"
	"fmt"
	"regexp"
	"sort"
	"time"
)

// Lister lists table names in a dataset. The BigQuery implementation lives in
// internal/bq; tests use a fake.
type Lister interface {
	ListTables(ctx context.Context, project, dataset string) ([]string, error)
}

// FreshnessResult describes how up to date a set of daily tables is.
type FreshnessResult struct {
	Tables     int       // daily tables found
	Oldest     time.Time // zero when Tables == 0
	Newest     time.Time // zero when Tables == 0
	DaysBehind int       // 0 when the newest day is at or after the expected day
	Gaps       []time.Time
	Problems   []string
}

// OK reports whether the tables are fresh and have no gaps.
func (r FreshnessResult) OK() bool { return len(r.Problems) == 0 }

// ParseExpect reads --expect-through: a YYYY-MM-DD date, or "yesterday" (UTC).
func ParseExpect(s string, now time.Time) (time.Time, error) {
	if s == "yesterday" {
		n := now.UTC()
		return time.Date(n.Year(), n.Month(), n.Day(), 0, 0, 0, 0, time.UTC).AddDate(0, 0, -1), nil
	}
	t, err := time.Parse("2006-01-02", s)
	if err != nil {
		return time.Time{}, fmt.Errorf("invalid expected date %q, want YYYY-MM-DD or \"yesterday\": %w", s, err)
	}
	return t, nil
}

// Freshness looks at the daily tables named <prefix>YYYYMMDD in a dataset. It
// reports a problem when there are none, when the newest day is earlier than
// expectThrough, or when a day between the oldest and newest tables is missing.
// Tables whose names do not match the pattern (for example intraday tables) are ignored.
func Freshness(ctx context.Context, l Lister, project, dataset, prefix string, expectThrough time.Time) (FreshnessResult, error) {
	names, err := l.ListTables(ctx, project, dataset)
	if err != nil {
		return FreshnessResult{}, err
	}

	re := regexp.MustCompile("^" + regexp.QuoteMeta(prefix) + `(\d{8})$`)
	have := map[time.Time]bool{}
	var days []time.Time
	for _, n := range names {
		m := re.FindStringSubmatch(n)
		if m == nil {
			continue
		}
		d, err := time.Parse("20060102", m[1])
		if err != nil {
			continue // eight digits but not a real date
		}
		if !have[d] {
			have[d] = true
			days = append(days, d)
		}
	}

	res := FreshnessResult{Tables: len(days)}
	if len(days) == 0 {
		res.Problems = append(res.Problems, fmt.Sprintf("no %sYYYYMMDD tables found in %s.%s", prefix, project, dataset))
		return res, nil
	}
	sort.Slice(days, func(i, j int) bool { return days[i].Before(days[j]) })
	res.Oldest, res.Newest = days[0], days[len(days)-1]

	if res.Newest.Before(expectThrough) {
		res.DaysBehind = int(expectThrough.Sub(res.Newest).Hours() / 24)
		res.Problems = append(res.Problems, fmt.Sprintf(
			"latest day is %s, expected through %s (%d day(s) behind)",
			res.Newest.Format("2006-01-02"), expectThrough.Format("2006-01-02"), res.DaysBehind))
	}

	for d := res.Oldest; d.Before(res.Newest); d = d.AddDate(0, 0, 1) {
		if !have[d] {
			res.Gaps = append(res.Gaps, d)
		}
	}
	if len(res.Gaps) > 0 {
		var s []string
		for _, g := range res.Gaps {
			s = append(s, g.Format("2006-01-02"))
		}
		res.Problems = append(res.Problems, fmt.Sprintf("missing day(s) between %s and %s: %s",
			res.Oldest.Format("2006-01-02"), res.Newest.Format("2006-01-02"), summarize(s)))
	}
	return res, nil
}


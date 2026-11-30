// Package dates holds the small date helpers the pipeline needs.
package dates

import (
	"fmt"
	"time"
)

// Layout is the date format used on the command line (YYYY-MM-DD).
const Layout = "2006-01-02"

// Parse reads a YYYY-MM-DD date. The result is midnight UTC.
func Parse(s string) (time.Time, error) {
	t, err := time.Parse(Layout, s)
	if err != nil {
		return time.Time{}, fmt.Errorf("invalid date %q, want YYYY-MM-DD: %w", s, err)
	}
	return t, nil
}

// Range returns every calendar day from start to end, inclusive.
func Range(start, end time.Time) ([]time.Time, error) {
	if end.Before(start) {
		return nil, fmt.Errorf("end date %s is before start date %s", end.Format(Layout), start.Format(Layout))
	}
	var days []time.Time
	for d := start; !d.After(end); d = d.AddDate(0, 0, 1) {
		days = append(days, d)
	}
	return days, nil
}

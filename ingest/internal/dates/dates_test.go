package dates

import (
	"testing"
	"time"
)

func TestParse(t *testing.T) {
	got, err := Parse("2020-12-01")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	want := time.Date(2020, 12, 1, 0, 0, 0, 0, time.UTC)
	if !got.Equal(want) {
		t.Errorf("got %v, want %v", got, want)
	}

	for _, bad := range []string{"12/01/2020", "2020-13-01", "", "yesterday"} {
		if _, err := Parse(bad); err == nil {
			t.Errorf("Parse(%q): expected an error", bad)
		}
	}
}

func TestRange(t *testing.T) {
	start := time.Date(2020, 12, 30, 0, 0, 0, 0, time.UTC)
	end := time.Date(2021, 1, 2, 0, 0, 0, 0, time.UTC)

	days, err := Range(start, end)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(days) != 4 {
		t.Fatalf("got %d days, want 4 (range crosses a year boundary)", len(days))
	}
	if !days[0].Equal(start) || !days[3].Equal(end) {
		t.Errorf("first/last days wrong: %v ... %v", days[0], days[3])
	}

	single, err := Range(start, start)
	if err != nil || len(single) != 1 {
		t.Errorf("single-day range: got %d days, err %v", len(single), err)
	}

	if _, err := Range(end, start); err == nil {
		t.Error("expected an error when end is before start")
	}
}

package scheduler

import (
	"testing"
	"time"

	"github.com/google/uuid"

	"forgeflow/internal/jobs"
)

var t0 = time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)

func mk(priority int, createdAgo time.Duration) jobs.Job {
	return jobs.Job{ID: uuid.Must(uuid.NewV7()), Priority: priority, CreatedAt: t0.Add(-createdAgo)}
}

func TestParse(t *testing.T) {
	for _, ok := range []struct {
		kind string
		d    time.Duration
	}{{"fifo", 0}, {"priority", 0}, {"aging", time.Minute}} {
		if _, err := Parse(ok.kind, ok.d); err != nil {
			t.Errorf("Parse(%q, %s): %v", ok.kind, ok.d, err)
		}
	}
	for _, bad := range []struct {
		kind string
		d    time.Duration
	}{{"lifo", 0}, {"", 0}, {"aging", 0}, {"aging", -time.Second}} {
		if _, err := Parse(bad.kind, bad.d); err == nil {
			t.Errorf("Parse(%q, %s): expected error", bad.kind, bad.d)
		}
	}
}

func TestAgingRate(t *testing.T) {
	p, _ := Parse("aging", 30*time.Second)
	if got := p.AgingRate(); got != 1.0/30 {
		t.Errorf("rate = %v, want 1/30 per second", got)
	}
	// One level gained per interval waited.
	j := mk(3, 90*time.Second)
	if got := p.EffectivePriority(j, t0); got != 6 {
		t.Errorf("effective priority after 90s at +1/30s = %v, want 3+3 = 6", got)
	}
}

func TestFIFOIgnoresPriority(t *testing.T) {
	p, _ := Parse("fifo", 0)
	older := mk(0, time.Minute) // created first, so smaller UUIDv7
	newer := mk(9, 0)
	if !p.Before(older, newer, t0) {
		t.Error("FIFO must run the earlier job first regardless of priority")
	}
}

func TestPriorityPrefersUrgentThenOldest(t *testing.T) {
	p, _ := Parse("priority", 0)
	urgent := mk(9, 0)
	oldLow := mk(1, 24*time.Hour)
	if !p.Before(urgent, oldLow, t0) {
		t.Error("priority must prefer the urgent job, even over a day-old one (starvation)")
	}
	a, b := mk(5, 2*time.Minute), mk(5, time.Minute)
	if !p.Before(a, b, t0) || p.Before(b, a, t0) {
		t.Error("same priority: older job first")
	}
}

// The point of aging: an old low-priority job overtakes fresh urgent work
// once it has waited long enough, and not before.
func TestAgingPreventsStarvation(t *testing.T) {
	p, _ := Parse("aging", time.Minute) // +1 level per minute
	fresh9 := mk(9, 0)

	if p.Before(mk(1, 7*time.Minute), fresh9, t0) {
		t.Error("priority 1 after 7m = 8 < 9: must still lose")
	}
	if !p.Before(mk(1, 9*time.Minute), fresh9, t0) {
		t.Error("priority 1 after 9m = 10 > 9: must win")
	}
	// Exactly equal score: falls back to age, so the older job wins.
	if !p.Before(mk(1, 8*time.Minute), fresh9, t0) {
		t.Error("tie at 9 = 9: older job must win")
	}
}

func TestBeforeIsAStrictOrder(t *testing.T) {
	for _, kind := range []string{"fifo", "priority", "aging"} {
		p, _ := Parse(kind, time.Minute)
		j := mk(5, time.Minute)
		if p.Before(j, j, t0) {
			t.Errorf("%s: a job must not be before itself", kind)
		}
	}
}

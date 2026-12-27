package jobs

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"
)

func TestNewValid(t *testing.T) {
	j, err := New("email.send", json.RawMessage(` {"to":"a@b.c"} `), DefaultPriority)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if j.Status != StatusPending {
		t.Errorf("status = %s, want pending", j.Status)
	}
	if j.ID.Version() != 7 {
		t.Errorf("id version = %d, want 7", j.ID.Version())
	}
	if string(j.Payload) != `{"to":"a@b.c"}` {
		t.Errorf("payload not trimmed: %q", j.Payload)
	}
}

func TestNewDefaultsEmptyPayload(t *testing.T) {
	for _, p := range []string{"", "  ", "null"} {
		j, err := New("noop", json.RawMessage(p), DefaultPriority)
		if err != nil {
			t.Fatalf("payload %q: %v", p, err)
		}
		if string(j.Payload) != "{}" {
			t.Errorf("payload %q -> %q, want {}", p, j.Payload)
		}
	}
}

// IDs must be time-ordered: a later job sorts after an earlier one. The list
// endpoint's "newest first" ordering and keyset pagination depend on this.
func TestNewIDsAreOrdered(t *testing.T) {
	prev, _ := New("noop", nil, DefaultPriority)
	for range 1000 {
		next, _ := New("noop", nil, DefaultPriority)
		if strings.Compare(prev.ID.String(), next.ID.String()) >= 0 {
			t.Fatalf("ids not increasing: %s then %s", prev.ID, next.ID)
		}
		prev = next
	}
}

func TestNewRejects(t *testing.T) {
	tests := []struct {
		name, jobType, payload, field string
	}{
		{"empty type", "", `{}`, "type"},
		{"uppercase type", "Email", `{}`, "type"},
		{"type starts with digit", "1job", `{}`, "type"},
		{"type with space", "send email", `{}`, "type"},
		{"type too long", "a" + strings.Repeat("b", 64), `{}`, "type"},
		{"array payload", "noop", `[1,2]`, "payload"},
		{"string payload", "noop", `"hi"`, "payload"},
		{"broken json", "noop", `{"a":`, "payload"},
		{"oversized payload", "noop", `{"a":"` + strings.Repeat("x", MaxPayloadBytes) + `"}`, "payload"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := New(tt.jobType, json.RawMessage(tt.payload), DefaultPriority)
			var ve *ValidationError
			if !errors.As(err, &ve) {
				t.Fatalf("err = %v, want *ValidationError", err)
			}
			if ve.Field != tt.field {
				t.Errorf("field = %q, want %q", ve.Field, tt.field)
			}
		})
	}
}

func TestStatusValid(t *testing.T) {
	for _, s := range []Status{StatusPending, StatusRunning, StatusSucceeded, StatusFailed} {
		if !s.Valid() {
			t.Errorf("%s should be valid", s)
		}
	}
	for _, s := range []Status{"", "PENDING", "done"} {
		if s.Valid() {
			t.Errorf("%q should be invalid", s)
		}
	}
}

func TestNewPriority(t *testing.T) {
	for _, p := range []int{MinPriority, DefaultPriority, MaxPriority} {
		j, err := New("noop", nil, p)
		if err != nil || j.Priority != p {
			t.Errorf("priority %d: job=%+v err=%v", p, j, err)
		}
	}
	for _, p := range []int{-1, 10, 100} {
		_, err := New("noop", nil, p)
		var ve *ValidationError
		if !errors.As(err, &ve) || ve.Field != "priority" {
			t.Errorf("priority %d: err = %v, want priority ValidationError", p, err)
		}
	}
}

func TestSetMaxAttempts(t *testing.T) {
	j, _ := New("noop", nil, DefaultPriority)
	if j.MaxAttempts != DefaultMaxAttempts {
		t.Errorf("default max_attempts = %d, want %d", j.MaxAttempts, DefaultMaxAttempts)
	}
	for _, n := range []int{MinMaxAttempts, 10, MaxMaxAttempts} {
		if err := j.SetMaxAttempts(n); err != nil || j.MaxAttempts != n {
			t.Errorf("SetMaxAttempts(%d): %v, got %d", n, err, j.MaxAttempts)
		}
	}
	for _, n := range []int{0, -1, 26} {
		var ve *ValidationError
		if err := j.SetMaxAttempts(n); !errors.As(err, &ve) || ve.Field != "max_attempts" {
			t.Errorf("SetMaxAttempts(%d): err = %v", n, err)
		}
	}
}

func TestBackoffRange(t *testing.T) {
	b := Backoff{Base: 2 * time.Second, Max: time.Minute}
	for _, tc := range []struct {
		n      int
		lo, hi time.Duration
	}{
		{1, time.Second, 2 * time.Second},
		{2, 2 * time.Second, 4 * time.Second},
		{3, 4 * time.Second, 8 * time.Second},
		{5, 16 * time.Second, 32 * time.Second},
		{6, 30 * time.Second, time.Minute}, // 64s capped to 60s
		{25, 30 * time.Second, time.Minute},
	} {
		lo, hi := b.Range(tc.n)
		if lo != tc.lo || hi != tc.hi {
			t.Errorf("Range(%d) = [%s, %s], want [%s, %s]", tc.n, lo, hi, tc.lo, tc.hi)
		}
	}
}

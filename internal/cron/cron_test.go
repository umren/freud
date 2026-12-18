package cron

import (
	"testing"
	"time"
)

func TestParseAndNext(t *testing.T) {
	base := time.Date(2026, 11, 20, 10, 15, 30, 0, time.UTC)

	cases := []struct {
		expr string
		want time.Time
	}{
		{"*/15 * * * *", time.Date(2026, 11, 20, 10, 30, 0, 0, time.UTC)},
		{"0 */6 * * *", time.Date(2026, 11, 20, 12, 0, 0, 0, time.UTC)},
		{"30 9 * * *", time.Date(2026, 11, 21, 9, 30, 0, 0, time.UTC)},
		{"@hourly", time.Date(2026, 11, 20, 11, 0, 0, 0, time.UTC)},
		{"@daily", time.Date(2026, 11, 21, 0, 0, 0, 0, time.UTC)},
		{"0 0 * * 7", time.Date(2026, 11, 22, 0, 0, 0, 0, time.UTC)}, // Sunday
	}

	for _, tc := range cases {
		t.Run(tc.expr, func(t *testing.T) {
			sched, err := Parse(tc.expr)
			if err != nil {
				t.Fatalf("Parse(%q) failed: %v", tc.expr, err)
			}
			got := sched.Next(base)
			if !got.Equal(tc.want) {
				t.Fatalf("Next(%v) = %v, want %v", base, got, tc.want)
			}
		})
	}
}

func TestParseErrors(t *testing.T) {
	invalid := []string{
		"",
		"* * *",
		"60 * * * *",
		"* 25 * * *",
		"* * 0 * *",
		"* * * 13 *",
		"* * * * 8",
		"*/0 * * * *",
		"10-5 * * * *",
	}
	for _, expr := range invalid {
		if err := Validate(expr); err == nil {
			t.Fatalf("expected error for cron %q, got nil", expr)
		}
	}
}

func TestLoadAndValidateTimezone(t *testing.T) {
	loc, err := LoadLocation("")
	if err != nil || loc != time.Local {
		t.Fatalf("expected time.Local for empty timezone, got loc=%v err=%v", loc, err)
	}
	if err := ValidateTimezone("America/Los_Angeles"); err != nil {
		t.Fatalf("expected America/Los_Angeles valid, got %v", err)
	}
	if err := ValidateTimezone("Europe/Moscow"); err != nil {
		t.Fatalf("expected Europe/Moscow valid, got %v", err)
	}
	if err := ValidateTimezone("Mars/Olympus_Mons"); err == nil {
		t.Fatalf("expected invalid timezone error, got nil")
	}
}

func TestScheduleNextDSTSpringForward(t *testing.T) {
	la, err := LoadLocation("America/Los_Angeles")
	if err != nil {
		t.Fatal(err)
	}
	// On 2026-03-08 in America/Los_Angeles, clocks jump 02:00 PST -> 03:00 PDT.
	sched, err := Parse("30 2 * * *")
	if err != nil {
		t.Fatal(err)
	}
	after := time.Date(2026, 3, 8, 0, 0, 0, 0, la)
	got := sched.Next(after)
	want := time.Date(2026, 3, 9, 2, 30, 0, 0, la)
	if !got.Equal(want) {
		t.Fatalf("spring-forward 02:30 got %v, want %v", got, want)
	}

	sched3, err := Parse("0 3 * * *")
	if err != nil {
		t.Fatal(err)
	}
	got3 := sched3.Next(after)
	want3 := time.Date(2026, 3, 8, 3, 0, 0, 0, la)
	if !got3.Equal(want3) {
		t.Fatalf("spring-forward 03:00 got %v, want %v", got3, want3)
	}
}

func TestScheduleNextDSTFallBack(t *testing.T) {
	la, err := LoadLocation("America/Los_Angeles")
	if err != nil {
		t.Fatal(err)
	}
	// On 2026-11-01 in America/Los_Angeles, 01:00..01:59 occurs twice (PDT then PST).
	sched, err := Parse("30 1 * * *")
	if err != nil {
		t.Fatal(err)
	}
	first := sched.Next(time.Date(2026, 11, 1, 0, 0, 0, 0, la))
	wantFirst := time.Date(2026, 11, 1, 8, 30, 0, 0, time.UTC).In(la)
	if !first.Equal(wantFirst) {
		t.Fatalf("fall-back first 01:30 got %v (UTC %v), want %v", first, first.UTC(), wantFirst.UTC())
	}
	second := sched.Next(first)
	wantSecond := time.Date(2026, 11, 1, 9, 30, 0, 0, time.UTC).In(la)
	if !second.Equal(wantSecond) {
		t.Fatalf("fall-back second 01:30 got %v (UTC %v), want %v", second, second.UTC(), wantSecond.UTC())
	}
	third := sched.Next(second)
	wantThird := time.Date(2026, 11, 2, 1, 30, 0, 0, la)
	if !third.Equal(wantThird) {
		t.Fatalf("day after fall-back got %v, want %v", third, wantThird)
	}
}

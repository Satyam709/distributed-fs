package main

import (
	"math"
	"testing"
	"time"
)

func TestSummarize_Percentiles(t *testing.T) {
	durations := make([]time.Duration, 0, 100)
	// Descending order: Summarize must sort.
	for i := 100; i >= 1; i-- {
		durations = append(durations, time.Duration(i)*time.Millisecond)
	}

	s := Summarize(durations, 1, time.Second)

	if s.N != 100 {
		t.Errorf("N = %d, want 100", s.N)
	}
	if s.P50 != 50*time.Millisecond {
		t.Errorf("P50 = %v, want 50ms", s.P50)
	}
	if s.P99 != 99*time.Millisecond {
		t.Errorf("P99 = %v, want 99ms", s.P99)
	}
	if s.Mean != 50500*time.Microsecond {
		t.Errorf("Mean = %v, want 50.5ms", s.Mean)
	}
	if durations[0] != 100*time.Millisecond {
		t.Errorf("Summarize reordered its input: durations[0] = %v", durations[0])
	}
}

func TestSummarize_Single(t *testing.T) {
	d := 7 * time.Millisecond

	s := Summarize([]time.Duration{d}, 1<<20, time.Second)

	if s.N != 1 || s.P50 != d || s.P99 != d || s.Mean != d {
		t.Errorf("Summarize(one 7ms) = %+v, want N=1 and P50=P99=Mean=7ms", s)
	}
	if s.MBps != 1 {
		t.Errorf("MBps = %v, want 1", s.MBps)
	}
}

func TestSummarize_Empty(t *testing.T) {
	if s := Summarize(nil, 1<<20, time.Second); s != (Summary{}) {
		t.Errorf("Summarize(nil) = %+v, want the zero Summary", s)
	}
}

func TestSummarize_MBps(t *testing.T) {
	// Four 1 MiB files, each taking 2 s, ran concurrently in a 2 s phase:
	// 4 MiB / 2 s = 2 MiB/s. The sum of durations (8 s) would give 0.5.
	durations := []time.Duration{2 * time.Second, 2 * time.Second, 2 * time.Second, 2 * time.Second}

	s := Summarize(durations, 1<<20, 2*time.Second)

	if math.Abs(s.MBps-2) > 1e-9 {
		t.Errorf("MBps = %v, want 2", s.MBps)
	}
}

func TestSummarize_MBpsZeroWall(t *testing.T) {
	// A zero wall clock must not produce +Inf, which encoding/json rejects.
	s := Summarize([]time.Duration{time.Millisecond}, 1<<20, 0)

	if s.MBps != 0 {
		t.Errorf("MBps = %v, want 0", s.MBps)
	}
}

package main

import (
	"slices"
	"time"
)

// Summary describes one benchmark phase (upload or download): the number
// of files, nearest-rank percentiles and the mean of the per-file
// durations, and the phase's throughput in MiB/s.
type Summary struct {
	N              int
	P50, P99, Mean time.Duration
	MBps           float64
}

// Summarize summarizes the per-file durations of one phase in which every
// file was bytesEach bytes long. wall is the wall-clock time of the whole
// phase, measured separately: files run concurrently, so it is not the sum
// of durations. MBps is total bytes / wall / 2^20, or 0 when wall is not
// positive. An empty durations gives the zero Summary.
func Summarize(durations []time.Duration, bytesEach int64, wall time.Duration) Summary {
	n := len(durations)
	if n == 0 {
		return Summary{}
	}
	sorted := slices.Clone(durations)
	slices.Sort(sorted)

	var sum time.Duration
	for _, d := range sorted {
		sum += d
	}
	s := Summary{
		N:    n,
		P50:  nearestRank(sorted, 50),
		P99:  nearestRank(sorted, 99),
		Mean: sum / time.Duration(n),
	}
	if wall > 0 {
		s.MBps = float64(bytesEach) * float64(n) / wall.Seconds() / (1 << 20)
	}
	return s
}

// nearestRank returns the pct-th percentile of sorted by the nearest-rank
// method: the element at index ceil(pct/100 * N) - 1. It uses integer
// arithmetic, because 0.99*100 is not exactly 99 in floating point.
func nearestRank(sorted []time.Duration, pct int) time.Duration {
	rank := (pct*len(sorted) + 99) / 100
	return sorted[max(rank-1, 0)]
}

package main

import (
	"context"
	"log/slog"
	"sync"
	"time"
)

// activity counts stored events per exchange per minute over the recent past, in memory, for
// GET /api/stats.
//
// Counting them in SQLite on every request cost a pass over every event in the hour: seconds for a
// few million, and more than the page's 30-second poll once an hour held about twenty million, so
// open tabs piled requests up. The writer sees every event it stores, so it keeps the counts as it
// goes, and the database is read once, at start, for the events stored before (seed). The counts
// match the database's: an event is counted once it is committed, and an event stored twice
// (redelivered after a crash between write and acknowledgement) is counted twice, as it is stored.
type activity struct {
	width time.Duration // a bucket's width
	keep  time.Duration // how far back buckets are kept

	mu      sync.Mutex
	buckets map[int64]map[string]int64 // a bucket's start (unix ms) → exchange → count

	seeded chan struct{} // closed once the events stored before start are counted
}

func newActivity(width, window time.Duration) *activity {
	return &activity{
		width:   width,
		keep:    window + width, // the window, and the bucket in progress at its start
		buckets: map[int64]map[string]int64{},
		seeded:  make(chan struct{}),
	}
}

func (a *activity) bucketOf(ms int64) int64 {
	w := a.width.Milliseconds()
	return ms - ms%w
}

// add counts events just stored. The writer calls it once a batch has committed.
func (a *activity) add(events []Event) {
	a.mu.Lock()
	defer a.mu.Unlock()
	for _, e := range events {
		b := a.bucketOf(e.ReceivedAt)
		if a.buckets[b] == nil {
			a.buckets[b] = map[string]int64{}
		}
		a.buckets[b][e.Exchange]++
	}
	a.prune(time.Now())
}

// prune drops buckets that have aged out of the window. Called with mu held.
func (a *activity) prune(now time.Time) {
	oldest := a.bucketOf(now.Add(-a.keep).UnixMilli())
	for b := range a.buckets {
		if b < oldest {
			delete(a.buckets, b)
		}
	}
}

// seed counts the events stored before this process started writing: those with an id up to
// upTo, read with MaxID before the writer started, so no event is counted both here and by add.
// GET /api/stats waits for it. If the read fails, the counts start from what this process stores,
// and the failure is logged: the chart then under-counts for at most an hour, which is better than
// no chart.
func (a *activity) seed(ctx context.Context, s *store, upTo int64) {
	defer close(a.seeded)
	if upTo == 0 {
		return
	}
	started := time.Now()
	from := time.UnixMilli(a.bucketOf(started.Add(-a.keep).UnixMilli()))
	counts, err := s.CountsByExchange(ctx, from, a.width, upTo)
	if err != nil {
		slog.Warn("count stored events for the activity chart; counting only new ones", "err", err)
		return
	}
	a.mu.Lock()
	for b, byExchange := range counts {
		if a.buckets[b] == nil {
			a.buckets[b] = map[string]int64{}
		}
		for ex, n := range byExchange {
			a.buckets[b][ex] += n
		}
	}
	a.prune(time.Now())
	a.mu.Unlock()
	slog.Info("activity counts read", "took", time.Since(started).Round(time.Millisecond).String())
}

// counts returns one bucket for every step from `from` up to `to`, oldest first, each with the
// number of events per exchange. Exchanges with no events in a bucket are left out of its counts;
// the caller fills in zeros for the exchanges it wants shown. Each bucket's map is a copy.
func (a *activity) counts(from, to time.Time) []ExchangeCounts {
	width := a.width.Milliseconds()
	start := a.bucketOf(from.UnixMilli())
	n := int((to.UnixMilli() - start + width - 1) / width)
	out := make([]ExchangeCounts, n)
	a.mu.Lock()
	defer a.mu.Unlock()
	for i := range out {
		b := start + int64(i)*width
		c := make(map[string]int64, len(a.buckets[b]))
		for ex, k := range a.buckets[b] {
			c[ex] = k
		}
		out[i] = ExchangeCounts{Start: b, Counts: c}
	}
	return out
}

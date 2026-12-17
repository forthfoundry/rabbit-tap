package main

import (
	"context"
	"path/filepath"
	"testing"
	"time"
)

func testStore(t *testing.T) *store {
	t.Helper()
	s, err := openStore(filepath.Join(t.TempDir(), "events.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	return s
}

func raw(exchange string, at time.Time, body string) rawEvent {
	r := rawEvent{receivedAt: at, exchange: exchange, routingKey: "k", body: []byte(body)}
	r.prepare(1 << 20)
	return r
}

// The writer has a connection of its own: readers holding every connection of theirs, as slow
// queries from several open tabs once did, must not stop an insert.
func TestReadersCannotBlockTheWriter(t *testing.T) {
	s := testStore(t)
	ctx := context.Background()
	if _, err := s.Insert(ctx, []rawEvent{raw("a", time.Now(), `{}`)}); err != nil {
		t.Fatal(err)
	}
	for range 4 {
		rows, err := s.r.QueryContext(ctx, `SELECT id FROM events`)
		if err != nil {
			t.Fatal(err)
		}
		defer rows.Close() // held open until the test ends
	}
	done := make(chan error, 1)
	go func() {
		_, err := s.Insert(ctx, []rawEvent{raw("a", time.Now(), `{}`)})
		done <- err
	}()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("insert blocked while readers held their connections")
	}
}

func TestReadersCannotWrite(t *testing.T) {
	s := testStore(t)
	if _, err := s.r.Exec(`DELETE FROM events`); err == nil {
		t.Fatal("a write through the readers' pool succeeded")
	}
}

// The counts are the events stored before start, read once, plus those the writer adds; an event
// is counted once whichever side of the start it was stored on, and the window drops old ones.
func TestActivityCounts(t *testing.T) {
	s := testStore(t)
	ctx := context.Background()
	now := time.Now()
	before := []rawEvent{
		raw("a", now.Add(-5*time.Minute), `{}`),
		raw("a", now.Add(-5*time.Minute), `{}`),
		raw("b", now.Add(-5*time.Minute), `{}`),
		raw("a", now.Add(-3*time.Hour), `{}`), // outside the window
	}
	if _, err := s.Insert(ctx, before); err != nil {
		t.Fatal(err)
	}
	upTo, err := s.MaxID(ctx)
	if err != nil {
		t.Fatal(err)
	}

	a := newActivity(statsBucket, statsWindow)
	// Stored after start, while the seed hasn't run yet: the writer counts it, the seed mustn't.
	after, err := s.Insert(ctx, []rawEvent{raw("b", now, `{}`)})
	if err != nil {
		t.Fatal(err)
	}
	a.add(after)
	a.seed(ctx, s, upTo)

	to := now.Truncate(statsBucket).Add(statsBucket)
	totals := map[string]int64{}
	for _, b := range a.counts(to.Add(-statsWindow), to) {
		for ex, n := range b.Counts {
			totals[ex] += n
		}
	}
	if totals["a"] != 2 || totals["b"] != 2 || len(totals) != 2 {
		t.Fatalf("counts = %v, want a:2 b:2", totals)
	}
}

func TestMakePreview(t *testing.T) {
	for _, c := range []struct{ body, want string }{
		{"{ \"a\": 1,\n  \"b\": \"x  y\" }", `{"a":1,"b":"x y"}`},
		{"plain   text\nhere", "plain text here"},
		{"{ not json }", "{ not json }"},
	} {
		if got := makePreview([]byte(c.body)); got != c.want {
			t.Errorf("makePreview(%q) = %q, want %q", c.body, got, c.want)
		}
	}
}

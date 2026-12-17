package main

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"
	"unicode/utf8"

	amqp "github.com/rabbitmq/amqp091-go"
	_ "modernc.org/sqlite"
)

// previewChars is how much of a body the list view gets. The full body is only
// sent when a single event is opened.
const previewChars = 400

// Event is what the API returns. Body is only set for a single-event fetch.
type Event struct {
	ID          int64   `json:"id"`
	ReceivedAt  int64   `json:"receivedAt"` // unix milliseconds
	Exchange    string  `json:"exchange"`
	RoutingKey  string  `json:"routingKey"`
	ContentType string  `json:"contentType,omitempty"`
	Size        int     `json:"size"`
	Truncated   bool    `json:"truncated,omitempty"`
	Preview     string  `json:"preview"`
	Body        *string `json:"body,omitempty"`
}

// store keeps two pools on the same file. Every write (inserts, retention) goes through w, which has
// exactly one connection; every read the HTTP API makes goes through r. They are kept apart so that
// readers, however many and however slow, can never take the connection the writer needs: with one
// shared pool, a few slow reads (four open tabs each asking for the past hour's counts) held every
// connection, and ingest stalled until they finished. WAL mode lets the readers and the writer work
// on the file at the same time; SQLite allows only one writer at a time anyway, so a single writing
// connection also queues writes in Go rather than having them fail with SQLITE_BUSY.
type store struct {
	w *sql.DB
	r *sql.DB
}

func openStore(path string) (*store, error) {
	dsn := "file:" + path + "?_pragma=journal_mode(WAL)&_pragma=synchronous(NORMAL)" +
		"&_pragma=busy_timeout(5000)&_pragma=cache_size(-4000)&_pragma=auto_vacuum(INCREMENTAL)"
	w, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, err
	}
	w.SetMaxOpenConns(1)
	// The one connection is kept open, rather than reopened after it has idled, so the writer never
	// waits on a reconnect.
	w.SetMaxIdleConns(1)
	w.SetConnMaxIdleTime(0)
	_, err = w.Exec(`
CREATE TABLE IF NOT EXISTS events (
  id           INTEGER PRIMARY KEY AUTOINCREMENT,
  received_at  INTEGER NOT NULL,
  exchange     TEXT    NOT NULL,
  routing_key  TEXT    NOT NULL,
  content_type TEXT    NOT NULL DEFAULT '',
  size         INTEGER NOT NULL,
  truncated    INTEGER NOT NULL DEFAULT 0,
  preview      TEXT    NOT NULL,
  body         BLOB    NOT NULL
);
CREATE INDEX IF NOT EXISTS events_received_at ON events(received_at);`)
	if err != nil {
		w.Close()
		return nil, fmt.Errorf("migrate: %w", err)
	}
	// query_only makes a write through the readers' pool an error rather than a second writer.
	r, err := sql.Open("sqlite", dsn+"&_pragma=query_only(1)")
	if err != nil {
		w.Close()
		return nil, err
	}
	r.SetMaxOpenConns(4)
	return &store{w: w, r: r}, nil
}

func (s *store) Close() error {
	return errors.Join(s.r.Close(), s.w.Close())
}

// Insert writes a batch in one transaction and returns the stored summaries. Everything that can
// be worked out before the write (the truncated body, the preview) already has been, on the
// consumer's goroutine (see prepare), so the writer spends its time only on SQLite.
func (s *store) Insert(ctx context.Context, batch []rawEvent) ([]Event, error) {
	tx, err := s.w.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	stmt, err := tx.PrepareContext(ctx, `INSERT INTO events
		(received_at, exchange, routing_key, content_type, size, truncated, preview, body)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?)`)
	if err != nil {
		return nil, err
	}
	defer stmt.Close()

	out := make([]Event, 0, len(batch))
	for _, r := range batch {
		ev := Event{
			ReceivedAt:  r.receivedAt.UnixMilli(),
			Exchange:    r.exchange,
			RoutingKey:  r.routingKey,
			ContentType: r.contentType,
			Size:        r.size,
			Truncated:   r.truncated,
			Preview:     r.preview,
		}
		res, err := stmt.ExecContext(ctx, ev.ReceivedAt, ev.Exchange, ev.RoutingKey, ev.ContentType,
			ev.Size, ev.Truncated, ev.Preview, r.body)
		if err != nil {
			return nil, err
		}
		ev.ID, _ = res.LastInsertId()
		out = append(out, ev)
	}
	return out, tx.Commit()
}

const summaryCols = `id, received_at, exchange, routing_key, content_type, size, truncated, preview`

// Recent returns up to limit summaries, newest first. With before > 0 it pages
// back from that id; with after > 0 it returns only newer events.
func (s *store) Recent(ctx context.Context, limit int, before, after int64) ([]Event, error) {
	q := `SELECT ` + summaryCols + ` FROM events WHERE 1=1`
	args := []any{}
	if before > 0 {
		q += ` AND id < ?`
		args = append(args, before)
	}
	if after > 0 {
		q += ` AND id > ?`
		args = append(args, after)
	}
	q += ` ORDER BY id DESC LIMIT ?`
	args = append(args, limit)

	rows, err := s.r.QueryContext(ctx, q, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []Event{}
	for rows.Next() {
		var e Event
		if err := rows.Scan(&e.ID, &e.ReceivedAt, &e.Exchange, &e.RoutingKey, &e.ContentType,
			&e.Size, &e.Truncated, &e.Preview); err != nil {
			return nil, err
		}
		out = append(out, e)
	}
	return out, rows.Err()
}

// Get returns one event with its full body, or nil if it doesn't exist.
func (s *store) Get(ctx context.Context, id int64) (*Event, error) {
	var e Event
	var body []byte
	err := s.r.QueryRowContext(ctx, `SELECT `+summaryCols+`, body FROM events WHERE id = ?`, id).
		Scan(&e.ID, &e.ReceivedAt, &e.Exchange, &e.RoutingKey, &e.ContentType, &e.Size,
			&e.Truncated, &e.Preview, &body)
	if err == sql.ErrNoRows {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	b := strings.ToValidUTF8(string(body), "�")
	e.Body = &b
	return &e, nil
}

func (s *store) DeleteBefore(ctx context.Context, cutoff time.Time) (int64, error) {
	res, err := s.w.ExecContext(ctx, `DELETE FROM events WHERE received_at < ?`, cutoff.UnixMilli())
	if err != nil {
		return 0, err
	}
	n, _ := res.RowsAffected()
	if n > 0 {
		// Hand freed pages back to the filesystem so the file doesn't only ever grow.
		_, _ = s.w.ExecContext(ctx, `PRAGMA incremental_vacuum`)
	}
	return n, nil
}

// makePreview gives one line of the body: compacted when it is JSON, with
// whitespace collapsed otherwise, cut to previewChars characters.
func makePreview(body []byte) string {
	head := body
	// Compact validates as it goes and writes nothing unless the whole body is valid JSON, so a
	// separate json.Valid pass would only read the body twice. This is most of the cost of storing
	// an event, which is why it runs on the consumer's goroutine rather than the writer's.
	var buf bytes.Buffer
	if json.Compact(&buf, body) == nil {
		head = buf.Bytes()
	}
	if len(head) > previewChars*4 {
		head = head[:previewChars*4]
	}
	s := strings.Join(strings.Fields(strings.ToValidUTF8(string(head), "�")), " ")
	if utf8.RuneCountInString(s) > previewChars {
		s = string([]rune(s)[:previewChars]) + "…"
	}
	return s
}

// settle acks (or nacks with requeue) a batch: one call per channel, covering every delivery up
// to the highest tag. A batch from a channel that has since closed fails harmlessly; RabbitMQ
// has already put those messages back on the queue.
func settle(batch []rawEvent, ok bool) {
	last := map[amqp.Acknowledger]uint64{}
	for _, r := range batch {
		if r.acker != nil && r.tag > last[r.acker] {
			last[r.acker] = r.tag
		}
	}
	for acker, tag := range last {
		var err error
		if ok {
			err = acker.Ack(tag, true)
		} else {
			err = acker.Nack(tag, true, true)
		}
		if err != nil {
			slog.Warn("settle deliveries", "ack", ok, "err", err)
		}
	}
}

// runWriter batches incoming events into transactions and announces each stored
// event to live subscribers.
func runWriter(ctx context.Context, s *store, h *hub, a *activity, in <-chan rawEvent) {
	const maxBatch = 256
	batch := make([]rawEvent, 0, maxBatch)
	flush := func() {
		if len(batch) == 0 {
			return
		}
		stored, err := s.Insert(context.Background(), batch)
		if err != nil {
			// Hand the messages back to the queue and pause, rather than spin on a broken disk.
			slog.Error("store batch; requeueing", "err", err, "events", len(batch))
			settle(batch, false)
			batch = batch[:0]
			time.Sleep(5 * time.Second)
			return
		}
		settle(batch, true)
		a.add(stored)
		for _, e := range stored {
			h.publish(e)
		}
		batch = batch[:0]
	}
	t := time.NewTicker(100 * time.Millisecond)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			flush()
			return
		case r := <-in:
			batch = append(batch, r)
			if len(batch) >= maxBatch {
				flush()
			}
		case <-t.C:
			flush()
		}
	}
}

// ExchangeCounts is how many events arrived from each exchange in one time bucket.
type ExchangeCounts struct {
	Start  int64            `json:"start"` // unix milliseconds, the bucket's start
	Counts map[string]int64 `json:"counts"`
}

// MaxID is the id of the newest stored event, or 0 when there are none.
func (s *store) MaxID(ctx context.Context) (int64, error) {
	var id int64
	err := s.r.QueryRowContext(ctx, `SELECT COALESCE(MAX(id), 0) FROM events`).Scan(&id)
	return id, err
}

// CountsByExchange counts the events with an id up to upTo that were received at or after from,
// per bucketWidth since from and per exchange, keyed by each bucket's start in unix milliseconds.
// It is read once, at start, to seed the in-memory counts (see activity); nothing calls it per
// request, since it reads every event in the window.
func (s *store) CountsByExchange(ctx context.Context, from time.Time, bucketWidth time.Duration, upTo int64) (map[int64]map[string]int64, error) {
	width := bucketWidth.Milliseconds()
	start := from.UnixMilli()
	// The range on received_at is served by events_received_at, whose entries carry the id; the
	// grouping happens in SQLite, so the window costs one pass rather than shipping rows to Go.
	rows, err := s.r.QueryContext(ctx, `
SELECT ? + ((received_at - ?) / ?) * ? AS bucket, exchange, COUNT(*)
FROM events
WHERE received_at >= ? AND id <= ?
GROUP BY bucket, exchange`, start, start, width, width, start, upTo)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := map[int64]map[string]int64{}
	for rows.Next() {
		var bucket, count int64
		var exchange string
		if err := rows.Scan(&bucket, &exchange, &count); err != nil {
			return nil, err
		}
		if out[bucket] == nil {
			out[bucket] = map[string]int64{}
		}
		out[bucket][exchange] = count
	}
	return out, rows.Err()
}

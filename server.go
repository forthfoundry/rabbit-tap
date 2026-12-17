package main

import (
	"embed"
	"encoding/json"
	"fmt"
	"io/fs"
	"log/slog"
	"net/http"
	"sort"
	"strconv"
	"sync"
	"time"
)

// The built Nuxt app is copied into ui/dist before `go build` (see Dockerfile).
//
//go:embed all:ui/dist
var uiFS embed.FS

// The window and resolution of GET /api/stats: the past hour, a bar a minute.
const (
	statsWindow = time.Hour
	statsBucket = time.Minute
)

// statsResponse is GET /api/stats. Every bucket has a count for every exchange in Exchanges, zero
// when nothing arrived that minute, so each series has a value at every step.
type statsResponse struct {
	From      int64            `json:"from"` // unix milliseconds
	To        int64            `json:"to"`
	BucketMs  int64            `json:"bucketMs"`
	Exchanges []string         `json:"exchanges"`
	Buckets   []ExchangeCounts `json:"buckets"`
}

// configResponse is GET /api/config: what the UI needs of the server's configuration, read once
// when the page loads. The UI is static files built once, so it can't take settings of its own.
type configResponse struct {
	// MaxEvents is how many events the page holds (MAX_EVENTS).
	MaxEvents int `json:"maxEvents"`
	// Exchanges is the configured exchanges, in configuration order, or when every exchange is
	// tapped, those tapped now, sorted. The UI gives each its colour by this order, so an exchange
	// keeps its colour whichever others are active.
	Exchanges []string `json:"exchanges"`
}

// newServer routes the API and the UI. monitored gives the exchanges tapped, without duplicates:
// in configuration order, or sorted when they are discovered, and then changing as exchanges come
// and go. maxEvents caps every list the API returns (MAX_EVENTS).
func newServer(s *store, h *hub, a *activity, monitored func() []string, maxEvents int) http.Handler {
	mux := http.NewServeMux()

	mux.HandleFunc("GET /api/config", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, configResponse{MaxEvents: maxEvents, Exchanges: monitored()})
	})

	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte("ok"))
	})

	// GET /api/events?limit=<n>[&before=<id>][&after=<id>] — summaries, newest first. The limit
	// defaults to, and is capped at, MAX_EVENTS.
	mux.HandleFunc("GET /api/events", func(w http.ResponseWriter, r *http.Request) {
		limit := intParam(r, "limit", maxEvents)
		limit = max(1, min(limit, maxEvents))
		events, err := s.Recent(r.Context(), limit, int64Param(r, "before"), int64Param(r, "after"))
		if err != nil {
			httpError(w, err)
			return
		}
		writeJSON(w, events)
	})

	// GET /api/events/{id} — one event with its full body.
	mux.HandleFunc("GET /api/events/{id}", func(w http.ResponseWriter, r *http.Request) {
		id, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
		if err != nil {
			http.Error(w, "bad id", http.StatusBadRequest)
			return
		}
		e, err := s.Get(r.Context(), id)
		if err != nil {
			httpError(w, err)
			return
		}
		if e == nil {
			http.Error(w, "not found (it may have aged out)", http.StatusNotFound)
			return
		}
		writeJSON(w, e)
	})

	// GET /api/stats — events per exchange per minute over the past hour, from the counts kept in
	// memory (see activity), so a request costs the same however busy the hour was.
	mux.HandleFunc("GET /api/stats", func(w http.ResponseWriter, r *http.Request) {
		// Until the events stored before start are counted, the counts would be short.
		select {
		case <-a.seeded:
		case <-r.Context().Done():
			return
		}
		// Buckets are aligned to the minute, and the last one is the minute in progress.
		to := time.Now().Truncate(statsBucket).Add(statsBucket)
		from := to.Add(-statsWindow)
		buckets := a.counts(from, to)
		exchanges := statsExchanges(monitored(), buckets)
		for _, b := range buckets {
			for _, ex := range exchanges {
				b.Counts[ex] += 0 // a zero for every exchange with nothing in this bucket
			}
		}
		writeJSON(w, statsResponse{
			From:      from.UnixMilli(),
			To:        to.UnixMilli(),
			BucketMs:  statsBucket.Milliseconds(),
			Exchanges: exchanges,
			Buckets:   buckets,
		})
	})

	// GET /api/stream — Server-Sent Events, one `data:` per stored event. On
	// reconnect the browser sends Last-Event-ID and we replay what it missed.
	mux.HandleFunc("GET /api/stream", func(w http.ResponseWriter, r *http.Request) {
		flusher, ok := w.(http.Flusher)
		if !ok {
			http.Error(w, "streaming unsupported", http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		w.Header().Set("Cache-Control", "no-cache")
		w.Header().Set("X-Accel-Buffering", "no")

		// Subscribe before reading the backlog so nothing falls in the gap.
		sub := h.subscribe()
		defer h.unsubscribe(sub)

		lastID, _ := strconv.ParseInt(r.Header.Get("Last-Event-ID"), 10, 64)
		if lastID == 0 {
			lastID = int64Param(r, "after")
		}
		if lastID > 0 {
			missed, err := s.Recent(r.Context(), maxEvents, 0, lastID)
			if err == nil {
				for i := len(missed) - 1; i >= 0; i-- { // oldest first
					writeSSE(w, missed[i])
				}
				if len(missed) > 0 {
					lastID = missed[0].ID
				}
			}
		}
		fmt.Fprint(w, "retry: 3000\n: connected\n\n")
		flusher.Flush()

		ping := time.NewTicker(20 * time.Second)
		defer ping.Stop()
		for {
			select {
			case <-r.Context().Done():
				return
			case <-ping.C:
				fmt.Fprint(w, ": ping\n\n")
				flusher.Flush()
			case e, ok := <-sub.ch:
				if !ok {
					return // dropped for being too slow; the browser reconnects and catches up
				}
				if e.ID <= lastID {
					continue // already sent from the backlog
				}
				writeSSE(w, e)
				// Coalesce a burst into one flush.
				for drained := false; !drained; {
					select {
					case e2, ok := <-sub.ch:
						if !ok {
							flusher.Flush()
							return
						}
						writeSSE(w, e2)
					default:
						drained = true
					}
				}
				flusher.Flush()
			}
		}
	})

	mux.Handle("/", spaHandler())
	return mux
}

// statsExchanges is the exchanges the chart shows: those with at least one event in the window,
// configured ones first in configuration order, then any other, sorted. (Colours don't depend on
// this order: the UI assigns them from GET /api/config's list, so the table can match the chart.)
// Others appear through the firehose, which labels each event with its real exchange. A quiet
// exchange is left out rather than drawn at zero: with many configured, the empty series crowded
// the chart and its tooltip.
func statsExchanges(monitored []string, buckets []ExchangeCounts) []string {
	active := map[string]bool{}
	for _, b := range buckets {
		for ex, n := range b.Counts {
			if n > 0 {
				active[ex] = true
			}
		}
	}
	out := []string{}
	for _, ex := range monitored {
		if active[ex] {
			delete(active, ex)
			out = append(out, ex)
		}
	}
	extra := make([]string, 0, len(active))
	for ex := range active {
		extra = append(extra, ex)
	}
	sort.Strings(extra)
	return append(out, extra...)
}

// spaHandler serves the embedded Nuxt build, falling back to index.html.
func spaHandler() http.Handler {
	sub, err := fs.Sub(uiFS, "ui/dist")
	if err != nil {
		panic(err)
	}
	if _, err := fs.Stat(sub, "index.html"); err != nil {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			http.Error(w, "UI not built into this binary; the API is at /api/events", http.StatusNotFound)
		})
	}
	files := http.FileServerFS(sub)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		path := r.URL.Path
		if path != "/" {
			if _, err := fs.Stat(sub, path[1:]); err != nil {
				r2 := r.Clone(r.Context())
				r2.URL.Path = "/"
				files.ServeHTTP(w, r2)
				return
			}
		}
		if len(path) > 7 && path[:7] == "/_nuxt/" {
			w.Header().Set("Cache-Control", "public, max-age=31536000, immutable")
		}
		files.ServeHTTP(w, r)
	})
}

func writeSSE(w http.ResponseWriter, e Event) {
	b, _ := json.Marshal(e)
	fmt.Fprintf(w, "id: %d\ndata: %s\n\n", e.ID, b)
}

func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(v)
}

func httpError(w http.ResponseWriter, err error) {
	slog.Error("http", "err", err)
	http.Error(w, "internal error", http.StatusInternalServerError)
}

func intParam(r *http.Request, name string, def int) int {
	if v, err := strconv.Atoi(r.URL.Query().Get(name)); err == nil {
		return v
	}
	return def
}

func int64Param(r *http.Request, name string) int64 {
	v, _ := strconv.ParseInt(r.URL.Query().Get(name), 10, 64)
	return v
}

// hub fans stored events out to SSE subscribers. A subscriber that can't keep up
// is dropped rather than allowed to block the writer.
type hub struct {
	mu   sync.Mutex
	subs map[*subscriber]struct{}
}

type subscriber struct{ ch chan Event }

func newHub() *hub { return &hub{subs: map[*subscriber]struct{}{}} }

// subscriberBuffer is how many stored events a stream may fall behind before it is dropped. The
// writer publishes a whole batch (up to 256) at once, so the buffer must hold many batches: when it
// was one batch's size, a single batch arriving before the last was sent dropped the stream, and
// above about 15,000 events a second the page was disconnected every few seconds. An Event is a
// summary with a preview of at most 400 characters, so a full buffer is a few MB.
const subscriberBuffer = 8192

func (h *hub) subscribe() *subscriber {
	s := &subscriber{ch: make(chan Event, subscriberBuffer)}
	h.mu.Lock()
	h.subs[s] = struct{}{}
	h.mu.Unlock()
	return s
}

func (h *hub) unsubscribe(s *subscriber) {
	h.mu.Lock()
	if _, ok := h.subs[s]; ok {
		delete(h.subs, s)
		close(s.ch)
	}
	h.mu.Unlock()
}

func (h *hub) publish(e Event) {
	h.mu.Lock()
	defer h.mu.Unlock()
	for s := range h.subs {
		select {
		case s.ch <- e:
		default:
			delete(h.subs, s)
			close(s.ch)
		}
	}
}

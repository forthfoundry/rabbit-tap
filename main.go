// rabbit-tap taps RabbitMQ exchanges, keeps every message it sees in SQLite for a
// retention window, and serves a small web UI to browse them live.
//
// Configuration is read from the environment; see README.md.
package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"syscall"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

type config struct {
	rabbitURL string
	// taps is RABBITMQ_EXCHANGES. When it is empty, management is set, and every exchange the
	// management API lists is tapped instead (see discovery.go).
	taps         []tap
	management   *managementConfig
	dataDir      string
	listenAddr   string
	retention    time.Duration
	maxBodyBytes int
	// maxEvents is how many events the UI holds at once, and the most one API call returns.
	maxEvents int

	// The durable queue rabbit-tap reads from (see consumer.go).
	queueName      string
	queueExpires   time.Duration
	queueMaxLength int
}

// tap is one binding: an exchange and the binding key used on it.
type tap struct {
	exchange   string
	bindingKey string
}

// managementConfig is how to reach RabbitMQ's management API, to list the exchanges to tap.
type managementConfig struct {
	url            *url.URL // without credentials
	user, password string
	vhost          string // RABBITMQ_URL's
	interval       time.Duration
}

// tapExchanges is the taps' exchanges, in order, each once (one may have several binding keys).
func tapExchanges(taps []tap) []string {
	out := []string{}
	seen := map[string]bool{}
	for _, t := range taps {
		if !seen[t.exchange] {
			seen[t.exchange] = true
			out = append(out, t.exchange)
		}
	}
	return out
}

func loadConfig() (config, error) {
	c := config{
		rabbitURL:    os.Getenv("RABBITMQ_URL"),
		dataDir:      envOr("DATA_DIR", "/data"),
		retention:    48 * time.Hour,
		maxBodyBytes: 1 << 20,
		maxEvents:    100,

		queueExpires:   24 * time.Hour,
		queueMaxLength: 1_000_000,
	}
	if c.rabbitURL == "" {
		return c, errors.New("RABBITMQ_URL is required, e.g. amqp://user:pass@rabbit:5672/vhost")
	}
	// Checked here rather than left to the consumer's dial, which would retry for ever and log the
	// client's error each time: that quotes the URL, password and all. So the error isn't wrapped.
	if _, err := amqp.ParseURI(c.rabbitURL); err != nil || misplacedUserinfo(c.rabbitURL) {
		return c, errors.New("RABBITMQ_URL is not an AMQP URL like amqp://user:pass@rabbit:5672/vhost " +
			"(percent-encode any special character in the username, password or vhost)")
	}

	// RABBITMQ_EXCHANGES takes priority: set, the management API is neither configured nor asked,
	// so rabbit-tap runs without its credentials.
	raw := os.Getenv("RABBITMQ_EXCHANGES")
	if strings.TrimSpace(raw) == "" {
		m, err := loadManagementConfig(c.rabbitURL)
		if err != nil {
			return c, err
		}
		c.management = m
	}
	for _, part := range strings.Split(raw, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		// Split on the first colon only: binding keys may not contain one, but be lenient.
		ex, key, found := strings.Cut(part, ":")
		if !found {
			key = "#"
		}
		c.taps = append(c.taps, tap{exchange: ex, bindingKey: key})
	}

	port, err := listenPort()
	if err != nil {
		return c, err
	}
	c.listenAddr = "0.0.0.0:" + port

	if v := os.Getenv("RETENTION"); v != "" {
		d, err := time.ParseDuration(v)
		if err != nil || d <= 0 {
			return c, fmt.Errorf("RETENTION %q is not a positive duration like 48h", v)
		}
		c.retention = d
	}
	if v := os.Getenv("MAX_BODY_BYTES"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n <= 0 {
			return c, fmt.Errorf("MAX_BODY_BYTES %q is not a positive integer", v)
		}
		c.maxBodyBytes = n
	}
	if v := os.Getenv("MAX_EVENTS"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n <= 0 {
			return c, fmt.Errorf("MAX_EVENTS %q is not a positive integer", v)
		}
		c.maxEvents = n
	}
	if v := os.Getenv("QUEUE_EXPIRES"); v != "" {
		d, err := time.ParseDuration(v)
		if err != nil || d < time.Second {
			return c, fmt.Errorf("QUEUE_EXPIRES %q is not a duration of at least 1s, like 24h", v)
		}
		c.queueExpires = d
	}
	if v := os.Getenv("QUEUE_MAX_LENGTH"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n <= 0 {
			return c, fmt.Errorf("QUEUE_MAX_LENGTH %q is not a positive integer", v)
		}
		c.queueMaxLength = n
	}
	if c.management == nil && len(c.taps) == 0 {
		return c, errors.New("RABBITMQ_EXCHANGES names no exchange")
	}
	c.queueName = os.Getenv("RABBITMQ_QUEUE")
	if c.queueName == "" {
		c.queueName = defaultQueueName(c)
	}
	return c, nil
}

// misplacedUserinfo reports an unescaped "@" after the host of a URL. An unescaped "/", "?" or "#"
// in a password can end the host early and still parse (amqp://user:12/pass@rabbit), which leaves
// the rest of the password in the vhost or the management API's address, and both are logged.
func misplacedUserinfo(raw string) bool {
	u, err := url.Parse(raw)
	return err != nil || strings.Contains(u.Opaque+u.EscapedPath()+u.RawQuery+u.EscapedFragment(), "@")
}

// loadManagementConfig reads RABBITMQ_MANAGEMENT_URL and DISCOVERY_INTERVAL, for tapping every
// exchange when RABBITMQ_EXCHANGES is unset. The credentials are the URL's own, or else
// RABBITMQ_URL's; the vhost is always RABBITMQ_URL's, since that is where the queue is.
func loadManagementConfig(rabbitURL string) (*managementConfig, error) {
	raw := os.Getenv("RABBITMQ_MANAGEMENT_URL")
	if raw == "" {
		return nil, errors.New(`set RABBITMQ_EXCHANGES to the exchanges to tap, e.g. "events:#,audit" ` +
			`("amq.rabbitmq.trace:publish.#" for the firehose), or RABBITMQ_MANAGEMENT_URL, ` +
			`e.g. http://rabbit:15672, to tap every exchange in the vhost`)
	}
	u, err := url.Parse(raw)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" || misplacedUserinfo(raw) {
		// Not quoted: it may hold a password.
		return nil, errors.New("RABBITMQ_MANAGEMENT_URL is not an http(s) URL like http://rabbit:15672")
	}
	amqpURI, err := amqp.ParseURI(rabbitURL)
	if err != nil {
		return nil, errors.New("RABBITMQ_URL is not an AMQP URL like amqp://user:pass@rabbit:5672/vhost")
	}
	m := &managementConfig{user: amqpURI.Username, password: amqpURI.Password, vhost: amqpURI.Vhost, interval: 30 * time.Second}
	if u.User != nil {
		m.user = u.User.Username()
		m.password, _ = u.User.Password()
	}
	u.User = nil
	m.url = u
	if v := os.Getenv("DISCOVERY_INTERVAL"); v != "" {
		d, err := time.ParseDuration(v)
		if err != nil || d < time.Second {
			return nil, fmt.Errorf("DISCOVERY_INTERVAL %q is not a duration of at least 1s, like 30s", v)
		}
		m.interval = d
	}
	return m, nil
}

// defaultQueueName derives the queue name from everything that is fixed when the queue is
// declared: its bindings and its arguments. Change any of them and rabbit-tap starts on a fresh
// queue, rather than keeping stale bindings or failing on arguments that no longer match; the
// old queue, now unused, expires on its own after QUEUE_EXPIRES. Discovered bindings change as
// exchanges come and go, and are kept up to date on the queue itself, so discovery names its
// queue by the mode alone.
func defaultQueueName(c config) string {
	parts := make([]string, 0, len(c.taps)+3)
	for _, t := range c.taps {
		parts = append(parts, t.exchange+"\x00"+t.bindingKey)
	}
	if c.management != nil {
		parts = append(parts, "\x00discover")
	}
	sort.Strings(parts)
	parts = append(parts, c.queueExpires.String(), strconv.Itoa(c.queueMaxLength))
	sum := sha256.Sum256([]byte(strings.Join(parts, "\x01")))
	return "rabbit-tap." + hex.EncodeToString(sum[:4])
}

// listenPort is PORT (default 8080), as Railway, Heroku and similar platforms set it.
func listenPort() (string, error) {
	port := envOr("PORT", "8080")
	if n, err := strconv.Atoi(port); err != nil || n < 1 || n > 65535 {
		return "", fmt.Errorf("PORT %q is not a port number", port)
	}
	return port, nil
}

func envOr(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func main() {
	// `rabbit-tap healthcheck` is the container's HEALTHCHECK: the runtime image has no curl.
	if len(os.Args) > 1 && os.Args[1] == "healthcheck" {
		os.Exit(healthcheck())
	}

	slog.SetDefault(slog.New(slog.NewTextHandler(os.Stdout, nil)))

	cfg, err := loadConfig()
	if err != nil {
		slog.Error("config", "err", err)
		os.Exit(2)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if err := os.MkdirAll(cfg.dataDir, 0o755); err != nil {
		slog.Error("data dir", "dir", cfg.dataDir, "err", err)
		os.Exit(1)
	}
	store, err := openStore(filepath.Join(cfg.dataDir, "events.db"))
	if err != nil {
		slog.Error("open store", "err", err)
		os.Exit(1)
	}
	defer store.Close()

	hub := newHub()
	incoming := make(chan rawEvent, 1024)

	// The newest id stored before the writer starts: the events up to it are counted for the
	// activity chart from the database, in the background, and every later one by the writer.
	seedUpTo, err := store.MaxID(ctx)
	if err != nil {
		slog.Error("read store", "err", err)
		os.Exit(1)
	}
	act := newActivity(statsBucket, statsWindow)
	go act.seed(ctx, store, seedUpTo)

	go runWriter(ctx, store, hub, act, incoming)
	go runRetention(ctx, store, cfg.retention)
	var b binder = staticTaps{taps: cfg.taps}
	if cfg.management != nil {
		b = newDiscovery(cfg.management)
		slog.Info("tapping every exchange the management API lists", "api", cfg.management.url.Redacted(),
			"vhost", cfg.management.vhost, "every", cfg.management.interval.String())
	} else if os.Getenv("RABBITMQ_MANAGEMENT_URL") != "" {
		slog.Info("RABBITMQ_EXCHANGES is set, so RABBITMQ_MANAGEMENT_URL is not used")
	}
	go runConsumer(ctx, cfg, b, incoming)

	srv := &http.Server{
		Addr:              cfg.listenAddr,
		Handler:           newServer(store, hub, act, b.exchanges, cfg.maxEvents),
		ReadHeaderTimeout: 10 * time.Second,
	}
	go func() {
		<-ctx.Done()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutdownCtx)
	}()

	slog.Info("listening", "addr", cfg.listenAddr, "retention", cfg.retention.String(), "queue", cfg.queueName)
	if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		slog.Error("http", "err", err)
		os.Exit(1)
	}
}

func healthcheck() int {
	port, err := listenPort()
	if err != nil {
		return 1
	}
	client := http.Client{Timeout: 3 * time.Second}
	resp, err := client.Get("http://127.0.0.1:" + port + "/healthz")
	if err != nil {
		return 1
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return 1
	}
	return 0
}

// runRetention deletes events older than the retention window, every ten minutes.
func runRetention(ctx context.Context, store *store, retention time.Duration) {
	prune := func() {
		cutoff := time.Now().Add(-retention)
		n, err := store.DeleteBefore(ctx, cutoff)
		if err != nil {
			slog.Warn("retention", "err", err)
			return
		}
		if n > 0 {
			slog.Info("retention", "deleted", n)
		}
	}
	prune()
	t := time.NewTicker(10 * time.Minute)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			prune()
		}
	}
}

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

// binder keeps the queue's bindings to the exchanges being tapped. The consumer starts run once
// the queue is declared on a new connection, and cancels its context when the connection ends.
// exchanges is read by the HTTP API, from other goroutines.
type binder interface {
	run(ctx context.Context, conn *amqp.Connection, queue string)
	// exchanges is the exchanges being tapped, in the order the UI gives them their colours.
	exchanges() []string
}

// staticTaps is RABBITMQ_EXCHANGES: a fixed list of bindings, each made once per connection.
type staticTaps struct{ taps []tap }

func (s staticTaps) exchanges() []string { return tapExchanges(s.taps) }

// run binds every tap. Exchanges are declared by their publishers when they first connect, so
// some may not exist yet: those are skipped, and retried every minute, rather than holding up the
// rest.
func (s staticTaps) run(ctx context.Context, conn *amqp.Connection, queue string) {
	pending := bindAll(ctx, conn, queue, s.taps)
	slog.Info("exchanges bound", "bound", len(s.taps)-len(pending), "pending", len(pending))
	retry := time.NewTicker(time.Minute)
	defer retry.Stop()
	for len(pending) > 0 {
		select {
		case <-ctx.Done():
			return
		case <-retry.C:
			if pending = bindAll(ctx, conn, queue, pending); len(pending) == 0 {
				slog.Info("all exchanges bound")
			}
		}
	}
}

// bindAll binds the queue to each tap and returns the ones that failed, to retry later.
func bindAll(ctx context.Context, conn *amqp.Connection, queue string, taps []tap) []tap {
	var failed []tap
	for _, t := range taps {
		if err := bindOne(conn, queue, binding{exchange: t.exchange, key: t.bindingKey}); err != nil {
			if ctx.Err() == nil { // not the connection closing under us
				slog.Warn("exchange not bound; retrying every minute", "exchange", t.exchange, "key", t.bindingKey, "err", err)
			}
			failed = append(failed, t)
		}
	}
	return failed
}

// binding is one binding of rabbit-tap's queue to an exchange.
type binding struct {
	exchange string
	key      string
	args     amqp.Table
}

// id identifies a binding as RabbitMQ does: by its exchange, key and arguments.
func (b binding) id() string {
	args := []byte("{}")
	if len(b.args) > 0 {
		args, _ = json.Marshal(b.args) // map keys are sorted, so equal tables give equal ids
	}
	return b.exchange + "\x00" + b.key + "\x00" + string(args)
}

// bindOne and unbindOne each use a channel of their own, because a failed bind (such as a 404 for
// a missing exchange) closes the channel it was made on.
func bindOne(conn *amqp.Connection, queue string, b binding) error {
	ch, err := conn.Channel()
	if err != nil {
		return err
	}
	defer ch.Close()
	return ch.QueueBind(queue, b.key, b.exchange, false, b.args)
}

func unbindOne(conn *amqp.Connection, queue string, b binding) error {
	ch, err := conn.Channel()
	if err != nil {
		return err
	}
	defer ch.Close()
	return ch.QueueUnbind(queue, b.key, b.exchange, b.args)
}

// discovery taps every exchange in the vhost, as the management API lists them, and keeps up as
// exchanges come and go: it lists them every DISCOVERY_INTERVAL, binds the queue to new ones and
// drops bindings that are no longer wanted. Once discovering, rabbit-tap owns its queue's
// bindings, so any binding it didn't make is removed.
//
// The management API is only listed, never written to: bindings are made over AMQP, with
// RABBITMQ_URL's permissions, as they are for RABBITMQ_EXCHANGES.
type discovery struct {
	api      *managementAPI
	vhost    string
	interval time.Duration

	mu     sync.Mutex
	tapped []string // sorted; read by the HTTP API

	// syncing is held through each sync: the run of a connection that has just ended may still be
	// finishing one as the next connection's starts.
	syncing sync.Mutex
	skipped map[string]string // exchange → why it isn't tapped, logged once each
	failing bool              // the last listing failed, so the next success is logged
}

func newDiscovery(m *managementConfig) *discovery {
	return &discovery{
		api:      &managementAPI{base: m.url, user: m.user, password: m.password, client: &http.Client{Timeout: 10 * time.Second}},
		vhost:    m.vhost,
		interval: m.interval,
		skipped:  map[string]string{},
	}
}

func (d *discovery) exchanges() []string {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.tapped
}

func (d *discovery) run(ctx context.Context, conn *amqp.Connection, queue string) {
	t := time.NewTicker(d.interval)
	defer t.Stop()
	for {
		d.sync(ctx, conn, queue)
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}

// sync lists the vhost's exchanges and bindings and brings the queue's bindings in line with
// them. If the listing fails, the queue keeps the bindings it has until the next try.
func (d *discovery) sync(ctx context.Context, conn *amqp.Connection, queue string) {
	d.syncing.Lock()
	defer d.syncing.Unlock()
	exchanges, bindings, err := d.api.list(ctx, d.vhost)
	if err != nil {
		if ctx.Err() == nil {
			slog.Warn("list exchanges with the management API; keeping the current bindings", "err", err, "in", d.interval.String())
			d.failing = true
		}
		return
	}
	if d.failing {
		slog.Info("management API reachable again")
		d.failing = false
	}

	p := planBindings(exchanges, bindings, queue)
	for name, why := range p.skipped {
		if d.skipped[name] != why {
			slog.Info("exchange not tapped", "exchange", name, "why", why)
		}
	}
	d.skipped = p.skipped

	// Unbind first: a binding that is no longer wanted is removed even if a bind below fails.
	unbound, bound := 0, 0
	for _, b := range p.unbind {
		if err := unbindOne(conn, queue, b); err != nil {
			if ctx.Err() == nil {
				slog.Warn("unbind", "exchange", b.exchange, "key", b.key, "err", err)
			}
			continue
		}
		unbound++
	}
	for _, b := range p.bind {
		// An exchange deleted since it was listed fails with a 404; the next listing drops it.
		if err := bindOne(conn, queue, b); err != nil {
			if ctx.Err() == nil {
				slog.Warn("bind", "exchange", b.exchange, "key", b.key, "err", err)
			}
			continue
		}
		bound++
	}

	d.mu.Lock()
	before := d.tapped
	d.tapped = p.tapped
	d.mu.Unlock()
	added, removed := diffNames(before, p.tapped)
	if len(added) > 0 {
		slog.Info("tapping exchanges", "exchanges", strings.Join(added, ","))
	}
	if len(removed) > 0 {
		slog.Info("no longer tapping exchanges", "exchanges", strings.Join(removed, ","))
	}
	if bound+unbound > 0 {
		slog.Debug("bindings synced", "bound", bound, "unbound", unbound)
	}
}

// bindingPlan is what one listing of the management API asks of the queue's bindings.
type bindingPlan struct {
	tapped  []string          // the exchanges tapped, sorted
	skipped map[string]string // the exchanges not tapped, and why
	bind    []binding         // wanted and missing
	unbind  []binding         // present and no longer wanted
}

// planBindings works out the bindings the queue should have to see every message published to
// each exchange, without changing where any message goes for anyone else:
//
//   - A topic, fanout or headers exchange gets one binding that matches everything (`#` for a
//     topic exchange; a headers binding with no arguments matches every message).
//   - A direct exchange can't be bound to everything, so the queue is bound with each key (and
//     arguments) the exchange's other bindings use. That sees every message the exchange routes
//     anywhere; a message no binding matches is dropped by RabbitMQ anyway.
//   - An exchange with an alternate exchange is mirrored the same way, whatever its type: a
//     binding matching everything would leave no message unroutable, so the alternate exchange
//     would never again receive one. Mirrored, the messages that reach the alternate exchange
//     still do, and are seen there.
//   - Exchanges that route each message to only one of their queues (consistent hash, random) are
//     skipped: a binding there would take messages from the consumers rather than copy them.
//     So are the default exchange, which can't be bound to, and amq.rabbitmq.* (the firehose and
//     the broker's log), whose messages are copies or about the broker itself.
func planBindings(exchanges []exchangeInfo, bindings []bindingInfo, queue string) bindingPlan {
	p := bindingPlan{tapped: []string{}, skipped: map[string]string{}}
	want := map[string]binding{}

	// The bindings others have, by exchange, for mirroring; and the queue's own.
	others := map[string][]binding{}
	have := map[string]binding{}
	for _, b := range bindings {
		nb := binding{exchange: b.Source, key: b.RoutingKey, args: b.Arguments}
		if b.DestinationType == "queue" && b.Destination == queue {
			if b.Source != "" { // every queue's implicit binding to the default exchange
				have[nb.id()] = nb
			}
			continue
		}
		others[b.Source] = append(others[b.Source], nb)
	}

	for _, e := range exchanges {
		switch {
		case e.Name == "":
			continue // the default exchange: not listed as skipped, as it can't be tapped at all
		case strings.HasPrefix(e.Name, "amq.rabbitmq."):
			p.skipped[e.Name] = "internal to RabbitMQ; for the firehose, set RABBITMQ_EXCHANGES"
			continue
		}
		kind := e.Type
		if kind == "x-delayed-message" { // the delayed-message plugin routes as its x-delayed-type
			kind, _ = e.Arguments["x-delayed-type"].(string)
		}
		_, alternate := e.Arguments["alternate-exchange"]
		switch {
		case kind == "direct" || (alternate && (kind == "topic" || kind == "fanout" || kind == "headers")):
			for _, b := range others[e.Name] {
				want[b.id()] = b
			}
		case kind == "topic":
			b := binding{exchange: e.Name, key: "#"}
			want[b.id()] = b
		case kind == "fanout", kind == "headers":
			b := binding{exchange: e.Name}
			want[b.id()] = b
		default:
			p.skipped[e.Name] = fmt.Sprintf("type %q may route each message to only one queue, so a binding would take messages from its consumers", e.Type)
			continue
		}
		p.tapped = append(p.tapped, e.Name)
	}
	sort.Strings(p.tapped)

	for id, b := range want {
		if _, ok := have[id]; !ok {
			p.bind = append(p.bind, b)
		}
	}
	for id, b := range have {
		if _, ok := want[id]; !ok {
			p.unbind = append(p.unbind, b)
		}
	}
	sortBindings(p.bind)
	sortBindings(p.unbind)
	return p
}

func sortBindings(bs []binding) {
	sort.Slice(bs, func(i, j int) bool { return bs[i].id() < bs[j].id() })
}

// diffNames is what is in b and not a, and in a and not b. Both are sorted.
func diffNames(a, b []string) (added, removed []string) {
	in := func(s []string, x string) bool {
		i := sort.SearchStrings(s, x)
		return i < len(s) && s[i] == x
	}
	for _, x := range b {
		if !in(a, x) {
			added = append(added, x)
		}
	}
	for _, x := range a {
		if !in(b, x) {
			removed = append(removed, x)
		}
	}
	return added, removed
}

// managementAPI lists exchanges and bindings through RabbitMQ's management HTTP API.
type managementAPI struct {
	base           *url.URL // without credentials, so it can never be logged with them
	user, password string
	client         *http.Client
}

type exchangeInfo struct {
	Name      string     `json:"name"`
	Type      string     `json:"type"`
	Arguments amqp.Table `json:"arguments"`
}

type bindingInfo struct {
	Source          string     `json:"source"`
	Destination     string     `json:"destination"`
	DestinationType string     `json:"destination_type"`
	RoutingKey      string     `json:"routing_key"`
	Arguments       amqp.Table `json:"arguments"`
}

// list fetches the vhost's exchanges and every binding in it.
func (m *managementAPI) list(ctx context.Context, vhost string) ([]exchangeInfo, []bindingInfo, error) {
	var exchanges []exchangeInfo
	if err := m.get(ctx, "exchanges/"+url.PathEscape(vhost), "name,type,arguments", &exchanges); err != nil {
		return nil, nil, err
	}
	var bindings []bindingInfo
	if err := m.get(ctx, "bindings/"+url.PathEscape(vhost), "source,destination,destination_type,routing_key,arguments", &bindings); err != nil {
		return nil, nil, err
	}
	for i := range exchanges {
		exchanges[i].Arguments = normalizeTable(exchanges[i].Arguments)
	}
	for i := range bindings {
		bindings[i].Arguments = normalizeTable(bindings[i].Arguments)
	}
	return exchanges, bindings, nil
}

func (m *managementAPI) get(ctx context.Context, path, columns string, into any) error {
	// The vhost is escaped into the path ("/" is %2F), so the URL is built as text and parsed,
	// rather than joined, which would unescape it.
	u, err := url.Parse(strings.TrimSuffix(m.base.String(), "/") + "/api/" + path + "?columns=" + url.QueryEscape(columns))
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
	if err != nil {
		return err
	}
	req.SetBasicAuth(m.user, m.password)
	req.Header.Set("Accept", "application/json")
	resp, err := m.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 64<<20))
	if err != nil {
		return fmt.Errorf("GET %s: %w", u.EscapedPath(), err)
	}
	if resp.StatusCode != http.StatusOK {
		msg := strings.TrimSpace(string(body))
		if len(msg) > 200 {
			msg = msg[:200] + "…"
		}
		return fmt.Errorf("GET %s: %s: %s", u.EscapedPath(), resp.Status, msg)
	}
	dec := json.NewDecoder(bytes.NewReader(body))
	dec.UseNumber()
	if err := dec.Decode(into); err != nil {
		return fmt.Errorf("GET %s: %w", u.EscapedPath(), err)
	}
	return nil
}

// normalizeTable makes arguments decoded from the API fit to send over AMQP. They are decoded with
// UseNumber, so numbers arrive as json.Number, which AMQP can't encode: each becomes an int64 where
// it is whole and a float64 otherwise. Decoded as float64 instead, a whole number would be bound as
// a float, list back as 1.0 rather than 1, never match the binding it mirrors, and be unbound and
// bound again on every sync.
func normalizeTable(t amqp.Table) amqp.Table {
	if len(t) == 0 {
		return nil
	}
	return normalizeArgs(t).(amqp.Table)
}

func normalizeArgs(v any) any {
	switch x := v.(type) {
	case json.Number:
		if n, err := strconv.ParseInt(string(x), 10, 64); err == nil {
			return n
		}
		f, _ := x.Float64()
		return f
	case amqp.Table:
		for k, e := range x {
			x[k] = normalizeArgs(e)
		}
		return x
	case map[string]any:
		t := amqp.Table{}
		for k, e := range x {
			t[k] = normalizeArgs(e)
		}
		return t
	case []any:
		for i, e := range x {
			x[i] = normalizeArgs(e)
		}
		return x
	}
	return v
}

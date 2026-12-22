package main

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

func ids(bs []binding) []string {
	out := []string{}
	for _, b := range bs {
		out = append(out, strings.ReplaceAll(b.id(), "\x00", " "))
	}
	return out
}

func TestPlanBindings(t *testing.T) {
	const q = "rabbit-tap.x"
	exchanges := []exchangeInfo{
		{Name: "", Type: "direct"},
		{Name: "amq.rabbitmq.trace", Type: "topic"},
		{Name: "events", Type: "topic"},
		{Name: "audit", Type: "fanout"},
		{Name: "hdr", Type: "headers"},
		{Name: "jobs", Type: "direct"},
		{Name: "quiet", Type: "direct"},
		{Name: "orders", Type: "topic", Arguments: amqp.Table{"alternate-exchange": "unrouted"}},
		{Name: "later", Type: "x-delayed-message", Arguments: amqp.Table{"x-delayed-type": "fanout"}},
		{Name: "shards", Type: "x-consistent-hash"},
	}
	bindings := []bindingInfo{
		{Source: "", Destination: q, DestinationType: "queue", RoutingKey: q},
		{Source: "jobs", Destination: "worker", DestinationType: "queue", RoutingKey: "run"},
		{Source: "jobs", Destination: "other", DestinationType: "queue", RoutingKey: "run"}, // the same key twice
		{Source: "jobs", Destination: "archive", DestinationType: "exchange", RoutingKey: "done"},
		{Source: "orders", Destination: "billing", DestinationType: "queue", RoutingKey: "order.*"},
		{Source: "shards", Destination: "s1", DestinationType: "queue", RoutingKey: "1"},
		// What the queue has already: one still wanted, and one left from an exchange's old bindings.
		{Source: "events", Destination: q, DestinationType: "queue", RoutingKey: "#"},
		{Source: "jobs", Destination: q, DestinationType: "queue", RoutingKey: "gone"},
		// Another queue of the same name in a binding to an exchange is not ours.
		{Source: "audit", Destination: q, DestinationType: "exchange"},
	}
	p := planBindings(exchanges, bindings, q)

	if want := []string{"audit", "events", "hdr", "jobs", "later", "orders", "quiet"}; !reflect.DeepEqual(p.tapped, want) {
		t.Errorf("tapped = %v, want %v", p.tapped, want)
	}
	if _, ok := p.skipped["shards"]; !ok {
		t.Errorf("consistent-hash exchange not skipped: %v", p.skipped)
	}
	if _, ok := p.skipped["amq.rabbitmq.trace"]; !ok {
		t.Errorf("firehose not skipped: %v", p.skipped)
	}
	if want := []string{"audit  {}", "hdr  {}", "jobs done {}", "jobs run {}", "later  {}", "orders order.* {}"}; !reflect.DeepEqual(ids(p.bind), want) {
		t.Errorf("bind = %v, want %v", ids(p.bind), want)
	}
	if want := []string{"jobs gone {}"}; !reflect.DeepEqual(ids(p.unbind), want) {
		t.Errorf("unbind = %v, want %v", ids(p.unbind), want)
	}

	// Once made, the same listing asks for nothing more.
	for _, b := range p.bind {
		bindings = append(bindings, bindingInfo{Source: b.exchange, Destination: q, DestinationType: "queue", RoutingKey: b.key, Arguments: b.args})
	}
	var kept []bindingInfo
	for _, b := range bindings {
		if !(b.Source == "jobs" && b.RoutingKey == "gone") {
			kept = append(kept, b)
		}
	}
	if p := planBindings(exchanges, kept, q); len(p.bind)+len(p.unbind) > 0 {
		t.Errorf("second plan: bind %v, unbind %v", ids(p.bind), ids(p.unbind))
	}
}

// Header arguments are mirrored as they are listed, numbers included.
func TestManagementAPIListsAndNormalizes(t *testing.T) {
	var paths []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		paths = append(paths, r.URL.EscapedPath())
		if u, p, _ := r.BasicAuth(); u != "tap" || p != "secret" {
			http.Error(w, `{"error":"not_authorized"}`, http.StatusUnauthorized)
			return
		}
		switch {
		case strings.HasPrefix(r.URL.Path, "/prefix/api/exchanges/"):
			fmt.Fprint(w, `[{"name":"hdr","type":"headers","arguments":{"alternate-exchange":"ae"}}]`)
		case strings.HasPrefix(r.URL.Path, "/prefix/api/bindings/"):
			fmt.Fprint(w, `[{"source":"hdr","destination":"q","destination_type":"queue","routing_key":"",
				"arguments":{"x-match":"any","n":1,"f":1.5,"nested":{"m":2}}}]`)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	base, _ := url.Parse(srv.URL + "/prefix/")
	api := &managementAPI{base: base, user: "tap", password: "secret", client: srv.Client()}
	exchanges, bindings, err := api.list(context.Background(), "/")
	if err != nil {
		t.Fatal(err)
	}
	if want := []string{"/prefix/api/exchanges/%2F", "/prefix/api/bindings/%2F"}; !reflect.DeepEqual(paths, want) {
		t.Errorf("paths = %v, want %v", paths, want)
	}
	if len(exchanges) != 1 || exchanges[0].Arguments["alternate-exchange"] != "ae" {
		t.Errorf("exchanges = %+v", exchanges)
	}
	args := bindings[0].Arguments
	if args["n"] != int64(1) || args["f"] != 1.5 || args["x-match"] != "any" {
		t.Errorf("arguments = %#v", args)
	}
	if nested, ok := args["nested"].(amqp.Table); !ok || nested["m"] != int64(2) {
		t.Errorf("nested = %#v", args["nested"])
	}

	api.password = "wrong"
	if _, _, err := api.list(context.Background(), "/"); err == nil || !strings.Contains(err.Error(), "401") {
		t.Errorf("err = %v, want a 401", err)
	}
}

func TestConfigChoosesExchangesOverManagement(t *testing.T) {
	t.Setenv("RABBITMQ_URL", "amqp://u:p@rabbit:5672/prod")
	t.Setenv("RABBITMQ_MANAGEMENT_URL", "http://rabbit:15672")
	t.Setenv("RABBITMQ_EXCHANGES", "events")
	t.Setenv("DISCOVERY_INTERVAL", "not a duration") // not read: the management API isn't used
	c, err := loadConfig()
	if err != nil {
		t.Fatal(err)
	}
	if c.management != nil || len(c.taps) != 1 {
		t.Errorf("management = %v, taps = %v", c.management, c.taps)
	}

	t.Setenv("RABBITMQ_EXCHANGES", "")
	t.Setenv("DISCOVERY_INTERVAL", "")
	t.Setenv("RABBITMQ_MANAGEMENT_URL", "https://admin:pw@rabbit:15671/mgmt")
	c, err = loadConfig()
	if err != nil {
		t.Fatal(err)
	}
	m := c.management
	if m == nil || m.url.String() != "https://rabbit:15671/mgmt" || m.user != "admin" || m.password != "pw" || m.vhost != "prod" || m.interval != 30*time.Second {
		t.Errorf("management = %+v", m)
	}
	if !strings.HasPrefix(c.queueName, "rabbit-tap.") {
		t.Errorf("queue = %q", c.queueName)
	}

	// Without credentials of its own, the API is asked with RABBITMQ_URL's.
	t.Setenv("RABBITMQ_MANAGEMENT_URL", "http://rabbit:15672")
	if c, err = loadConfig(); err != nil || c.management.user != "u" || c.management.password != "p" {
		t.Errorf("management = %+v, err = %v", c.management, err)
	}

	t.Setenv("RABBITMQ_MANAGEMENT_URL", "")
	if _, err := loadConfig(); err == nil || !strings.Contains(err.Error(), "RABBITMQ_MANAGEMENT_URL") {
		t.Errorf("err = %v", err)
	}
}

// A malformed URL stops the start, and what is logged names the variable and never the password.
func TestConfigRefusesMalformedURLsWithoutQuotingThem(t *testing.T) {
	rests := []string{
		"://alice:hunter2@bro ker:5672",
		"://alice:hunter2@broker:56x72",
		"://alice:hunter2#x@broker:5672",
		"://alice:hunter2/x@broker:5672",
		"://alice:hunter2?x@broker:5672",
		"://alice:hunter2%zz@broker:5672",
		"://alice:12/hunter2@broker:5672",
		":/alice:hunter2@broker:5672",
	}
	check := func(variable, value string) {
		t.Helper()
		t.Setenv(variable, value)
		_, err := loadConfig()
		if err == nil {
			t.Errorf("%s=%q was accepted", variable, value)
			return
		}
		if msg := err.Error(); !strings.HasPrefix(msg, variable+" is not") || strings.Contains(msg, "hunter2") || strings.Contains(msg, "alice") {
			t.Errorf("%s=%q: err = %v", variable, value, err)
		}
	}

	t.Setenv("RABBITMQ_EXCHANGES", "events")
	for _, rest := range rests {
		check("RABBITMQ_URL", "amqp"+rest)
	}
	check("RABBITMQ_URL", "alice:hunter2@broker:5672")
	check("RABBITMQ_URL", "http://alice:hunter2@broker:5672")

	// An escaped "@" is a legitimate vhost.
	t.Setenv("RABBITMQ_URL", "amqp://alice:hunter2@broker:5672/a%40b")
	if _, err := loadConfig(); err != nil {
		t.Errorf("err = %v", err)
	}

	t.Setenv("RABBITMQ_EXCHANGES", "")
	for _, rest := range rests {
		check("RABBITMQ_MANAGEMENT_URL", "http"+rest)
	}
}

// TestDiscoveryAgainstRabbitMQ runs discovery against a real broker, with RABBITMQ_TEST_URL and
// RABBITMQ_TEST_MANAGEMENT_URL set (a throwaway vhost: it declares exchanges and a queue in it).
func TestDiscoveryAgainstRabbitMQ(t *testing.T) {
	amqpURL, mgmtURL := os.Getenv("RABBITMQ_TEST_URL"), os.Getenv("RABBITMQ_TEST_MANAGEMENT_URL")
	if amqpURL == "" || mgmtURL == "" {
		t.Skip("RABBITMQ_TEST_URL and RABBITMQ_TEST_MANAGEMENT_URL not set")
	}
	t.Setenv("RABBITMQ_URL", amqpURL)
	t.Setenv("RABBITMQ_MANAGEMENT_URL", mgmtURL)
	t.Setenv("RABBITMQ_EXCHANGES", "")
	m, err := loadManagementConfig(amqpURL)
	if err != nil {
		t.Fatal(err)
	}
	conn, err := amqp.Dial(amqpURL)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() }) // after the exchanges' cleanups, which use it
	ch, err := conn.Channel()
	if err != nil {
		t.Fatal(err)
	}
	defer ch.Close()

	suffix := fmt.Sprint(time.Now().UnixNano())
	name := func(s string) string { return "tap-test." + s + "." + suffix }
	declare := func(n, kind string, args amqp.Table) {
		t.Helper()
		if err := ch.ExchangeDeclare(n, kind, false, false, false, false, args); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if c, err := conn.Channel(); err == nil {
				c.ExchangeDelete(n, false, false)
				c.Close()
			}
		})
	}
	topic, fanout, headers, direct, withAE, unrouted := name("topic"), name("fanout"), name("headers"), name("direct"), name("ae"), name("unrouted")
	declare(topic, "topic", nil)
	declare(fanout, "fanout", nil)
	declare(headers, "headers", nil)
	declare(direct, "direct", nil)
	declare(unrouted, "fanout", nil)
	declare(withAE, "topic", amqp.Table{"alternate-exchange": unrouted})

	// Another consumer's queue, bound to the direct exchange and to the one with an alternate.
	other, err := ch.QueueDeclare("", false, true, true, false, nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, b := range [][2]string{{direct, "run"}, {withAE, "order.*"}} {
		if err := ch.QueueBind(other.Name, b[1], b[0], false, nil); err != nil {
			t.Fatal(err)
		}
	}
	aeQueue, err := ch.QueueDeclare("", false, true, true, false, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := ch.QueueBind(aeQueue.Name, "", unrouted, false, nil); err != nil {
		t.Fatal(err)
	}

	tapQueue, err := ch.QueueDeclare(name("queue"), false, false, true, false, nil)
	if err != nil {
		t.Fatal(err)
	}
	d := newDiscovery(m)
	d.sync(context.Background(), conn, tapQueue.Name)
	for _, ex := range []string{topic, fanout, headers, direct, withAE, unrouted} {
		if !contains(d.exchanges(), ex) {
			t.Errorf("%s not tapped: %v", ex, d.exchanges())
		}
	}

	publish := func(ex, key string, headers amqp.Table) {
		t.Helper()
		if err := ch.Publish(ex, key, false, false, amqp.Publishing{Body: []byte(ex + " " + key), Headers: headers}); err != nil {
			t.Fatal(err)
		}
	}
	publish(topic, "a.b", nil)
	publish(fanout, "", nil)
	publish(headers, "", amqp.Table{"kind": "x"})
	publish(direct, "run", nil)
	publish(direct, "nobody", nil) // routed nowhere: not seen
	publish(withAE, "order.new", nil)
	publish(withAE, "refund", nil) // unroutable: still goes to the alternate exchange

	got := drain(t, ch, tapQueue.Name)
	want := []string{
		topic + " a.b", fanout + " ", headers + " ", direct + " run", withAE + " order.new",
		withAE + " refund", // seen through the alternate exchange, which it was published through
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("tapped\n got %q\nwant %q", got, want)
	}
	if got := drain(t, ch, aeQueue.Name); !reflect.DeepEqual(got, []string{withAE + " refund"}) {
		t.Errorf("the alternate exchange's own queue got %q", got)
	}

	// An exchange deleted is dropped; one made later is picked up; a binding no longer mirrored
	// is removed.
	if err := ch.ExchangeDelete(fanout, false, false); err != nil {
		t.Fatal(err)
	}
	later := name("later")
	declare(later, "topic", nil)
	if err := ch.QueueUnbind(other.Name, "run", direct, nil); err != nil {
		t.Fatal(err)
	}
	d.sync(context.Background(), conn, tapQueue.Name)
	if contains(d.exchanges(), fanout) || !contains(d.exchanges(), later) {
		t.Errorf("after changes: %v", d.exchanges())
	}
	publish(later, "x", nil)
	publish(direct, "run", nil)
	if got := drain(t, ch, tapQueue.Name); !reflect.DeepEqual(got, []string{later + " x"}) {
		t.Errorf("after changes, tapped %q", got)
	}

	// And a sync with nothing changed binds and unbinds nothing.
	exchanges, bindings, err := d.api.list(context.Background(), m.vhost)
	if err != nil {
		t.Fatal(err)
	}
	if p := planBindings(exchanges, bindings, tapQueue.Name); len(p.bind)+len(p.unbind) > 0 {
		t.Errorf("settled plan: bind %v, unbind %v", ids(p.bind), ids(p.unbind))
	}
}

func contains(s []string, x string) bool {
	for _, y := range s {
		if y == x {
			return true
		}
	}
	return false
}

// drain gets every message waiting in the queue, as "<body>", once publishing has settled.
func drain(t *testing.T, ch *amqp.Channel, queue string) []string {
	t.Helper()
	time.Sleep(200 * time.Millisecond)
	out := []string{}
	for {
		d, ok, err := ch.Get(queue, true)
		if err != nil {
			t.Fatal(err)
		}
		if !ok {
			return out
		}
		out = append(out, string(d.Body))
	}
}

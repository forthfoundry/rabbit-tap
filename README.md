# rabbit-tap

**See every message going through your RabbitMQ exchanges, live, in your browser.**

rabbit-tap binds its own queue to the exchanges you name and shows each message as it arrives: when it was received, the exchange (and routing key) it came from, and the body. Click a row for the full body, pretty-printed and highlighted if it is JSON. Nothing about your existing consumers changes.

![rabbit-tap's live table of messages, newest first](docs/screenshot-events.webp)

![One message opened, with its body formatted as JSON](docs/screenshot-event-body.webp)

- **Live.** New messages stream into the page as they arrive; pause to look at something without it scrolling away.
- **Doesn't miss anything.** Its queue is durable, so messages published while rabbit-tap restarts wait for it.
- **Keeps history.** Messages are stored in SQLite for 48 hours (configurable), so you can see what happened while you weren't looking.
- **Small.** One static Go binary with the web UI embedded, in a distroless image of about 24 MB, using a few MB of memory at rest.
- **Taps everything if you want.** Give it the management API and it taps every exchange in the vhost, picking up new ones as they appear. Or point it at RabbitMQ's firehose and it shows every message published in a vhost, labelled with its real exchange.

## Quick start

Images are published to the GitHub Container Registry on every push:

```bash
docker run -d --name rabbit-tap -p 8080:8080 \
  -v rabbit-tap-data:/data \
  -e RABBITMQ_URL='amqp://user:pass@rabbit:5672/vhost' \
  -e RABBITMQ_EXCHANGES='events:#,audit' \
  ghcr.io/forthfoundry/rabbit-tap:main
```

Then open http://localhost:8080.

> rabbit-tap has no authentication, and shows message bodies to anyone who can reach it. Keep it on a private network, or behind an authenticating proxy.

Each image is tagged with the full commit SHA it was built from and with its branch name, so `:main` follows the main branch and `:<sha>` pins one build.

## How it taps

rabbit-tap reads from its own durable queue, bound to each configured exchange. Your consumers' queues are never touched.

- **It doesn't miss messages while it's down.** The queue outlives the connection, so messages published while rabbit-tap is stopped, restarting or redeploying wait for it, and arrive when it comes back.
- **The queue cleans itself up.** It is declared with `x-expires`, so RabbitMQ deletes it once it has gone `QUEUE_EXPIRES` (24h) with no consumer. That covers a rabbit-tap you've removed, and an outage longer than that.
- **The queue's size is capped.** It holds at most `QUEUE_MAX_LENGTH` messages while rabbit-tap is away. Past that, the oldest are dropped.
- **Messages are acknowledged only after they're written to SQLite.** A crash means redelivery, not loss. In a crash between the write and the acknowledgement, a message can be stored twice.
- **Missing exchanges don't block the rest.** Exchanges are usually created by their publishers on first connect, so some may not exist yet. rabbit-tap binds every exchange it can, logs the ones it couldn't, and retries those every minute. (When it taps every exchange, it binds them as they appear instead; see below.)
- **Only one instance reads a queue.** It consumes exclusively, so a second rabbit-tap pointed at the same queue is refused (and keeps retrying) rather than taking half the messages.

A binding that matches everything (`#` on a topic exchange) leaves no message on that exchange unroutable. So a publisher using the `mandatory` flag no longer gets unroutable messages returned while rabbit-tap is bound, and an exchange's alternate exchange no longer receives any, unless rabbit-tap mirrors its bindings instead, as it does when it taps every exchange.

The queue name is `rabbit-tap.<hash>`, where the hash covers the bindings (or, when tapping every exchange, just that), `QUEUE_EXPIRES` and `QUEUE_MAX_LENGTH`. Changing any of them moves rabbit-tap to a fresh queue rather than keeping stale bindings or failing on arguments RabbitMQ won't change in place. The old queue then expires on its own. Messages published during the switch go to the old queue and are not read. Set `RABBITMQ_QUEUE` to choose the name yourself. You then have to delete the queue yourself after changing those settings.

## Tapping every exchange

Leave `RABBITMQ_EXCHANGES` unset and set `RABBITMQ_MANAGEMENT_URL` instead, and rabbit-tap taps every exchange in `RABBITMQ_URL`'s vhost:

```bash
RABBITMQ_URL='amqp://user:pass@rabbit:5672/vhost'
RABBITMQ_MANAGEMENT_URL='http://rabbit:15672'
```

It lists the vhost's exchanges and bindings through the management API at start and every `DISCOVERY_INTERVAL` (30s). A new exchange is tapped at the next listing, and a deleted one drops out of the page's list. It only ever reads from the management API: bindings are made over AMQP with `RABBITMQ_URL`'s permissions, as they are with `RABBITMQ_EXCHANGES`. The management API's credentials are the URL's own (`http://user:pass@rabbit:15672`) or else `RABBITMQ_URL`'s; the user needs at least the `monitoring` tag, or `management` with access to the vhost.

Each exchange is tapped so that every message it routes is seen, without changing where any message goes for anyone else:

- **Topic, fanout and headers exchanges** get one binding that matches everything.
- **Direct exchanges** can't be bound to everything, so rabbit-tap binds the same keys the exchange's other bindings use. That sees every message the exchange delivers anywhere; a message no binding matches was dropped by RabbitMQ anyway.
- **Exchanges with an alternate exchange** are mirrored the same way, whatever their type, so that unroutable messages still reach the alternate exchange, and are seen there.
- **Delayed-message exchanges** are tapped as their `x-delayed-type`.
- **Not tapped:** exchanges that route each message to only one queue (consistent hash, random), where a binding would take messages away from their consumers; the default exchange, which can't be bound to; and `amq.rabbitmq.*`. For the firehose, set `RABBITMQ_EXCHANGES` as below. Each skipped exchange is logged once, with why.

While tapping every exchange, rabbit-tap owns its queue's bindings: at each listing it binds what's missing and removes any binding it no longer wants, including ones it didn't make. If the management API can't be reached, the queue keeps the bindings it has, and rabbit-tap tries again at the next interval.

`RABBITMQ_EXCHANGES` takes priority: when it is set, the management API is not configured or contacted at all, so rabbit-tap can run without management credentials.

## How much it can take

One rabbit-tap stores roughly 30,000 messages a second with 1 KB bodies, 45,000 with 256 B, 20,000 with 4 KB, 8,000 with 16 KB and 3,000 with 64 KB. Those figures come from emptying a preloaded queue on 4 vCPUs shared with the broker, on a fast local disk; a slower volume lowers the larger sizes most. Past that rate, messages wait in its queue (up to `QUEUE_MAX_LENGTH`) and are stored when the rate drops. Open pages don't slow it down: the writer has a SQLite connection of its own, and the chart's counts are kept in memory.

A page keeps up with about 10,000 messages a second, depending on the browser and machine. A page that falls more than 8,192 events behind is disconnected and reconnects, picking up from the latest. Nothing is lost, since everything is still stored.

## Running

The image runs as the distroless `nonroot` user (uid 65532) and keeps its database in `/data`. Mount a persistent volume there.

A new Docker named volume at `/data` starts out writable; a bind mount has to be writable by uid 65532. On Railway, whose volumes are owned by root, set `RAILWAY_RUN_UID=0`.

To build the image yourself:

```bash
docker build -t rabbit-tap .
```

## Configuration

| Variable | Default | |
|---|---|---|
| `RABBITMQ_URL` | (required) | AMQP URL, including credentials and vhost. |
| `RABBITMQ_EXCHANGES` | (this or `RABBITMQ_MANAGEMENT_URL`) | Comma-separated `exchange[:bindingKey]`. The key defaults to `#` (everything on a topic exchange); fanout exchanges ignore it. Example: `events:order.*,audit`. Takes priority over `RABBITMQ_MANAGEMENT_URL`. |
| `RABBITMQ_MANAGEMENT_URL` | (this or `RABBITMQ_EXCHANGES`) | The management API, e.g. `http://rabbit:15672`, to tap every exchange in the vhost. Used only when `RABBITMQ_EXCHANGES` is unset. Credentials are the URL's own or else `RABBITMQ_URL`'s. See "Tapping every exchange". |
| `DISCOVERY_INTERVAL` | `30s` | How often the management API is asked for the exchanges, when tapping every exchange. |
| `DATA_DIR` | `/data` | Where `events.db` (SQLite) lives. Mount a persistent volume here. |
| `RETENTION` | `48h` | How long events are kept. A Go duration such as `48h` or `90m`. Pruned at start and every 10 minutes. |
| `MAX_EVENTS` | `100` | How many events the page shows at once, newest first, and the most one `GET /api/events` returns. Older events are still stored until `RETENTION`. |
| `MAX_BODY_BYTES` | `1048576` | Bodies larger than this are stored truncated, and are flagged as truncated in the UI. |
| `PORT` | `8080` | The HTTP port, bound on all interfaces (`0.0.0.0`). Platforms such as Railway set it themselves. |
| `QUEUE_EXPIRES` | `24h` | How long the queue survives with no rabbit-tap reading it (RabbitMQ's `x-expires`). |
| `QUEUE_MAX_LENGTH` | `1000000` | The most messages the queue holds while rabbit-tap is away; past that the oldest are dropped. |
| `RABBITMQ_QUEUE` | `rabbit-tap.<hash>` | The queue's name. See "How it taps". |

### Everything in a vhost: the firehose

To capture every message published in a vhost, whichever exchange it goes to, turn on RabbitMQ's firehose and tap its exchange:

```bash
rabbitmqctl trace_on -p <vhost>
RABBITMQ_EXCHANGES='amq.rabbitmq.trace:publish.#'
```

rabbit-tap reads the original exchange and routing key from the trace headers, so the page shows them as if each exchange had been tapped directly. The firehose costs the broker some throughput, so turn it off (`trace_off`) when you're done.

## The page

- At the top, a stacked bar chart of events per exchange per minute over the past hour, counted by the server over everything stored (not just the rows on the page). The server keeps these counts in memory as it stores events, reading the database once at start for the events stored before. Only exchanges with at least one event in the hour are drawn; hover a bar for each one's count that minute. Each exchange has the same colour in the chart and in the table's exchange badges. It refreshes every 30 seconds while open, and not while paused. Collapse it with its header; the page remembers that in a cookie.
- Newest first, updated live over Server-Sent Events. It holds at most the latest `MAX_EVENTS` (100) events; older ones drop off the page but stay in the database.
- **Pause** freezes the table while you look at something, and counts what arrives meanwhile. **Resume** reloads the latest `MAX_EVENTS`.
- The filter box filters the rows on the page.
- Click a row to load the full body: pretty-printed and highlighted if it is JSON, shown as received if not.

## API

| | |
|---|---|
| `GET /api/config` | `{ maxEvents, exchanges }`: `MAX_EVENTS` and the configured exchanges in order (or, when tapping every exchange, those tapped now, sorted), which the UI reads once to size its list and give each exchange its colour. |
| `GET /api/events?limit=<n>&before=<id>&after=<id>` | Event summaries (with a body preview), newest first. `limit` defaults to, and is capped at, `MAX_EVENTS`. |
| `GET /api/events/{id}` | One event, with its full `body`. |
| `GET /api/stats` | Events per exchange per minute over the past hour: `{ from, to, bucketMs, exchanges, buckets: [{ start, counts }] }`, `exchanges` being those with at least one event in the hour, and every bucket counting each of them. Times are unix milliseconds; the last bucket is the minute in progress. |
| `GET /api/stream` | Server-Sent Events, one per stored event. Accepts `Last-Event-ID` (or `?after=<id>`) to replay what was missed. |
| `GET /healthz` | `ok`. The image's `HEALTHCHECK` calls it through `rabbit-tap healthcheck`. |

## Developing

The Go server is the repository root. The UI is a client-only Nuxt 4 app in `web/`, which `nuxt generate` builds to static files. Those files are copied to `ui/dist` and embedded with `go:embed`. Without them the binary still builds and serves the API, and `/` says the UI isn't built in.

```bash
# server (Go 1.26)
RABBITMQ_URL=amqp://guest:guest@localhost:5672/ RABBITMQ_EXCHANGES='events' DATA_DIR=./.data go run .

# UI with hot reload, proxying /api to the server above (pnpm via corepack)
cd web && pnpm install && pnpm dev

# a full local binary with the UI embedded
(cd web && pnpm generate) && cp -r web/.output/public/. ui/dist/ && CGO_ENABLED=0 go build -o rabbit-tap .
```

`pnpm typecheck` in `web/` type-checks the UI, `go vet ./...` checks the server, and `go test ./...` tests it. The test of tapping every exchange runs against a real broker only when `RABBITMQ_TEST_URL` and `RABBITMQ_TEST_MANAGEMENT_URL` are set, and declares throwaway exchanges in its vhost:

```bash
docker run -d -p 5672:5672 -p 15672:15672 rabbitmq:4-management
RABBITMQ_TEST_URL=amqp://guest:guest@localhost:5672/ RABBITMQ_TEST_MANAGEMENT_URL=http://localhost:15672 go test ./...
```

Every push to a branch builds the image and pushes it to `ghcr.io/forthfoundry/rabbit-tap`, tagged with the commit SHA and the branch name (`.github/workflows/image.yml`).

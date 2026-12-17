// One colour per exchange, the same in the chart (ExchangeActivity) and the table's badges.
//
// UChart would colour series by their position in the chart, but the chart only draws exchanges
// active in the past hour, so positions shift as exchanges go quiet, and the table shows exchanges
// the chart may not. Instead each exchange gets a fixed slot, and the chart is handed each series'
// colour explicitly:
//
// - the configured exchanges take the first slots, in configuration order (GET /api/config, read
//   before anything is drawn), or when every exchange is tapped, those tapped as the page loads;
// - any other (seen through the firehose, or tapped since the page loaded) takes the next free slot when this browser first meets
//   it. Those are remembered in localStorage, so an exchange keeps its colour across reloads rather
//   than depending on whether the chart or the table happened to load first.
//
// Slots map onto UChart's own palette the way UChart does it: --ui-chart-1 to 6, then the same six
// again as lighter tints, round after round.

const PALETTE_SIZE = 6
const STORAGE_KEY = 'rabbit-tap-exchange-colors'

// Not reactive on purpose: a slot never changes once given, and slots are handed out while
// rendering table cells, where writing reactive state would trigger another render.
let configured: string[] = []
let others: string[] = readOthers()
const slots = new Map<string, number>()

function readOthers(): string[] {
  try {
    const v = JSON.parse(localStorage.getItem(STORAGE_KEY) ?? '[]')
    return Array.isArray(v) ? v.filter(x => typeof x === 'string') : []
  } catch {
    return []
  }
}

function assign() {
  slots.clear()
  configured.forEach((ex, i) => slots.set(ex, i))
  for (const ex of others) {
    if (!slots.has(ex)) slots.set(ex, slots.size)
  }
}

assign()

export function seedExchangeColors(exchanges: string[]) {
  configured = exchanges
  // An exchange now configured no longer needs a remembered slot of its own.
  others = others.filter(ex => !exchanges.includes(ex))
  assign()
}

function slotOf(exchange: string) {
  let slot = slots.get(exchange)
  if (slot === undefined) {
    slot = slots.size
    slots.set(exchange, slot)
    others.push(exchange)
    try {
      localStorage.setItem(STORAGE_KEY, JSON.stringify(others))
    } catch { /* storage full or blocked: the colour holds for this page only */ }
  }
  return slot
}

export function exchangeColor(exchange: string) {
  const slot = slotOf(exchange)
  const base = `var(--ui-chart-${(slot % PALETTE_SIZE) + 1})`
  const round = Math.floor(slot / PALETTE_SIZE)
  return round ? `color-mix(in oklab, ${base} ${Math.round(100 * 0.65 ** round)}%, var(--ui-bg))` : base
}

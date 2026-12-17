<script setup lang="ts">
import type { ChartCategory } from '@nuxt/ui'

// Events per exchange per minute over the past hour, from GET /api/stats. The counts are made by
// the server over everything stored, not from the events the page holds, and polled rather
// than streamed: a minute's bar needn't move with every message.

interface Stats {
  from: number
  to: number
  bucketMs: number
  exchanges: string[]
  buckets: { start: number, counts: Record<string, number> }[]
}

const props = defineProps<{ paused: boolean }>()

const POLL_MS = 30_000

// Collapsed or not is kept in a cookie, so the section stays as it was left across reloads.
const collapsed = useCookie<boolean>('rabbit-tap-activity-collapsed', {
  default: () => false,
  maxAge: 60 * 60 * 24 * 365,
  sameSite: 'lax',
})
const open = computed({
  get: () => !collapsed.value,
  set: (v: boolean) => { collapsed.value = !v },
})

const stats = shallowRef<Stats | null>(null)
const error = ref(false)

const { ready: configReady } = useTapConfig()

// At most one request at a time: a poll that comes round while the last is still waiting is
// skipped, so a slow server is never sent a growing pile of requests from one tab.
let inFlight = false

async function load() {
  if (inFlight) return
  inFlight = true
  try {
    // Colours are given in configuration order, so the configuration comes first.
    await configReady
    stats.value = await $fetch<Stats>('/api/stats')
    error.value = false
  } catch {
    error.value = true
  } finally {
    inFlight = false
  }
}

// Polls only while the section is open and the page isn't paused; opening it or resuming fetches
// at once, so it never shows counts older than the moment it came back.
let timer: ReturnType<typeof setInterval> | undefined
function stop() {
  clearInterval(timer)
  timer = undefined
}
watch(() => open.value && !props.paused, (polling) => {
  stop()
  if (polling) {
    load()
    timer = setInterval(load, POLL_MS)
  }
}, { immediate: true })
onBeforeUnmount(stop)

const label = (exchange: string) => exchange || '(default)'

// Exchange names may hold dots and other characters a chart key shouldn't, so each series is
// keyed by its position and named by its label. Its colour is the exchange's own, as on its badges
// in the table, rather than UChart's colour for its position.
const categories = computed<ChartCategory<Record<string, string | number>>[]>(() =>
  (stats.value?.exchanges ?? []).map((ex, i) => ({ key: `s${i}`, label: label(ex), color: exchangeColor(ex) })),
)

const minuteFmt = new Intl.DateTimeFormat(undefined, { hour: '2-digit', minute: '2-digit', hour12: false })

const data = computed(() => (stats.value?.buckets ?? []).map((b) => {
  const row: Record<string, string | number> = { minute: minuteFmt.format(new Date(b.start)) }
  stats.value!.exchanges.forEach((ex, i) => { row[`s${i}`] = b.counts[ex] ?? 0 })
  return row
}))

const total = computed(() => (stats.value?.buckets ?? [])
  .reduce((sum, b) => sum + Object.values(b.counts).reduce((a, n) => a + n, 0), 0))

const count = new Intl.NumberFormat()
// The tooltip's values arrive formatted; this is how a minute with nothing from an exchange reads.
const zero = count.format(0)
</script>

<template>
  <UCollapsible v-model:open="open" class="border-b border-default shrink-0">
    <UButton
      color="neutral"
      variant="ghost"
      size="sm"
      block
      :trailing-icon="open ? 'i-lucide-chevron-up' : 'i-lucide-chevron-down'"
      class="justify-start rounded-none px-4 py-2"
      :ui="{ trailingIcon: 'ms-auto' }"
    >
      <UIcon name="i-lucide-chart-column-stacked" class="size-4 text-muted" />
      <span class="font-medium">Events per exchange</span>
      <span class="text-xs text-dimmed font-normal">
        past hour<template v-if="stats"> · {{ count.format(total) }} total</template>
      </span>
    </UButton>

    <template #content>
      <div class="px-4 pb-3">
        <UAlert
          v-if="error && !stats"
          color="error"
          variant="subtle"
          title="Could not load the counts."
        />
        <div v-else-if="!stats" class="h-[180px] flex items-center justify-center">
          <UIcon name="i-lucide-loader-circle" class="size-5 animate-spin text-muted" />
        </div>
        <div v-else-if="!categories.length" class="h-[180px] flex items-center justify-center text-sm text-muted">
          No events in the past hour.
        </div>
        <!-- UChart draws its tooltip inside itself rather than in a portal, so without a stacking
             order of its own the table's sticky, translucent header painted over it. No legend:
             the tooltip names each exchange, and only those with events that minute. -->
        <UChart
          v-else
          type="bar"
          stacked
          :legend="false"
          :data="data"
          index="minute"
          :categories="categories"
          :height="180"
          :format="value => count.format(value)"
          :ui="{ root: 'z-10' }"
          aria-label="Events received per exchange per minute over the past hour"
        >
          <template #tooltip="{ title, rows }">
            <p class="font-medium text-highlighted">
              {{ title }}
            </p>
            <div
              v-for="row in rows.filter(r => r.value !== zero)"
              :key="row.label"
              class="flex items-center gap-1.5 text-muted"
            >
              <span class="size-2 shrink-0 rounded-full" :style="{ backgroundColor: row.color }" />
              <span class="truncate">{{ row.label }}</span>
              <span class="ms-auto ps-4 font-medium text-highlighted tabular-nums">{{ row.value }}</span>
            </div>
            <p v-if="rows.every(r => r.value === zero)" class="text-muted">
              No events
            </p>
          </template>
        </UChart>
      </div>
    </template>
  </UCollapsible>
</template>

<script setup lang="ts">
import type { TableColumn, TableRow } from '@nuxt/ui'
import RabbitIcon from '~/components/icons/RabbitIcon.vue'

interface TapEvent {
  id: number
  receivedAt: number
  exchange: string
  routingKey: string
  contentType?: string
  size: number
  truncated?: boolean
  preview: string
  body?: string
}

// The page never holds more than MAX_EVENTS events (GET /api/config), however fast they arrive.
const { config, ready: configReady } = useTapConfig()
const maxRows = computed(() => config.value?.maxEvents ?? 100)

const UBadge = resolveComponent('UBadge')
const icon = useTemplateRef<InstanceType<typeof RabbitIcon>>('icon')

const rows = shallowRef<TapEvent[]>([])
const loading = ref(true)
const status = ref<'connecting' | 'live' | 'error'>('connecting')
const paused = ref(false)
const missedWhilePaused = ref(0)
const filter = ref('')

const timeFmt = new Intl.DateTimeFormat(undefined, {
  day: '2-digit', month: 'short',
  hour: '2-digit', minute: '2-digit', second: '2-digit', fractionalSecondDigits: 3,
  hour12: false,
})
const formatTime = (ms: number) => timeFmt.format(new Date(ms))

function formatSize(n: number) {
  if (n < 1024) return `${n} B`
  if (n < 1024 * 1024) return `${(n / 1024).toFixed(1)} KB`
  return `${(n / 1024 / 1024).toFixed(1)} MB`
}

function exchangeBadgeStyle(exchange: string) {
  const c = exchangeColor(exchange)
  return {
    backgroundColor: `color-mix(in oklab, ${c} 18%, transparent)`,
    '--tw-ring-color': `color-mix(in oklab, ${c} 55%, transparent)`,
  }
}

const columns: TableColumn<TapEvent>[] = [
  {
    accessorKey: 'receivedAt',
    header: 'Received',
    cell: ({ row }) => h('span', { class: 'tabular-nums text-muted' }, formatTime(row.original.receivedAt)),
    meta: { class: { th: 'w-48', td: 'w-48' } },
  },
  {
    accessorKey: 'exchange',
    header: 'Exchange',
    cell: ({ row }) => h('div', { class: 'flex items-center gap-1.5 min-w-0' }, [
      // Tinted with the exchange's colour in the chart above; the text keeps the default colour,
      // since some of the palette (amber, cyan) is too light to read on a light background.
      h(UBadge, {
        variant: 'subtle',
        color: 'neutral',
        class: 'truncate max-w-full font-mono',
        style: exchangeBadgeStyle(row.original.exchange),
      }, () => row.original.exchange || '(default)'),
      row.original.routingKey
        ? h('span', { class: 'truncate text-xs text-dimmed font-mono' }, row.original.routingKey)
        : null,
    ]),
    meta: { class: { th: 'w-72', td: 'w-72' } },
  },
  {
    accessorKey: 'preview',
    header: 'Body',
    cell: ({ row }) => h('div', { class: 'truncate font-mono text-xs' }, row.original.preview),
    // max-w-0 lets the fixed-layout table give this column the remaining width and clip it.
    meta: { class: { td: 'max-w-0 w-full' } },
  },
]

// --- Live feed ------------------------------------------------------------------------------
//
// Events arriving in a burst are queued and applied once per animation frame, so a flood of
// messages costs one re-render per frame rather than one per message.

let queue: TapEvent[] = []
let frame = 0

function enqueue(e: TapEvent) {
  if (paused.value) {
    missedWhilePaused.value++
    return
  }
  queue.push(e)
  if (!frame) frame = requestAnimationFrame(flush)
}

function flush() {
  frame = 0
  if (!queue.length) return
  const newest = rows.value[0]?.id ?? 0
  const fresh = queue.filter(e => e.id > newest).reverse() // newest first
  queue = []
  if (fresh.length) rows.value = [...fresh, ...rows.value].slice(0, maxRows.value)
}

async function loadLatest() {
  loading.value = true
  try {
    rows.value = await $fetch<TapEvent[]>('/api/events', { query: { limit: maxRows.value } })
  } finally {
    loading.value = false
  }
}

let source: EventSource | null = null

function connect() {
  const after = rows.value[0]?.id ?? 0
  source = new EventSource(`/api/stream?after=${after}`)
  source.onopen = () => { status.value = 'live' }
  source.onerror = () => {
    // EventSource reconnects by itself and resumes from the last id it saw.
    status.value = source?.readyState === EventSource.CLOSED ? 'error' : 'connecting'
  }
  source.onmessage = (msg) => {
    try {
      enqueue(JSON.parse(msg.data))
    } catch { /* ignore a malformed frame */ }
  }
}

async function togglePause() {
  paused.value = !paused.value
  if (!paused.value) {
    missedWhilePaused.value = 0
    queue = []
    await loadLatest()
  }
}

onMounted(async () => {
  try {
    // Before any row is drawn, so the configured exchanges take the first colours.
    await configReady
    await loadLatest()
  } catch {
    status.value = 'error'
  }
  connect()
})

onBeforeUnmount(() => {
  source?.close()
  if (frame) cancelAnimationFrame(frame)
})

const statusBadge = computed(() => {
  if (paused.value) return { label: missedWhilePaused.value ? `Paused · ${missedWhilePaused.value} new` : 'Paused', color: 'neutral' as const }
  if (status.value === 'live') return { label: 'Live', color: 'success' as const }
  if (status.value === 'error') return { label: 'Disconnected', color: 'error' as const }
  return { label: 'Connecting…', color: 'warning' as const }
})

// --- Detail ---------------------------------------------------------------------------------

const open = ref(false)
const selected = ref<TapEvent | null>(null)
const detail = ref<TapEvent | null>(null)
const detailError = ref('')
const detailLoading = ref(false)
const formatted = computed(() => (detail.value?.body != null ? formatBody(detail.value.body) : null))

async function onSelect(_e: Event, row: TableRow<TapEvent>) {
  selected.value = row.original
  detail.value = null
  detailError.value = ''
  open.value = true
  detailLoading.value = true
  try {
    detail.value = await $fetch<TapEvent>(`/api/events/${row.original.id}`)
  } catch (err: any) {
    detailError.value = err?.statusCode === 404
      ? 'This event is no longer stored (it has aged out).'
      : 'Could not load this event.'
  } finally {
    detailLoading.value = false
  }
}

const toast = useToast()
async function copyBody() {
  if (!formatted.value) return
  await navigator.clipboard.writeText(formatted.value.text)
  toast.add({ title: 'Copied body', icon: 'i-lucide-check', duration: 1500 })
}
</script>

<template>
  <UApp>
    <div class="h-dvh flex flex-col">
      <header class="flex items-center gap-3 px-4 py-2.5 border-b border-default shrink-0">
        <!-- The app's icon, as in its favicon, plays its animation while the title is hovered. -->
        <div class="flex items-center gap-2" @mouseenter="icon?.startAnimation()" @mouseleave="icon?.stopAnimation()">
          <RabbitIcon ref="icon" :size="20" class="text-primary" aria-hidden="true" />
          <h1 class="font-semibold">
            rabbit-tap
          </h1>
        </div>
        <UBadge :color="statusBadge.color" variant="subtle" :label="statusBadge.label" />
        <span class="text-xs text-dimmed hidden sm:inline">latest {{ rows.length }} of max {{ maxRows }}</span>

        <div class="ml-auto flex items-center gap-2">
          <UInput
            v-model="filter"
            icon="i-lucide-search"
            placeholder="Filter shown events…"
            size="sm"
            class="w-64"
          />
          <UButton
            :icon="paused ? 'i-lucide-play' : 'i-lucide-pause'"
            :label="paused ? 'Resume' : 'Pause'"
            color="neutral"
            variant="outline"
            size="sm"
            @click="togglePause"
          />
          <UColorModeButton size="sm" />
        </div>
      </header>

      <ExchangeActivity :paused="paused" />

      <UTable
        v-model:global-filter="filter"
        :data="rows"
        :columns="columns"
        :loading="loading"
        sticky
        class="flex-1 min-h-0"
        :ui="{ base: 'table-fixed', td: 'py-2', tr: 'cursor-pointer' }"
        @select="onSelect"
      >
        <template #empty>
          <div class="py-10 text-center text-muted text-sm">
            No events yet. New messages appear here as they arrive.
          </div>
        </template>
      </UTable>
    </div>

    <UModal
      v-model:open="open"
      :title="selected ? (selected.exchange || '(default)') + (selected.routingKey ? ` · ${selected.routingKey}` : '') : ''"
      :description="selected ? `${formatTime(selected.receivedAt)} · ${formatSize(selected.size)}${selected.contentType ? ' · ' + selected.contentType : ''}` : ''"
      :ui="{ content: 'sm:max-w-4xl' }"
    >
      <template #body>
        <div v-if="detailLoading" class="flex justify-center py-8">
          <UIcon name="i-lucide-loader-circle" class="size-6 animate-spin text-muted" />
        </div>
        <UAlert v-else-if="detailError" color="error" variant="subtle" :title="detailError" />
        <template v-else-if="formatted">
          <UAlert
            v-if="detail?.truncated"
            class="mb-3"
            color="warning"
            variant="subtle"
            title="Body was larger than MAX_BODY_BYTES and is stored truncated."
          />
          <p v-if="!formatted.isJson" class="text-xs text-dimmed mb-2">
            Not valid JSON — shown as received.
          </p>
          <pre
            class="text-xs font-mono leading-relaxed whitespace-pre-wrap break-all bg-elevated rounded-md p-4 max-h-[65vh] overflow-auto"
            v-html="formatted.html"
          />
        </template>
      </template>
      <template #footer>
        <div class="flex w-full justify-between items-center">
          <span class="text-xs text-dimmed">#{{ selected?.id }}</span>
          <UButton
            icon="i-lucide-copy"
            label="Copy body"
            color="neutral"
            variant="outline"
            size="sm"
            :disabled="!formatted"
            @click="copyBody"
          />
        </div>
      </template>
    </UModal>
  </UApp>
</template>

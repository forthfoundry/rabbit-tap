// What the page needs of the server's configuration (GET /api/config), fetched once and shared.
// The UI is static files built once into the image, so settings such as MAX_EVENTS reach it this
// way rather than at build time.

export interface TapConfig {
  maxEvents: number
  exchanges: string[]
}

// What the page falls back to if the server can't be asked: the server's own defaults.
const DEFAULTS: TapConfig = { maxEvents: 100, exchanges: [] }

let loading: Promise<TapConfig> | undefined

export function useTapConfig() {
  const config = useState<TapConfig | null>('tap-config', () => null)
  if (!loading) {
    loading = $fetch<TapConfig>('/api/config')
      .catch(() => DEFAULTS)
      .then((c) => {
        seedExchangeColors(c.exchanges)
        config.value = c
        return c
      })
  }
  return { config, ready: loading }
}

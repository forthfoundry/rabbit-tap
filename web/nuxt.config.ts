// https://nuxt.com/docs/api/configuration/nuxt-config
//
// A client-only app, built to static files with `nuxt generate` and embedded in the Go binary,
// which serves it alongside /api. There is no Nitro server at runtime.
export default defineNuxtConfig({
  compatibilityDate: '2026-12-14',
  modules: ['@nuxt/ui'],
  css: ['~/assets/css/main.css'],
  ssr: false,
  devtools: { enabled: false },

  // Everything ships inside the image: no web fonts fetched at build time, and every icon bundled
  // into the client rather than fetched from the Iconify API at runtime.
  ui: { fonts: false },
  icon: {
    provider: 'none',
    clientBundle: {
      scan: true,
      // Icons Nuxt UI's own components use (modal close, loading spinner, …).
      icons: ['lucide:x', 'lucide:loader-circle', 'lucide:check', 'lucide:copy', 'lucide:sun', 'lucide:moon', 'lucide:info', 'lucide:circle-alert', 'lucide:circle-x'],
    },
  },

  // The tab icon: Lucide's `rabbit`, as in the header, in the style every forthfoundry internal
  // service shares; the SVG turns light in a dark browser. `favicon.ico` is for clients without SVG
  // favicons, and for the browser's own `/favicon.ico` request.
  app: {
    head: {
      title: 'rabbit-tap',
      link: [
        // In this order, and the .ico's `sizes` not `any`, so browsers that read SVG choose it.
        { rel: 'icon', href: '/favicon.ico', sizes: '32x32' },
        { rel: 'icon', type: 'image/svg+xml', href: '/favicon.svg' },
      ],
    },
  },

  // `pnpm dev` talks to a locally running Go service.
  nitro: {
    devProxy: {
      '/api': { target: 'http://localhost:8080/api', changeOrigin: true },
    },
  },
})

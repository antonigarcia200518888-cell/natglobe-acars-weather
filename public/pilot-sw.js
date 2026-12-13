const PILOT_SHELL_CACHE = 'nga-pilot-shell-2026-12-v48';
const PILOT_STYLESHEET_VERSION = '2026-12-14-1';
const PILOT_EFB_STYLESHEETS = [
  `/pilot-efb.css?v=${PILOT_STYLESHEET_VERSION}`,
  `/pilot-app-reference.css?v=${PILOT_STYLESHEET_VERSION}`,
  `/pilot-tools-reference.css?v=${PILOT_STYLESHEET_VERSION}`,
  `/pilot-secondary-reference.css?v=${PILOT_STYLESHEET_VERSION}`,
  `/pilot-ofp-reference.css?v=${PILOT_STYLESHEET_VERSION}`,
  `/pilot-logbook.css?v=${PILOT_STYLESHEET_VERSION}`,
  `/pilot-rebuild.css?v=${PILOT_STYLESHEET_VERSION}`,
  `/pilot-ofp-workflow.css?v=${PILOT_STYLESHEET_VERSION}`,
  `/pilot-app-shell.css?v=${PILOT_STYLESHEET_VERSION}`,
  `/pilot-premium.css?v=${PILOT_STYLESHEET_VERSION}`,
  `/pilot-observatory.css?v=${PILOT_STYLESHEET_VERSION}`,
  `/pilot-workspaces.css?v=${PILOT_STYLESHEET_VERSION}`,
  `/pilot-touch.css?v=${PILOT_STYLESHEET_VERSION}`,
  `/pilot-ofp-touch.css?v=${PILOT_STYLESHEET_VERSION}`,
  `/design-tokens.css?v=${PILOT_STYLESHEET_VERSION}`,
  `/pilot-command-deck.css?v=${PILOT_STYLESHEET_VERSION}`
];
const PILOT_SHELL_ASSETS = [
  '/pilot-fieldbook.html','/ledger-archive.js','/ledger-offline.js',
  `/pilot-ledger.css?v=${PILOT_STYLESHEET_VERSION}`,
  `/pilot-ledger.js?v=${PILOT_STYLESHEET_VERSION}`,
  '/logbook-core.js', '/logbook-insights.js', '/logbook-spread.js', '/logbook-transfer.js', '/vendor/ledger-zip.js',
  '/pilot-offline.html',
  `/pilot-ofp-layout.js?v=${PILOT_STYLESHEET_VERSION}`,
  `/pilot-weather-workspace.css?v=${PILOT_STYLESHEET_VERSION}`,
  `/pilot-weather-workspace.js?v=${PILOT_STYLESHEET_VERSION}`,
  `/pilot-weather-radar.js?v=${PILOT_STYLESHEET_VERSION}`,
  `/pilot-expedition.css?v=${PILOT_STYLESHEET_VERSION}`,
  `/pilot-flight-context.js?v=${PILOT_STYLESHEET_VERSION}`,
  `/pilot-startup.js?v=${PILOT_STYLESHEET_VERSION}`,
  `/pilot-airfields.js?v=${PILOT_STYLESHEET_VERSION}`,
  `/pilot-airport-workspace.js?v=${PILOT_STYLESHEET_VERSION}`,
  `/pilot-airport-workspace.css?v=${PILOT_STYLESHEET_VERSION}`,
  `/pilot-fuel-calculator.js?v=${PILOT_STYLESHEET_VERSION}`,
  `/pilot-imports.js?v=${PILOT_STYLESHEET_VERSION}`,
  `/pilot-replay.js?v=${PILOT_STYLESHEET_VERSION}`,
  '/pilot-manifest.webmanifest',
  ...PILOT_EFB_STYLESHEETS,
  `/pilot-app-shell.js?v=${PILOT_STYLESHEET_VERSION}`,
  `/pilot-flight-deck.js?v=${PILOT_STYLESHEET_VERSION}`,
  `/pilot-ofp-checks.js?v=${PILOT_STYLESHEET_VERSION}`,
  `/pilot-map-view.js?v=${PILOT_STYLESHEET_VERSION}`,
  `/pilot-display.js?v=${PILOT_STYLESHEET_VERSION}`,
  `/pilot-glass.js?v=${PILOT_STYLESHEET_VERSION}`,
  `/vendor/liquid-glass/glass.js?v=${PILOT_STYLESHEET_VERSION}`,
  `/pilot-file-tools.js?v=${PILOT_STYLESHEET_VERSION}`,
  `/pilot-weather-summary.js?v=${PILOT_STYLESHEET_VERSION}`,
  `/pilot-session-lock.css?v=${PILOT_STYLESHEET_VERSION}`,
  `/pilot-session-lock.js?v=${PILOT_STYLESHEET_VERSION}`,
  `/pilot-flight-documents.css?v=${PILOT_STYLESHEET_VERSION}`,
  `/pilot-flight-documents.js?v=${PILOT_STYLESHEET_VERSION}`,
  '/fonts/nga-courier.ttf',
  '/pilot-glass-relief.svg',
  `/pilot-cockpit.js?v=${PILOT_STYLESHEET_VERSION}`,
  `/pilot-touch-controls.js?v=${PILOT_STYLESHEET_VERSION}`,
  `/pilot-ofp-touch.js?v=${PILOT_STYLESHEET_VERSION}`,
  `/pilot-instruments.js?v=${PILOT_STYLESHEET_VERSION}`,
  `/pilot-weather-viewer.js?v=${PILOT_STYLESHEET_VERSION}`,
  '/vendor/maplibre-gl/maplibre-gl.css?v=5.24.0',
  '/vendor/maplibre-gl/maplibre-gl-csp.js?v=5.24.0',
  '/vendor/maplibre-gl/maplibre-gl-csp-worker.js?v=5.24.0',
  '/vendor/leaflet/leaflet.css',
  '/vendor/leaflet/leaflet.js',
  '/vendor/leaflet/images/layers.png',
  '/vendor/leaflet/images/layers-2x.png',
  '/vendor/leaflet/images/marker-icon.png',
  '/vendor/leaflet/images/marker-icon-2x.png',
  '/vendor/leaflet/images/marker-shadow.png',
  '/pilot-natglobe-180.png',
  '/pilot-natglobe-192.png',
  '/pilot-natglobe-512.png',
  '/pilot-natglobe-logo.png',
  '/piper-render-transparent.png',
  '/fonts/computer-says-no.woff2'
];

self.addEventListener('install', event => {
  event.waitUntil(caches.open(PILOT_SHELL_CACHE).then(cache => cache.addAll(PILOT_SHELL_ASSETS)));
  self.skipWaiting();
});

self.addEventListener('activate', event => {
  event.waitUntil(
    caches.keys()
      .then(keys => Promise.all(keys.filter(key => key.startsWith('nga-pilot-shell-') && key !== PILOT_SHELL_CACHE).map(key => caches.delete(key))))
      .then(() => self.clients.claim())
  );
});

self.addEventListener('fetch', event => {
  const request = event.request;
  if (request.method !== 'GET') return;
  const url = new URL(request.url);
  if (url.origin !== self.location.origin || url.pathname.startsWith('/api/')) return;

  if (request.mode === 'navigate' && url.pathname === '/booking-ops') {
    event.respondWith(
      fetch(request)
        .then(async response => {
          if (response.ok && response.headers.get('X-NGA-Pilot-Shell') === '1') {
            const cache = await caches.open(PILOT_SHELL_CACHE);
            await cache.put('/booking-ops', response.clone());
          }
          return response;
        })
        .catch(async () => (await caches.match('/booking-ops')) || (await caches.match('/pilot-offline.html')) || Response.error())
    );
    return;
  }

  const shellAsset = PILOT_SHELL_ASSETS.find(asset => new URL(asset, self.location.origin).pathname === url.pathname);
  if (shellAsset) {
    const isEfbStylesheet = PILOT_EFB_STYLESHEETS.some(asset => new URL(asset, self.location.origin).pathname === url.pathname) || url.pathname === '/pilot-ledger.css';
    if (isEfbStylesheet || ['/pilot-session-lock.js', '/pilot-startup.js', '/pilot-ledger.js', '/logbook-insights.js', '/vendor/liquid-glass/glass.js', '/pilot-glass.js', '/pilot-app-shell.js', '/pilot-flight-deck.js', '/pilot-ofp-checks.js', '/pilot-map-view.js', '/pilot-display.js', '/pilot-cockpit.js', '/pilot-touch-controls.js', '/pilot-ofp-touch.js', '/pilot-instruments.js', '/pilot-weather-viewer.js'].includes(url.pathname)) {
      event.respondWith(
        fetch(request)
          .then(response => {
            if (response.ok) caches.open(PILOT_SHELL_CACHE).then(cache => cache.put(request, response.clone()));
            return response;
          })
          .catch(async () => (await caches.match(request)) || (await caches.match(shellAsset)) || Response.error())
      );
      return;
    }
    event.respondWith(
      caches.match(request).then(async cached => cached || (await caches.match(shellAsset)) || fetch(request).then(response => {
        if (response.ok) caches.open(PILOT_SHELL_CACHE).then(cache => cache.put(request, response.clone()));
        return response;
      }))
    );
  }
});

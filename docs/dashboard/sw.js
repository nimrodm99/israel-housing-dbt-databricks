// Service worker for the Israel Housing dashboard PWA.
//
// Strategy:
// - Network-first for navigations/HTML and the data bundle
//   (data/housing_marts.js): a new deploy or the monthly data refresh
//   shows up on the next open, with the last cached copy only as an
//   offline fallback. (v1 was cache-first for index.html with a cache
//   name that never changed, so installed apps kept serving the first
//   HTML they ever downloaded.)
// - Cache-first only for icons and other static assets.
// Bump CACHE_NAME whenever this file changes so old caches are dropped.
const CACHE_NAME = 'israel-housing-pwa-v3';
const SHELL_ASSETS = [
  './manifest.webmanifest',
  './icons/icon.svg',
  './icons/icon-192.png',
  './icons/icon-512.png',
  './icons/apple-touch-icon.png'
];

self.addEventListener('install', (event) => {
  event.waitUntil(
    caches.open(CACHE_NAME).then((cache) => cache.addAll(SHELL_ASSETS))
  );
  self.skipWaiting();
});

self.addEventListener('activate', (event) => {
  event.waitUntil(
    caches.keys().then((keys) =>
      Promise.all(keys.filter((k) => k !== CACHE_NAME).map((k) => caches.delete(k)))
    ).then(() => self.clients.claim())
  );
});

function networkFirst(req) {
  return fetch(req)
    .then((res) => {
      if (res.ok) {
        const copy = res.clone();
        caches.open(CACHE_NAME).then((cache) => cache.put(req, copy));
      }
      return res;
    })
    .catch(() => caches.match(req, { ignoreSearch: true }));
}

self.addEventListener('fetch', (event) => {
  const req = event.request;
  if (req.method !== 'GET') return;

  const url = new URL(req.url);
  if (url.origin !== self.location.origin) return;

  const isNavigation = req.mode === 'navigate';
  const isHtml = url.pathname.endsWith('.html') || url.pathname.endsWith('/');
  const isData = url.pathname.includes('/data/') &&
    (url.pathname.endsWith('.js') || url.pathname.endsWith('.json') || url.pathname.endsWith('.webmanifest'));

  if (isNavigation || isHtml || isData) {
    event.respondWith(networkFirst(req));
    return;
  }

  // Cache-first for icons / static assets, filling the cache on first use.
  event.respondWith(
    caches.match(req).then((cached) => {
      if (cached) return cached;
      return fetch(req).then((res) => {
        if (res.ok) {
          const copy = res.clone();
          caches.open(CACHE_NAME).then((cache) => cache.put(req, copy));
        }
        return res;
      });
    })
  );
});

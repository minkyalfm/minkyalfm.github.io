// Угарман баракчасы: баракча интернетсиз да ачылсын (түз эфир менен ырлар интернет менен гана иштейт).
// Башка сайттардын (Supabase, эфир) суроолоруна тийбейт — эфир ушундан улам бузулбайт.
const CACHE = 'mk-listen-v1';
const FILES = ['./', './index.html', './manifest.webmanifest', '../icon.png', '../vendor/hls.min.js'];
self.addEventListener('install', (e) => { e.waitUntil(caches.open(CACHE).then((c) => c.addAll(FILES)).then(() => self.skipWaiting()).catch(() => self.skipWaiting())); });
self.addEventListener('activate', (e) => { e.waitUntil(caches.keys().then((ks) => Promise.all(ks.filter((k) => k !== CACHE).map((k) => caches.delete(k)))).then(() => self.clients.claim())); });
self.addEventListener('fetch', (e) => {
  const u = new URL(e.request.url);
  if (e.request.method !== 'GET' || u.origin !== location.origin) return;
  if (e.request.headers.has('range')) return; // аудио/видео бөлүктөрүнө тийбейбиз
  e.respondWith(fetch(e.request).then((r) => { if (r.ok) { const cp = r.clone(); caches.open(CACHE).then((c) => c.put(e.request, cp)); } return r; }).catch(() => caches.match(e.request, { ignoreSearch: true })));
});

"use strict";
const CACHE = "sentinel-shell-v1";
const SHELL = ["/", "/static/styles.css", "/static/app.js", "/manifest.webmanifest", "/static/icon.svg"];
self.addEventListener("install", (event) => event.waitUntil(caches.open(CACHE).then((cache) => cache.addAll(SHELL))));
self.addEventListener("activate", (event) => event.waitUntil(caches.keys().then((keys) => Promise.all(keys.filter((key) => key.startsWith("sentinel-shell-") && key !== CACHE).map((key) => caches.delete(key))))));
// Solo conservamos la interfaz estática; las API y evidencias nunca se almacenan.
self.addEventListener("fetch", (event) => {
  const url = new URL(event.request.url);
  if (event.request.method !== "GET" || url.origin !== self.location.origin || url.search || !SHELL.includes(url.pathname)) return;
  event.respondWith(fetch(event.request).catch(() => caches.match(url.pathname)));
});

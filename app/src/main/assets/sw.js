const CACHE_NAME = "financial-dashboard-v28";

const STATIC_FILES = [

    "./",

    "./index.html",

    "./manifest.json",

    "./icon.png",

    "./icon-192.png",

    "./icon-512.png",

    "./file/Buy.mp3",
    "./file/Sell.mp3",
    "./file/Usd.mp3",
    "./file/signal.mp3",
    "./file/matrisabi.mp3",
    "./file/matrissefid.mp3",
    "./file/Crossover.mp3",
    "./file/global.mp3",
    "./file/babyding.mp3",

];



self.addEventListener(

    "install",

    event => {

        event.waitUntil(

            caches.open(

                CACHE_NAME

            )

            .then(

                async cache => {

                    for (

                        const file

                        of STATIC_FILES

                    ) {

                        try {

                            await cache.add(

                                file

                            );

                        }

                        catch (error) {

                            console.warn(

                                "Cache skipped:",

                                file

                            );

                        }

                    }

                }

            )

            .then(

                () =>

                    self.skipWaiting()

            )

        );

    }

);



self.addEventListener(

    "activate",

    event => {

        event.waitUntil(

            caches.keys()

                .then(

                    keys =>

                        Promise.all(

                            keys

                                .filter(

                                    key =>

                                        key !== CACHE_NAME

                                )

                                .map(

                                    key =>

                                        caches.delete(

                                            key

                                        )

                                )

                        )

                )

                .then(

                    () =>

                        self.clients.claim()

                )

        );

    }

);



self.addEventListener(

    "fetch",

    event => {


        const request = event.request;


        if (

            request.method !== "GET"

        ) {

            return;

        }



        const url = new URL(

            request.url

        );



        /*

            DATA.JSON

            Always network first
            Offline => cache

        */

        if (

            url.origin === self.location.origin

            &&

            url.pathname.endsWith(

                "/data.json"

            )

        ) {

            event.respondWith(

                networkFirst(

                    request

                )

            );

            return;

        }



        /*

            Fear & Greed API

            Network first
            Offline => last cached response

        */
        if (

            url.origin === "https://api.alternative.me"

            &&

            url.pathname === "/fng/"

        ) {

            event.respondWith(

                networkFirst(

                    request

                )

            );

            return;

        }



        // Lightweight Charts is pinned to an immutable package version. Use
        // cache-first so a cold browser/PWA restart does not wait for a CDN
        // round trip before any RAHDATA iframe can draw its cached candles.
        if (
            url.origin === "https://unpkg.com"
            && url.pathname === "/lightweight-charts@5.0.8/dist/lightweight-charts.standalone.production.js"
        ) {
            event.respondWith(cacheFirstChartLibrary(request));
            return;
        }

        /*

            External APIs

            Network first
            Offline => cached response

        */

        if (

            url.origin !== self.location.origin

        ) {

            event.respondWith(

                networkFirst(

                    request

                )

            );

            return;

        }



        /*

            Local files

            Cache first
            Network fallback

        */

        event.respondWith(

            cacheFirst(

                request

            )

        );


    }

);



/* =====================================================
   PINNED CHART LIBRARY: CACHE FIRST + CDN FALLBACK
===================================================== */
async function cacheFirstChartLibrary(request) {
    const cached = await caches.match(request);
    if (cached) return cached;

    const cache = await caches.open(CACHE_NAME);
    try {
        const response = await fetch(request);
        if (response && (response.ok || response.type === "opaque")) {
            await cache.put(request, response.clone());
            return response;
        }
    } catch (error) {
        console.warn("Primary chart CDN unavailable; trying jsDelivr", error);
    }

    // Use a CORS request for the matching jsDelivr copy. The iframe script and
    // the root preload both use CORS mode, allowing the browser to reuse the
    // same cached response after a cold restart.
    const fallbackUrl = "https://cdn.jsdelivr.net/npm/lightweight-charts@5.0.8/dist/lightweight-charts.standalone.production.js";
    const fallbackRequest = new Request(fallbackUrl, {
        method: "GET",
        mode: "cors",
        credentials: "omit",
        cache: "no-cache"
    });
    const fallbackResponse = await fetch(fallbackRequest);
    if (!fallbackResponse || !fallbackResponse.ok) {
        throw new Error("Pinned Lightweight Charts asset could not be loaded");
    }
    await cache.put(request, fallbackResponse.clone());
    return fallbackResponse;
}

/* =====================================================
   NETWORK FIRST
===================================================== */

async function networkFirst(

    request

) {

    try {


        const response = await fetch(

            request

        );



        if (

            response

            &&

            response.ok

        ) {


            const cache = await caches.open(

                CACHE_NAME

            );


            await cache.put(

                request,

                response.clone()

            );


        }



        return response;


    }


    catch (error) {


        const cachedResponse = await caches.match(

            request

        );


        if (

            cachedResponse

        ) {

            return cachedResponse;

        }


        throw error;


    }

}



/* =====================================================
   CACHE FIRST
===================================================== */

async function cacheFirst(

    request

) {

    const cachedResponse = await caches.match(

        request

    );


    if (

        cachedResponse

    ) {

        return cachedResponse;

    }



    const response = await fetch(

        request

    );



    if (

        response

        &&

        response.ok

    ) {


        const cache = await caches.open(

            CACHE_NAME

        );


        await cache.put(

            request,

            response.clone()

        );


    }



    return response;

}


/* =====================================================
   GLOBAL NOTIFICATION BURST GUARD
   Shared with the page through IndexedDB so the first
   notification wins even when page and service worker
   producers race each other. If storage fails, alerts
   continue normally rather than being disabled.
===================================================== */
const NOTIFICATION_BURST_DB = "financial-dashboard-notification-guard-v1";
const NOTIFICATION_BURST_STORE = "guard";
const NOTIFICATION_BURST_KEY = "last";
const NOTIFICATION_BURST_MS = 1500;

function acquireNotificationBurstSlot() {
    return new Promise(resolve => {
        try {
            const request = indexedDB.open(NOTIFICATION_BURST_DB, 1);
            request.onupgradeneeded = () => {
                try { request.result.createObjectStore(NOTIFICATION_BURST_STORE); } catch (e) {}
            };
            request.onerror = () => resolve(true);
            request.onsuccess = () => {
                try {
                    const db = request.result;
                    const tx = db.transaction(NOTIFICATION_BURST_STORE, "readwrite");
                    const store = tx.objectStore(NOTIFICATION_BURST_STORE);
                    const getReq = store.get(NOTIFICATION_BURST_KEY);
                    getReq.onsuccess = () => {
                        const now = Date.now();
                        const last = Number(getReq.result || 0);
                        if (last > 0 && now - last < NOTIFICATION_BURST_MS) {
                            resolve(false);
                            return;
                        }
                        store.put(now, NOTIFICATION_BURST_KEY);
                        resolve(true);
                    };
                    getReq.onerror = () => resolve(true);
                } catch (e) {
                    resolve(true);
                }
            };
        } catch (e) {
            resolve(true);
        }
    });
}

/* =====================================================
   PUSH NOTIFICATION
   Background / PWA / Mobile
===================================================== */

self.addEventListener(

    "push",

    event => {

        let payload = {};

        try {

            if (

                event.data

            ) {

                payload =
                    event.data.json();

            }

        }

        catch (error) {

            try {

                payload = {

                    body:
                        event.data
                            ? event.data.text()
                            : ""

                };

            }

            catch (textError) {

                payload = {};

            }

        }



        const title =
            payload.title ||

            "Financial Dashboard";



        const body =
            payload.body ||

            payload.message ||

            "New notification";



        const icon =
            payload.icon ||

            "./icon-192.png";



        const badge =
            payload.badge ||

            "./icon-192.png";



        const tag =
            payload.tag ||

            (payload.notificationType === "CHAT" ? "crypto-signal-chat-unread" : `financial-dashboard-${Date.now()}`);



        const notificationOptions = {

            body: body,

            icon: icon,

            badge: badge,



            tag: tag,



            renotify: true,



            requireInteraction: true,



            silent: false,



            vibrate: [

                120,

                70,

                120

            ],



            data: {

                url:
                    payload.url ||

                    "./",



                notificationType:
                    payload.notificationType ||

                    "USD",

                chatUnreadCount: payload.unreadCount || 0

            }

        };



        event.waitUntil(
            acquireNotificationBurstSlot().then(allowed => {
                if (!allowed) return;
                return self.registration.showNotification(
                    title,
                    notificationOptions
                );
            })
        );

    }

);



/* =====================================================
   NOTIFICATION CLICK
===================================================== */

self.addEventListener(
    "notificationclick",
    event => {

        const notification =
            event.notification;



        const notificationData =
            notification.data || {};



        const targetUrl =
            notificationData.url ||

            "./";



        notification.close();



        event.waitUntil(

            clients.matchAll({

                type: "window",

                includeUncontrolled: true

            })

            .then(

                clientList => {

                    for (

                        const client

                        of clientList

                    ) {

                        try {

                            const clientUrl =
                                new URL(
                                    client.url
                                );

                            const target =
                                new URL(
                                    targetUrl,
                                    self.location.origin
                                );



                            if (

                                clientUrl.origin ===

                                target.origin

                            ) {

                                if (

                                    "focus" in client

                                ) {

                                    return client.focus();

                                }

                            }

                        }

                        catch (error) {}

                    }



                    if (

                        clients.openWindow

                    ) {

                        return clients.openWindow(

                            targetUrl

                        );

                    }

                }

            )

        );

    }

);



/* =====================================================
   NOTIFICATION CLOSE
===================================================== */

self.addEventListener(

    "notificationclose",

    event => {

        /*

            Intentionally kept empty.

            This event is available for future
            notification analytics if needed.

        */

    }

);


/* =====================================================
   TSETMC SUPERVISOR MESSAGE BACKGROUND CHECK
   Periodic Background Sync is browser/OS controlled. It
   is used only when there is no open page; the page owns
   foreground polling and Android uses its native service.
===================================================== */
const TSE_SUPERVISOR_DB = "financial-dashboard-tse-supervisor-v1";
const TSE_SUPERVISOR_STORE = "state";

function openSupervisorDb() {
    return new Promise((resolve, reject) => {
        const request = indexedDB.open(TSE_SUPERVISOR_DB, 1);
        request.onupgradeneeded = () => {
            try {
                if (!request.result.objectStoreNames.contains(TSE_SUPERVISOR_STORE)) {
                    request.result.createObjectStore(TSE_SUPERVISOR_STORE);
                }
            } catch (error) {}
        };
        request.onsuccess = () => resolve(request.result);
        request.onerror = () => reject(request.error || new Error("Supervisor DB unavailable"));
    });
}

async function supervisorDbGet(key) {
    let db;
    try {
        db = await openSupervisorDb();
        return await new Promise((resolve, reject) => {
            const tx = db.transaction(TSE_SUPERVISOR_STORE, "readonly");
            const request = tx.objectStore(TSE_SUPERVISOR_STORE).get(key);
            request.onsuccess = () => resolve(request.result);
            request.onerror = () => reject(request.error);
        });
    } finally {
        try { db?.close(); } catch (error) {}
    }
}

async function supervisorDbPut(key, value) {
    let db;
    try {
        db = await openSupervisorDb();
        await new Promise((resolve, reject) => {
            const tx = db.transaction(TSE_SUPERVISOR_STORE, "readwrite");
            tx.objectStore(TSE_SUPERVISOR_STORE).put(value, key);
            tx.oncomplete = resolve;
            tx.onerror = () => reject(tx.error);
            tx.onabort = () => reject(tx.error || new Error("Supervisor DB write aborted"));
        });
    } finally {
        try { db?.close(); } catch (error) {}
    }
}

function tseDigits(value) {
    const digits = String(value ?? "").replace(/[^0-9]/g, "");
    return digits ? Number(digits) : 0;
}

function tsePublishedOrder(date, time) {
    return tseDigits(date) * 1000000 + tseDigits(time);
}

async function checkTseSupervisorMessagesInBackground() {
    // Do not race an active page. It performs the same check with the same
    // cache and can display its results immediately in the GLOBAL panel.
    try {
        const windows = await self.clients.matchAll({ type: "window", includeUncontrolled: true });
        if (windows && windows.length) return;

        const watchlist = await supervisorDbGet("watchlist");
        if (!Array.isArray(watchlist) || !watchlist.length) return;

        const cache = (await supervisorDbGet("messages")) || {};
        const endpoints = [
            "https://cdn.tsetmc.com/api/Msg/GetMsgByInsCode/",
            "https://cdn10.tsetmc.com/api/Msg/GetMsgByInsCode/"
        ];

        for (const instrument of watchlist) {
            const code = String(instrument?.insCode || "").trim();
            const symbol = String(instrument?.symbol || "").trim();
            if (!/^\d+$/.test(code) || !symbol) continue;

            let messages = null;
            for (const base of endpoints) {
                try {
                    const response = await fetch(base + encodeURIComponent(code) + "?t=" + Date.now(), {
                        method: "GET",
                        headers: { Accept: "application/json" },
                        cache: "no-store",
                        credentials: "omit"
                    });
                    if (!response.ok) throw new Error("TSETMC HTTP " + response.status);
                    const payload = await response.json();
                    if (!Array.isArray(payload?.msg)) throw new Error("TSETMC message list unavailable");
                    messages = payload.msg;
                    break;
                } catch (error) {}
            }
            if (!Array.isArray(messages) || !messages.length) continue;

            let latest = messages[0];
            for (const message of messages) {
                if (tsePublishedOrder(message?.dEven, message?.hEven) >
                    tsePublishedOrder(latest?.dEven, latest?.hEven)) {
                    latest = message;
                }
            }

            const title = String(latest?.tseTitle || "").trim();
            if (!title) continue;
            const messageId = String(latest?.tseMsgIdn || "").trim();
            const rawDate = String(latest?.dEven || "").trim();
            const rawTime = String(latest?.hEven || "").trim();
            const canonicalDate = rawDate.replace(/[^0-9]/g, "");
            const canonicalTime = rawTime.replace(/[^0-9]/g, "").padStart(6, "0");
            const fingerprint = [messageId, canonicalDate, canonicalTime, title.replace(/\s+/g, " ").trim()].join("|");
            const publishedAt = tsePublishedOrder(rawDate, rawTime);
            const previous = cache[code] && typeof cache[code] === "object" ? cache[code] : null;
            const previousFingerprint = String(previous?.fingerprint || "");
            const previousOrder = Number(previous?.publishedAt || 0);
            const stale = previousFingerprint && publishedAt > 0 && previousOrder > 0 && publishedAt < previousOrder;
            if (stale) continue;

            const previousParts = previousFingerprint.split("|");
            const previousTitle = previousParts.length >= 4
                ? previousParts[3].replace(/\s+/g, " ").trim() : "";
            const samePublishedMessage = previousParts.length >= 4 &&
                previousTitle === title.replace(/\s+/g, " ").trim() &&
                tsePublishedOrder(previousParts[1], previousParts[2]) === publishedAt;
            const legacySameMessage = !!messageId && previousFingerprint === messageId;
            const changed = !!previousFingerprint && previousFingerprint !== fingerprint &&
                !legacySameMessage && !samePublishedMessage;
            const item = {
                symbol,
                insCode: code,
                title,
                messageId,
                fingerprint,
                rawDate,
                rawTime,
                publishedAt
            };
            cache[code] = item;

            // Persist each symbol's new fingerprint before posting. If the worker
            // is terminated immediately after the notification, the next run
            // still knows that this exact notice has already been processed.
            await supervisorDbPut("messages", cache);
            if (changed && self.Notification && Notification.permission === "granted") {
                await self.registration.showNotification(symbol + " • پیام ناظر", {
                    body: title + (rawDate ? " • " + rawDate : "") + (rawTime ? " " + rawTime : ""),
                    icon: "./icon-192.png",
                    badge: "./icon-192.png",
                    tag: "tse-supervisor-" + code,
                    renotify: false,
                    requireInteraction: true,
                    timestamp: publishedAt || Date.now(),
                    data: { url: "./" }
                });
            }
        }

        await supervisorDbPut("messages", cache);
    } catch (error) {
        // A temporary network/storage failure must not discard the last cache.
    }
}

self.addEventListener("periodicsync", event => {
    if (event.tag === "financial-dashboard-background-check") {
        event.waitUntil(checkTseSupervisorMessagesInBackground());
    }
});

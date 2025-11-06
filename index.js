const playwright = require('playwright');
const fs = require('fs').promises;
const path = require('path');
const http = require('http');
const WebSocket = require('ws');

// Définit le répertoire des logs au niveau du script
const LOG_DIRECTORY = path.join(__dirname, 'logs');

/**
 * Options "humaines" pour le contexte Playwright
 */
function buildHumanContextOptions() {
    return {
        userAgent:
            'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/119.0.0.0 Safari/537.36',
        locale: 'fr-FR',
        timezoneId: 'Europe/Paris',
        viewport: { width: 1280, height: 800 },
        colorScheme: 'light',
        extraHTTPHeaders: {
            'accept-language': 'fr-FR,fr;q=0.9,en-US;q=0.8,en;q=0.7',
            referer: 'https://www.google.com/'
        }
    };
}

// --- Real-time broadcast server (viewer) ---
function startRealtimeServer({ port = 3000 } = {}) {
    const server = http.createServer(async (req, res) => {
        if (req.url === '/' || req.url === '/viewer.html') {
            try {
                const html = await fs.readFile(path.join(__dirname, 'viewer.html'), 'utf8');
                res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8' });
                res.end(html);
            } catch (e) {
                res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8' });
                res.end('<!doctype html><meta charset="utf-8"><title>polySurveillor</title><p>viewer.html missing</p>');
            }
            return;
        }
        res.writeHead(404);
        res.end('Not found');
    });

    const wss = new WebSocket.Server({ server });
    wss.on('connection', (ws) => {
        ws.send(JSON.stringify({ type: 'hello', message: 'connected' }));
    });

    server.listen(port, () => {
        console.log(`Viewer: http://localhost:${port}`);
    });

    const broadcast = (obj) => {
        const data = JSON.stringify(obj);
        wss.clients.forEach((c) => {
            if (c.readyState === WebSocket.OPEN) c.send(data);
        });
    };

    return { server, wss, broadcast };
}

/**
 * Lance un navigateur Playwright avec contexte "humain"
 * @param {string} browserType - 'chromium' | 'firefox' | 'webkit'
 * @returns {Promise<{browser: Browser, context: BrowserContext, page: Page}>}
 */
async function launchBrowser(browserType = 'chromium') {
    if (!['chromium', 'firefox', 'webkit'].includes(browserType)) {
        throw new Error("browserType invalide. Utilisez 'chromium', 'firefox' ou 'webkit'.");
    }

    const browser = await playwright[browserType].launch({ headless: true });
    const context = await browser.newContext(buildHumanContextOptions());
    const page = await context.newPage();
    return { browser, context, page };
}

/**
 * Écrit le buffer d'une connexion WebSocket dans son fichier log CSV.
 * @param {{ url: string, buffer: string[], logFile: string }} connectionInfo
 * @param {Set<Promise>} pendingFlushes
 * @param {boolean} isFinal
 */
async function flushBuffer(connectionInfo, pendingFlushes, isFinal = false) {
    if (connectionInfo.buffer.length === 0) return;

    const bufferToFlush = connectionInfo.buffer;
    connectionInfo.buffer = []; // Vide le buffer immédiatement

    const flushPromise = (async () => {
        try {
            const dataToWrite = bufferToFlush.join('\n') + '\n';
            await fs.appendFile(connectionInfo.logFile, dataToWrite);
            
            const finalStr = isFinal ? " final" : "";
            console.log(`[CSV-LOG] Flushed ${bufferToFlush.length}${finalStr} messages to ${connectionInfo.logFile}`);
        } catch (err) {
            console.error(`[CSV-LOG] Erreur écriture ${connectionInfo.logFile}:`, err);
            connectionInfo.buffer.unshift(...bufferToFlush);
        }
    })();

    pendingFlushes.add(flushPromise);
    flushPromise.finally(() => pendingFlushes.delete(flushPromise));
}

/**
 * Met en place la surveillance des WebSockets via page.on('websocket') (Playwright)
 * @param {import('playwright').Page} page
 * @param {string} runTimestamp - Timestamp de l'exécution pour nommer les fichiers
 * @param {Set<Promise>} pendingFlushes - Set pour suivre les écritures de log en cours
 * @returns {Map} webSocketMap - Map des connexions actives pour le cleanup
 */
async function setupWebSocketMonitoring(page, runTimestamp, pendingFlushes) {
        const BUFFER_FLUSH_THRESHOLD = 200;

        // Map: WebSocket -> { url, buffer, logFile }
        const webSocketMap = new Map();
        const logFileHeaders = new Set();

        let messageIdCounter = 0;

    // Realtime outbound queue (micro-batch ~100ms)
    const outboundQueue = [];
    let broadcaster = null;
    if (!global.__poly_broadcast__) {
        global.__poly_broadcast__ = startRealtimeServer({ port: 3000 });
    }
    broadcaster = global.__poly_broadcast__;

        function ensureHeader(logFile) {
            if (logFileHeaders.has(logFile)) return;
            logFileHeaders.add(logFile);
            const headerPromise = fs
                .writeFile(logFile, '"timestamp","type","pageUrl","wsUrl","payload"\n')
                .then(() => console.log(`[CSV-LOG] Header written to ${logFile}`))
                .catch(err => {
                    console.error(`[CSV-LOG] Erreur écriture header ${logFile}:`, err);
                    logFileHeaders.delete(logFile);
                });
            pendingFlushes.add(headerPromise);
            headerPromise.finally(() => pendingFlushes.delete(headerPromise));
        }

            function addToBuffer(pageUrl, wsUrl, type, payload, parsed = null) {
            const host = new URL(wsUrl).hostname.replace(/\./g, '_');
            const logFile = path.join(LOG_DIRECTORY, `${runTimestamp}_${host}.csv`);
            ensureHeader(logFile);

            // Find or create connection info by wsUrl key
            let connectionInfo = null;
            for (const [, info] of webSocketMap.entries()) {
                if (info.url === wsUrl) {
                    connectionInfo = info;
                    break;
                }
            }
            if (!connectionInfo) {
                connectionInfo = { url: wsUrl, buffer: [], logFile };
                // Note: we'll register into the map when ws object arrives; for now it's fine
            }

            const timestamp = new Date().toISOString();
            const escaped = String(payload).replace(/"/g, '""');
            const csvLine = `"${timestamp}","${type}","${pageUrl}","${wsUrl}","${escaped}"`;
            connectionInfo.buffer.push(csvLine);

            if (connectionInfo.buffer.length >= BUFFER_FLUSH_THRESHOLD) {
                flushBuffer(connectionInfo, pendingFlushes, false);
            }

                    // enqueue for realtime broadcast (batch)
                    outboundQueue.push({
                        type,
                        ts: timestamp,
                        pageUrl,
                        wsUrl,
                        data: parsed || null,
                    });
            return connectionInfo;
        }

        // Flush périodique (toutes les 5s)
        const flushInterval = setInterval(() => {
            for (const [, info] of webSocketMap.entries()) {
                if (info.buffer.length > 0) flushBuffer(info, pendingFlushes, false);
            }
        }, 5000);

        page.on('close', () => clearInterval(flushInterval));

            page.on('websocket', ws => {
            const wsUrl = ws.url();
            const pageUrl = page.url();
            console.log(`🔗 Nouvelle connexion WebSocket: ${wsUrl}`);

            // Register connection in the map
            const host = new URL(wsUrl).hostname.replace(/\./g, '_');
            const logFile = path.join(LOG_DIRECTORY, `${runTimestamp}_${host}.csv`);
            ensureHeader(logFile);
            const connectionInfo = { url: wsUrl, buffer: [], logFile };
            webSocketMap.set(ws, connectionInfo);

                ws.on('framereceived', event => {
                messageIdCounter++;
                const payload = event.payload;
                    let parsed = null;
                    // Attempt to parse price_change payloads for CLOB stream
                    if (wsUrl.includes('ws-subscriptions-clob.polymarket.com')) {
                        try {
                            parsed = JSON.parse(payload);
                        } catch {}
                    }
                    addToBuffer(pageUrl || '', wsUrl, 'received', payload, parsed);
            });

                ws.on('framesent', event => {
                messageIdCounter++;
                const payload = event.payload;
                    addToBuffer(pageUrl || '', wsUrl, 'sent', payload);
            });

            ws.on('close', () => {
                console.log('🔌 Connexion WebSocket fermée:', wsUrl);
                const info = webSocketMap.get(ws);
                if (info) flushBuffer(info, pendingFlushes, true);
                webSocketMap.delete(ws);
            });
        });

            // Broadcast batch tick
            const rtInterval = setInterval(() => {
                if (outboundQueue.length === 0) return;
                const chunk = outboundQueue.splice(0, outboundQueue.length);
                // Optional: reduce to price_change deltas
                const reduced = [];
                for (const item of chunk) {
                    if (
                        item.data &&
                        item.data.event_type === 'price_change' &&
                        Array.isArray(item.data.price_changes)
                    ) {
                        for (const pc of item.data.price_changes) {
                            const bestBid = parseFloat(pc.best_bid);
                            const bestAsk = parseFloat(pc.best_ask);
                            if (Number.isFinite(bestBid) || Number.isFinite(bestAsk)) {
                                reduced.push({
                                    t: item.ts,
                                    market: item.data.market,
                                    asset_id: pc.asset_id,
                                    side: pc.side || null,
                                    best_bid: Number.isFinite(bestBid) ? bestBid : null,
                                    best_ask: Number.isFinite(bestAsk) ? bestAsk : null,
                                    price: pc.price ? parseFloat(pc.price) : null,
                                    size: pc.size ? parseFloat(pc.size) : null,
                                });
                            }
                        }
                    }
                }
                if (reduced.length) {
                    broadcaster.broadcast({ type: 'price_changes', updates: reduced });
                }
            }, 100);

            page.on('close', () => clearInterval(rtInterval));

        return webSocketMap;
}

/** * main function
 * @param {string} url - The URL to visit with Playwright
 * @param {string} browserType - The browser to use ('chromium' | 'firefox' | 'webkit')
 */
async function main(url, browserType = 'chromium') {
        const runTimestamp = new Date().toISOString().replace(/:/g, '-').replace(/\..+/, '');
    const pendingFlushes = new Set();
    let browser = null;
    let context = null;
    let page = null;
    let webSocketMap = null;

    try {
        await fs.mkdir(LOG_DIRECTORY, { recursive: true });
        console.log(`Logs will be written to: ${LOG_DIRECTORY}`);
    } catch (err) {
        console.error('Could not create log directory:', err);
        return;
    }

    try {
        const launched = await launchBrowser(browserType);
        browser = launched.browser;
        context = launched.context;
        page = launched.page;

        webSocketMap = await setupWebSocketMonitoring(page, runTimestamp, pendingFlushes);

        await page.goto(url, { waitUntil: 'domcontentloaded', timeout: 60000 });
        console.log(`Page chargée: ${await page.title()}`);

        console.log('Monitoring WebSockets... Appuyez sur CTRL+C pour quitter.');
        await new Promise(resolve => process.on('SIGINT', resolve));
    } catch (error) {
        console.error('Erreur dans main:', error.message);
    } finally {
        console.log('\nSIGINT reçu. Fermeture...');
        if (webSocketMap) {
            for (const [, info] of webSocketMap.entries()) {
                if (info.buffer.length > 0) flushBuffer(info, pendingFlushes, true);
            }
        }

        if (browser) {
            await browser.close();
            console.log('Navigateur fermé.');
        }

        if (pendingFlushes.size > 0) {
            console.log(`En attente de ${pendingFlushes.size} écritures de log en cours...`);
            await Promise.all([...pendingFlushes]);
        }

        console.log('Vidage final terminé. Sortie.');
    }
}

main('https://polymarket.com/event/btc-updown-15m-1762443000', 'chromium');
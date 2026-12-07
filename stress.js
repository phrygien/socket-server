/**
 * Stress test Socket.IO — Auctav
 *
 * Installation : npm i socket.io-client
 *
 * MODE=passive (défaut) : joinroom + username seulement. Aucune diffusion
 *                         vers la salle, sans danger sur une vente réelle.
 * MODE=full             : séquence réelle d'un bidder (joinroom, username,
 *                         connected, getEncheresList). Chaque client déclenche
 *                         des diffusions à TOUTE la salle.
 *
 * Variables :
 *   URL, ORIGIN, SALE (défaut "auctav189")
 *   CLIENTS, RAMP, DURATION
 *   BIDDER_RATIO   part qui enchérit (doEncheres)      (défaut 0)
 *   BID_EVERY      ms moyenne entre 2 enchères          (défaut 4000)
 *   ADMIN_BOT=1    un faux admin diffuse un numLot toutes les TICK ms
 *                  (nécessite ADMIN_KEY et SALE commençant par "stress")
 *   TICK           ms entre 2 numLot                    (défaut 1000)
 *   PROBE=1        1 client, affiche les events reçus
 *   FORCE=1        autorise full/enchères sur une salle ne commençant pas par "stress"
 */

const { io } = require("socket.io-client");

const URL = process.env.URL || "https://socket-auctav.astucom.com";
const ORIGIN = process.env.ORIGIN || "https://www.auctav.com";
const SALE = process.env.SALE || "auctav189";
const MODE = process.env.MODE || "passive";
const PROBE = process.env.PROBE === "1";
const CLIENTS = PROBE ? 1 : parseInt(process.env.CLIENTS, 10) || 1000;
const RAMP = parseInt(process.env.RAMP, 10) || 50;
const DURATION = parseInt(process.env.DURATION, 10) || 60;
const BIDDER_RATIO = parseFloat(process.env.BIDDER_RATIO || "0");
const BID_EVERY = parseInt(process.env.BID_EVERY, 10) || 4000;
const ADMIN_BOT = process.env.ADMIN_BOT === "1";
const ADMIN_KEY = process.env.ADMIN_KEY || "";
const TICK = parseInt(process.env.TICK, 10) || 1000;
const FORCE = process.env.FORCE === "1";

// ─────────────────────────────────────────────────────────────
// GARDE-FOUS
// ─────────────────────────────────────────────────────────────

const isTestRoom = SALE.startsWith("stress");

if (ADMIN_BOT && !isTestRoom) {
    console.error(
        `ADMIN_BOT refusé sur "${SALE}" : il expulserait le vrai admin de la salle.\n` +
        `Utilise une salle de test : $env:SALE="stress-test"`,
    );
    process.exit(1);
}
if (ADMIN_BOT && !ADMIN_KEY) {
    console.error("ADMIN_BOT=1 nécessite $env:ADMIN_KEY");
    process.exit(1);
}
if ((MODE === "full" || BIDDER_RATIO > 0) && !isTestRoom && !FORCE) {
    console.error(
        `MODE=full / BIDDER_RATIO>0 refusé sur "${SALE}" (vraie vente) : ` +
        `les clients de test enverraient de fausses enchères et des messages ` +
        `à tous les vrais clients et à l'admin.\n` +
        `Utilise $env:SALE="stress-test", ou FORCE=1 si tu sais ce que tu fais.`,
    );
    process.exit(1);
}

// ─────────────────────────────────────────────────────────────
// MÉTRIQUES
// ─────────────────────────────────────────────────────────────

const m = {
    attempted: 0,
    connected: 0,
    everConnected: 0,
    connectErrors: 0,
    disconnects: 0,
    received: 0,
    bidsSent: 0,
    lotsSent: 0,
    lotsExpected: 0,
    lotsReceived: 0,
};
const errorReasons = new Map();
const eventCounts = new Map();
const connectTimes = [];
const lotLat = [];
const bidLat = [];
let winLot = [];
let winBid = [];
let lastReceived = 0;
const CAP = 500000;

function pct(arr, p) {
    if (!arr.length) return 0;
    const s = [...arr].sort((a, b) => a - b);
    return s[Math.min(s.length - 1, Math.floor((p / 100) * s.length))];
}
function countError(msg) {
    errorReasons.set(msg, (errorReasons.get(msg) || 0) + 1);
}

const baseOpts = {
    transports: ["websocket"],
    extraHeaders: { Origin: ORIGIN },
    reconnection: true,
    reconnectionDelay: 1000,
    reconnectionDelayMax: 10000,
    randomizationFactor: 0.8,
    timeout: 15000,
};

// ─────────────────────────────────────────────────────────────
// CLIENT (bidder / spectateur)
// ─────────────────────────────────────────────────────────────

const sockets = [];
const timers = [];
let currentLot = 1;
let bidAmount = 1000;

function startClient(i) {
    const pseudo = `stress-${i}`;
    const isBidder = Math.random() < BIDDER_RATIO;
    const t0 = Date.now();
    m.attempted++;

    const socket = io(URL, baseOpts);
    sockets.push(socket);

    let first = true;
    let bidTimer = null;

    socket.on("connect", () => {
        m.connected++;
        if (first) {
            first = false;
            m.everConnected++;
            connectTimes.push(Date.now() - t0);
        }

        socket.emit("joinroom", SALE);
        socket.emit("username", pseudo);

        if (MODE === "full") {
            socket.emit("connected", { name: pseudo, email: `${pseudo}@test.local`, room: SALE });
            socket.emit("getEncheresList", { room: SALE });
        }

        if (isBidder && !bidTimer) {
            const loop = () => {
                bidTimer = setTimeout(() => {
                    if (socket.connected) {
                        m.bidsSent++;
                        bidAmount += 10;
                        socket.emit("doEncheres", {
                            lot: currentLot,
                            myEnchere: bidAmount,
                            room: SALE,
                            ts: Date.now(),
                        });
                    }
                    loop();
                }, BID_EVERY * (0.5 + Math.random()));
            };
            loop();
            timers.push({ clear: () => clearTimeout(bidTimer) });
        }
    });

    socket.on("connect_error", (err) => {
        m.connectErrors++;
        const detail =
            err.description?.message || err.description || err.context?.statusCode || "";
        countError(`${err.message} ${detail}`.trim());
    });

    socket.on("disconnect", () => {
        m.connected--;
        m.disconnects++;
    });

    socket.onAny((event, payload) => {
        m.received++;
        const type = event === "sendMsg" ? `sendMsg:${payload?.type}` : event;
        eventCounts.set(type, (eventCounts.get(type) || 0) + 1);

        if (PROBE) console.log(`← ${type}`, JSON.stringify(payload).slice(0, 300));

        if (event === "sendMsg" && payload?.msg?.ts) {
            const d = Date.now() - payload.msg.ts;
            if (payload.type === "numLot") {
                m.lotsReceived++;
                if (lotLat.length < CAP) lotLat.push(d);
                winLot.push(d);
            } else if (payload.type === "doEncheres") {
                if (bidLat.length < CAP) bidLat.push(d);
                winBid.push(d);
            }
        }
    });
}

// ─────────────────────────────────────────────────────────────
// ADMIN BOT (salle de test uniquement)
// ─────────────────────────────────────────────────────────────

let adminSocket = null;

function startAdminBot() {
    adminSocket = io(URL, baseOpts);
    adminSocket.on("connect", () => {
        adminSocket.emit("admin", "stress-admin", ADMIN_KEY);
        setTimeout(() => {
            adminSocket.emit("joinroom", SALE);
            adminSocket.emit("username", "stress-admin");
        }, 500);
    });
    adminSocket.on("connect_error", (err) =>
        countError(`admin: ${err.message}`),
    );

    const t = setInterval(() => {
        if (!adminSocket.connected) return;
        currentLot++;
        m.lotsSent++;
        m.lotsExpected += m.connected; // chaque client connecté doit recevoir ce numLot
        adminSocket.emit("getMsgRoom", {
            room: SALE,
            type: "numLot",
            msg: { numLot: currentLot, time: 0, ts: Date.now() },
        });
    }, TICK);
    timers.push({ clear: () => clearInterval(t) });
}

// ─────────────────────────────────────────────────────────────
// ORCHESTRATION
// ─────────────────────────────────────────────────────────────

const startedAt = Date.now();
let launched = 0;

console.log(
    `Stress "${SALE}" mode=${MODE}: ${CLIENTS} clients, rampe ${RAMP}/s, ${DURATION}s après rampe, ` +
    `${Math.round(BIDDER_RATIO * 100)}% enchérisseurs, admin bot=${ADMIN_BOT ? "oui" : "non"}` +
    `${PROBE ? " [PROBE]" : ""}\n→ ${URL}\n`,
);

if (ADMIN_BOT) startAdminBot();

const rampTimer = setInterval(() => {
    for (let k = 0; k < RAMP && launched < CLIENTS; k++) {
        startClient(launched++);
    }
    if (launched >= CLIENTS) {
        clearInterval(rampTimer);
        console.log(`>>> Rampe terminée (${CLIENTS} clients lancés)\n`);
        setTimeout(stop, DURATION * 1000);
    }
}, 1000);

const reportTimer = setInterval(() => {
    const el = ((Date.now() - startedAt) / 1000).toFixed(0).padStart(4);
    const rate = Math.round((m.received - lastReceived) / 5);
    lastReceived = m.received;
    console.log(
        `[${el}s] connectés=${m.connected}/${launched} err=${m.connectErrors} ` +
        `déco=${m.disconnects} recv=${rate}/s ` +
        `numLot p95=${pct(winLot, 95)}ms enchère p95=${pct(winBid, 95)}ms`,
    );
    winLot = [];
    winBid = [];
}, 5000);

function stop() {
    clearInterval(rampTimer);
    clearInterval(reportTimer);
    timers.forEach((t) => t.clear());
    sockets.forEach((s) => s.disconnect());
    if (adminSocket) adminSocket.disconnect();

    const loss = m.lotsExpected
        ? (100 * (1 - m.lotsReceived / m.lotsExpected)).toFixed(2)
        : "n/a";

    console.log("\n════════ RÉSUMÉ ════════");
    console.log(`Lancés            : ${m.attempted}`);
    console.log(`Connectés (1x)    : ${m.everConnected}`);
    console.log(`Erreurs connexion : ${m.connectErrors}`);
    console.log(`Déconnexions      : ${m.disconnects}`);
    console.log(`Messages reçus    : ${m.received}`);
    console.log(`Enchères envoyées : ${m.bidsSent}`);
    console.log(`numLot envoyés    : ${m.lotsSent} (livraisons attendues ${m.lotsExpected}, reçues ${m.lotsReceived}, perte ~${loss}%)`);
    console.log(
        `Connexion (ms)    : p50=${pct(connectTimes, 50)} p95=${pct(connectTimes, 95)} p99=${pct(connectTimes, 99)}`,
    );
    console.log(
        `Diffusion numLot  : p50=${pct(lotLat, 50)} p95=${pct(lotLat, 95)} p99=${pct(lotLat, 99)} ms`,
    );
    console.log(
        `Diffusion enchère : p50=${pct(bidLat, 50)} p95=${pct(bidLat, 95)} p99=${pct(bidLat, 99)} ms`,
    );
    if (eventCounts.size) {
        console.log("Events reçus      :");
        for (const [e, n] of eventCounts) console.log(`  ${n} × ${e}`);
    }
    if (errorReasons.size) {
        console.log("Erreurs par type  :");
        for (const [msg, n] of errorReasons) console.log(`  ${n} × ${msg}`);
    }
    setTimeout(() => process.exit(0), 500);
}

process.on("SIGINT", stop);
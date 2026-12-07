/**
 * Stress test Socket.IO — Auctav (scénario vente complète)
 *
 * Installation : npm i socket.io-client
 *
 * Salle de test OBLIGATOIRE pour MODE=full / enchères / admin bot
 * (SALE doit commencer par "stress", ou FORCE=1 à tes risques).
 *
 * Variables :
 *   URL, ORIGIN, SALE            (SALE défaut "auctav189" → passif seulement)
 *   MODE        passive | full   (défaut passive)
 *   CLIENTS, RAMP, DURATION
 *   BIDDER_RATIO   part qui enchérit                     (défaut 0)
 *   BID_EVERY      ms moyenne entre 2 enchères           (défaut 4000)
 *   LIST_EVERY     ms moyenne entre 2 demandes de liste  (défaut 0 = jamais, hors arrivée)
 *   ADMIN_BOT=1    faux admin (répond aux demandes, valide les enchères)
 *   ADMIN_KEY      clé admin (requise avec ADMIN_BOT)
 *   LOTS           nombre de lots dans le listLot        (défaut 30)
 *   TICK           ms entre 2 numLot périodiques         (défaut 0 = aucun)
 *   PROBE=1        1 client, affiche les events reçus
 *   FORCE=1        lève la protection "salle de test"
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
const LIST_EVERY = parseInt(process.env.LIST_EVERY, 10) || 0;
const ADMIN_BOT = process.env.ADMIN_BOT === "1";
const ADMIN_KEY = process.env.ADMIN_KEY || "";
const LOTS = parseInt(process.env.LOTS, 10) || 30;
const TICK = parseInt(process.env.TICK, 10) || 0;
const FORCE = process.env.FORCE === "1";

// ─────────────────────────────────────────────────────────────
// GARDE-FOUS
// ─────────────────────────────────────────────────────────────

const isTestRoom = SALE.startsWith("stress");

if (ADMIN_BOT && !isTestRoom) {
    console.error(
        `ADMIN_BOT refusé sur "${SALE}" : il expulserait le vrai admin de la salle.\n` +
        `Utilise : $env:SALE="stress-test"`,
    );
    process.exit(1);
}
if (ADMIN_BOT && !ADMIN_KEY) {
    console.error("ADMIN_BOT=1 nécessite $env:ADMIN_KEY");
    process.exit(1);
}
if (
    (MODE === "full" || BIDDER_RATIO > 0 || LIST_EVERY > 0) &&
    !isTestRoom &&
    !FORCE
) {
    console.error(
        `MODE=full / enchères / demandes de liste refusés sur "${SALE}" (vraie vente) : ` +
        `les clients de test enverraient de fausses enchères et des messages à tous les ` +
        `vrais clients et à l'admin.\nUtilise $env:SALE="stress-test".`,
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
    confirms: 0,
    listReqs: 0,
    listsReceived: 0,
    listBytes: 0,
    ticksSent: 0,
    ticksExpected: 0,
    ticksReceived: 0,
};
const errorReasons = new Map();
const eventCounts = new Map();
const connectTimes = [];
const confirmLat = []; // enchère → confirmEnchere privé (boucle complète)
const priceLat = []; // enchère → numLot diffusé (vu par tous les clients)
const tickLat = []; // numLot périodique → réception
const listLat = []; // demande de liste → listLot privé
let winConfirm = [];
let winPrice = [];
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
function push(arr, v) {
    if (arr.length < CAP) arr.push(v);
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
    let listTimer = null;
    let listAskedAt = 0;

    const askList = () => {
        m.listReqs++;
        listAskedAt = Date.now();
        socket.emit("getEncheresList", { room: SALE });
    };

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
            socket.emit("connected", {
                name: pseudo,
                email: `${pseudo}@test.local`,
                room: SALE,
            });
            askList();
        }

        if (LIST_EVERY > 0 && !listTimer) {
            const loop = () => {
                listTimer = setTimeout(() => {
                    if (socket.connected) askList();
                    loop();
                }, LIST_EVERY * (0.5 + Math.random()));
            };
            loop();
            timers.push({ clear: () => clearTimeout(listTimer) });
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

        if (event !== "sendMsg" || !payload) return;
        const now = Date.now();

        if (payload.type === "confirmEnchere" && payload.msg?.ts) {
            m.confirms++;
            const d = now - payload.msg.ts;
            push(confirmLat, d);
            winConfirm.push(d);
        } else if (payload.type === "numLot" && payload.msg?.ts) {
            if (payload.msg.kind === "bid") {
                const d = now - payload.msg.ts;
                push(priceLat, d);
                winPrice.push(d);
            } else {
                m.ticksReceived++;
                push(tickLat, now - payload.msg.ts);
            }
        } else if (payload.type === "listLot") {
            m.listsReceived++;
            m.listBytes += JSON.stringify(payload).length;
            if (listAskedAt) {
                push(listLat, now - listAskedAt);
                listAskedAt = 0;
            }
        }
    });
}

// ─────────────────────────────────────────────────────────────
// ADMIN BOT (salle de test uniquement) — imite le switcher
// ─────────────────────────────────────────────────────────────

let adminSocket = null;
let adminPrice = 1000;

function buildList() {
    const list = [];
    for (let n = 1; n <= LOTS; n++) {
        list.push({
            numLot: String(n),
            price: String(adminPrice),
            time: "600",
            extratime: "false",
            statut: n === currentLot ? "open" : "wait",
            reserveInfo: "1",
        });
    }
    return list;
}

function startAdminBot() {
    adminSocket = io(URL, baseOpts);

    adminSocket.on("connect", () => {
        adminSocket.emit("admin", "stress-admin", ADMIN_KEY);
        setTimeout(() => {
            adminSocket.emit("joinroom", SALE);
            adminSocket.emit("username", "stress-admin");
        }, 500);
    });

    adminSocket.on("connect_error", (err) => countError(`admin: ${err.message}`));

    adminSocket.on("sendMsg", (p) => {
        if (!p) return;

        // Demande de liste → listLot privé au demandeur
        if (p.type === "getEncheresList" || p.type === "getEncheres") {
            adminSocket.emit("getMsgPrivate", {
                toid: p.from,
                type: "listLot",
                msg: { list: buildList() },
                name: "Admin",
            });
            return;
        }

        // Enchère → confirmation privée + nouveau prix diffusé à la salle
        if (p.type === "doEncheres" && p.msg) {
            const amount = Number(p.msg.myEnchere) || adminPrice;
            if (amount > adminPrice) adminPrice = amount;

            adminSocket.emit("getMsgPrivate", {
                toid: p.from,
                type: "confirmEnchere",
                msg: {
                    lot: p.msg.lot,
                    state: "ok",
                    price: adminPrice,
                    manuel: false,
                    ts: p.msg.ts,
                },
                name: "Admin",
            });

            adminSocket.emit("getMsgRoom", {
                room: SALE,
                type: "numLot",
                msg: {
                    numLot: p.msg.lot,
                    price: adminPrice,
                    time: 0,
                    statut: "open",
                    kind: "bid",
                    ts: p.msg.ts,
                },
            });
        }
    });

    if (TICK > 0) {
        const t = setInterval(() => {
            if (!adminSocket.connected) return;
            m.ticksSent++;
            m.ticksExpected += m.connected;
            adminSocket.emit("getMsgRoom", {
                room: SALE,
                type: "numLot",
                msg: {
                    numLot: currentLot,
                    price: adminPrice,
                    time: 0,
                    statut: "open",
                    kind: "tick",
                    ts: Date.now(),
                },
            });
        }, TICK);
        timers.push({ clear: () => clearInterval(t) });
    }
}

// ─────────────────────────────────────────────────────────────
// ORCHESTRATION
// ─────────────────────────────────────────────────────────────

const startedAt = Date.now();
let launched = 0;

console.log(
    `Stress "${SALE}" mode=${MODE}: ${CLIENTS} clients, rampe ${RAMP}/s, ${DURATION}s après rampe, ` +
    `${Math.round(BIDDER_RATIO * 100)}% enchérisseurs, liste/${LIST_EVERY || "-"}ms, ` +
    `admin bot=${ADMIN_BOT ? "oui" : "non"}${PROBE ? " [PROBE]" : ""}\n→ ${URL}\n`,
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
        `déco=${m.disconnects} recv=${rate}/s enchères=${m.bidsSent} confirmées=${m.confirms} ` +
        `confirm p95=${pct(winConfirm, 95)}ms prix p95=${pct(winPrice, 95)}ms`,
    );
    winConfirm = [];
    winPrice = [];
}, 5000);

function stop() {
    clearInterval(rampTimer);
    clearInterval(reportTimer);
    timers.forEach((t) => t.clear());
    sockets.forEach((s) => s.disconnect());
    if (adminSocket) adminSocket.disconnect();

    const confirmRate = m.bidsSent
        ? ((100 * m.confirms) / m.bidsSent).toFixed(1)
        : "n/a";
    const tickLoss = m.ticksExpected
        ? (100 * (1 - m.ticksReceived / m.ticksExpected)).toFixed(2)
        : "n/a";
    const avgList = m.listsReceived
        ? Math.round(m.listBytes / m.listsReceived)
        : 0;

    console.log("\n════════ RÉSUMÉ ════════");
    console.log(`Lancés             : ${m.attempted}`);
    console.log(`Connectés (1x)     : ${m.everConnected}`);
    console.log(`Erreurs connexion  : ${m.connectErrors}`);
    console.log(`Déconnexions       : ${m.disconnects}`);
    console.log(`Messages reçus     : ${m.received}`);
    console.log(`Enchères envoyées  : ${m.bidsSent}`);
    console.log(`Enchères confirmées: ${m.confirms} (${confirmRate}%)`);
    console.log(`Demandes de liste  : ${m.listReqs} → listes reçues ${m.listsReceived}, taille moy. ${avgList} octets`);
    if (m.ticksSent)
        console.log(`numLot périodiques : ${m.ticksSent} (livraisons attendues ${m.ticksExpected}, reçues ${m.ticksReceived}, perte ~${tickLoss}%)`);
    console.log(
        `Connexion (ms)     : p50=${pct(connectTimes, 50)} p95=${pct(connectTimes, 95)} p99=${pct(connectTimes, 99)}`,
    );
    console.log(
        `Enchère→confirm    : p50=${pct(confirmLat, 50)} p95=${pct(confirmLat, 95)} p99=${pct(confirmLat, 99)} ms`,
    );
    console.log(
        `Enchère→prix salle : p50=${pct(priceLat, 50)} p95=${pct(priceLat, 95)} p99=${pct(priceLat, 99)} ms`,
    );
    console.log(
        `Demande→liste      : p50=${pct(listLat, 50)} p95=${pct(listLat, 95)} p99=${pct(listLat, 99)} ms`,
    );
    if (tickLat.length)
        console.log(
            `numLot périodique  : p50=${pct(tickLat, 50)} p95=${pct(tickLat, 95)} p99=${pct(tickLat, 99)} ms`,
        );
    if (eventCounts.size) {
        console.log("Events reçus       :");
        for (const [e, n] of eventCounts) console.log(`  ${n} × ${e}`);
    }
    if (errorReasons.size) {
        console.log("Erreurs par type   :");
        for (const [msg, n] of errorReasons) console.log(`  ${n} × ${msg}`);
    }
    setTimeout(() => process.exit(0), 500);
}

process.on("SIGINT", stop);
// ─── Autopilot ────────────────────────────────────────────────────────────────
// Le serveur continue la vente quand le switcher admin est fermé/déconnecté.
// Aucune modification des clients (switcher.php, bidders, screens).
//
// Fonctionnement :
//  1. Tant que l'admin est là, le serveur ÉCOUTE ses 'listLot' / 'numLot'
//     (getMsgRoom) et garde l'état des lots dans Redis (lots:<room>).
//  2. Quand l'admin part, l'autopilot s'active (immédiatement au disconnect,
//     ou via le ticker si l'instance a crashé) :
//       - userList.admin = id virtuel → le formulaire d'enchère reste affiché
//       - les 'doEncheres' sont validées côté serveur (script Lua atomique,
//         multi-instances) avec les mêmes règles que switcher.php
//         (prix > prix courant, lot ouvert, prolongation à 60 s si < 60 s)
//       - les timers tournent, 'numLot' time=0 + 'validEnchere' à l'expiration
//       - 'listLot' rediffusé toutes les AUTOPILOT_RESYNC_S secondes
//       - les bidders qui (re)connectent reçoivent la liste en privé
//  3. Quand un admin revient, l'autopilot s'arrête et le serveur envoie
//     l'état complet au switcher ('autopilotSync') : prix, adjudicataires,
//     temps restants. Le switcher renvoie alors la date de fin.
//
// Un seul "leader" par room (verrou Redis) fait tourner les timers.

const redis = require("../utils/redis");
const { log } = require("../utils/logger");
const { createLimiter } = require("../utils/rateLimit");
const state = require("./autopilotState");
const roomService = require("./roomService");
const { cacheLotState } = require("../handlers/screenHandler");
const { setSaleEndTimer } = require("./saleEndService");

const INSTANCE = process.env.INSTANCE_ID || `pid${process.pid}`;

const LIVE_SET = "live:rooms"; // rooms avec un état de lots suivi
const ACTIVE_SET = "auto:active"; // rooms en autopilot
const LOTS_TTL_S = 12 * 3600;
const LOCK_MS = 3000;
const TICK_MS = 1000;
const EXTRA_TIME_S = 60;
const RESYNC_MS =
    (parseInt(process.env.AUTOPILOT_RESYNC_S, 10) || 10) * 1000;
const BID_MAX_PER_SEC = 30;

const lotsKey = (room) => `lots:${room}`;
const lastBidKey = (room) => `lastbid:${room}`;
const lockKey = (room) => `auto:lock:${room}`;

// ── Scripts Lua (atomiques entre les 4 instances) ─────────────────────────────

// ARGV: lot, montant, nowMs, secondes de prolongation, toid, name, email
redis.defineCommand("autoPlaceBid", {
    numberOfKeys: 1,
    lua: `
local raw = redis.call('HGET', KEYS[1], ARGV[1])
if not raw then return cjson.encode({ok=false, reason='unknown'}) end
local lot = cjson.decode(raw)
local now = tonumber(ARGV[3])
if lot.ended or lot.endAt <= now then
  return cjson.encode({ok=false, reason='closed'})
end
local amount = tonumber(ARGV[2])
if amount <= lot.price then
  return cjson.encode({ok=false, reason='low', price=lot.price})
end
lot.price = amount
local extended = false
local rem = math.ceil((lot.endAt - now) / 1000)
if rem < tonumber(ARGV[4]) then
  lot.endAt = now + tonumber(ARGV[4]) * 1000
  lot.extratime = 'true'
  extended = true
end
lot.toid = ARGV[5]
lot.name = ARGV[6]
lot.email = ARGV[7]
if (lot.reserveInfo or 0) < 1 then lot.reserveInfo = 1 end
redis.call('HSET', KEYS[1], ARGV[1], cjson.encode(lot))
return cjson.encode({ok=true, lot=lot, extended=extended})`,
});

// ARGV: lot, nowMs → retourne le lot (JSON) s'il vient d'être clôturé, sinon nil
redis.defineCommand("autoEndLot", {
    numberOfKeys: 1,
    lua: `
local raw = redis.call('HGET', KEYS[1], ARGV[1])
if not raw then return nil end
local lot = cjson.decode(raw)
if lot.ended then return nil end
if lot.endAt > tonumber(ARGV[2]) then return nil end
lot.ended = true
redis.call('HSET', KEYS[1], ARGV[1], cjson.encode(lot))
return cjson.encode(lot)`,
});

// ARGV: lot, email, nouveau toid → retourne l'ancien toid, ou nil si rien changé
redis.defineCommand("autoRelink", {
    numberOfKeys: 1,
    lua: `
local raw = redis.call('HGET', KEYS[1], ARGV[1])
if not raw then return nil end
local lot = cjson.decode(raw)
if lot.ended or lot.email ~= ARGV[2] then return nil end
local old = lot.toid or ''
lot.toid = ARGV[3]
redis.call('HSET', KEYS[1], ARGV[1], cjson.encode(lot))
return old`,
});

// ── Helpers ───────────────────────────────────────────────────────────────────

const logErr = (where) => (err) =>
    log(`[autopilot] ERREUR ${where} : ${err.message}`);

function payload(room, type, msg) {
    return {
        type,
        msg,
        name: "Admin",
        from: state.virtualAdminId(room),
    };
}

function remaining(lot, now) {
    if (lot.ended) return 0;
    return Math.max(0, Math.ceil((lot.endAt - now) / 1000));
}

function numLotMsg(id, lot, now, extended) {
    return {
        numLot: id,
        price: String(lot.price),
        reserveInfo: lot.reserveInfo || 0,
        time: String(remaining(lot, now)),
        extratime: extended ? true : lot.extratime,
        statut: lot.statut,
    };
}

function buildList(entries, now) {
    return entries.map(([id, lot]) => ({
        numLot: id,
        price: String(lot.price),
        time: String(remaining(lot, now)),
        extratime: lot.extratime,
        statut: lot.statut,
        toid: lot.toid || "",
        reserveInfo: lot.reserveInfo || 0,
        email: lot.email || "",
        name: lot.name || "",
    }));
}

async function loadLots(room) {
    const all = await redis.hgetall(lotsKey(room));
    const out = [];
    for (const [id, raw] of Object.entries(all)) {
        try {
            out.push([id, JSON.parse(raw)]);
        } catch (_) {
            /* entrée corrompue : ignorée */
        }
    }
    out.sort(
        (a, b) =>
            (parseInt(a[0], 10) || 0) - (parseInt(b[0], 10) || 0) ||
            a[0].localeCompare(b[0]),
    );
    return out;
}

function resolveRoom(socket, data) {
    const meta = socket.data.meta;
    if (meta.room) return meta.room;
    const r = data?.room;
    return typeof r === "string" && socket.rooms.has(r) ? r : null;
}

// ── Capture de l'état pendant que l'admin est présent ─────────────────────────

async function captureList(room, list) {
    if (!Array.isArray(list) || list.length === 0) return;
    const now = Date.now();
    const fields = {};

    for (const l of list) {
        if (!l || l.numLot === undefined || l.numLot === null) continue;
        const id = String(l.numLot).slice(0, 50);
        const time = Math.max(0, parseInt(l.time, 10) || 0);
        fields[id] = JSON.stringify({
            price: parseInt(l.price, 10) || 0,
            endAt: now + time * 1000,
            ended: time <= 0,
            extratime: String(l.extratime) === "true" ? "true" : "false",
            statut: typeof l.statut === "string" ? l.statut : "sold",
            toid: typeof l.toid === "string" ? l.toid : "",
            email: typeof l.email === "string" ? l.email.slice(0, 200) : "",
            name: typeof l.name === "string" ? l.name.slice(0, 100) : "",
            reserveInfo: parseInt(l.reserveInfo, 10) || 0,
        });
    }

    if (Object.keys(fields).length === 0) return;
    await redis.hset(lotsKey(room), fields);
    await redis.expire(lotsKey(room), LOTS_TTL_S);
    await redis.sadd(LIVE_SET, room);
}

async function captureNumLot(room, msg) {
    if (!msg || msg.numLot === undefined || msg.numLot === null) return;
    const id = String(msg.numLot).slice(0, 50);
    const now = Date.now();
    const time = Math.max(0, parseInt(msg.time, 10) || 0);

    const raw = await redis.hget(lotsKey(room), id);
    let prev = {};
    try {
        prev = raw ? JSON.parse(raw) : {};
    } catch (_) {
        prev = {};
    }

    const lot = {
        toid: "",
        email: "",
        name: "",
        ...prev,
        price: parseInt(msg.price, 10) || 0,
        endAt: now + time * 1000,
        ended: time <= 0,
        extratime: String(msg.extratime) === "true" ? "true" : "false",
        statut: typeof msg.statut === "string" ? msg.statut : prev.statut || "sold",
        reserveInfo: parseInt(msg.reserveInfo, 10) || 0,
    };

    // Adjudicataire : la dernière enchère reçue au montant courant
    const lb = await redis.hget(lastBidKey(room), id);
    if (lb) {
        try {
            const b = JSON.parse(lb);
            if (parseInt(b.amount, 10) === lot.price) {
                lot.toid = b.from;
                lot.email = b.email;
                lot.name = b.name;
            }
        } catch (_) {
            /* ignoré */
        }
    }

    await redis.hset(lotsKey(room), id, JSON.stringify(lot));
    await redis.expire(lotsKey(room), LOTS_TTL_S);
    await redis.sadd(LIVE_SET, room);
}

function recordLastBid(room, socket, data) {
    const amount = parseInt(data.myEnchere, 10);
    if (!Number.isFinite(amount) || data.lot === undefined) return;
    const meta = socket.data.meta;
    const id = String(data.lot).slice(0, 50);

    // Fire-and-forget : aucune attente sur le chemin des enchères
    redis
        .hset(
            lastBidKey(room),
            id,
            JSON.stringify({
                from: socket.id,
                name: meta.pseudo || "unknown",
                email: String(data.email || meta.email || "").slice(0, 200),
                amount,
            }),
        )
        .catch(() => {});
    redis.expire(lastBidKey(room), LOTS_TTL_S).catch(() => {});
}

// ── Activation / désactivation ────────────────────────────────────────────────

async function activate(io, room) {
    const added = await redis.sadd(ACTIVE_SET, room);
    state.activeRooms.add(room);
    if (added) {
        log(`[AUTOPILOT] ACTIVÉ room="${room}" (admin absent)`);
        try {
            io.serverSideEmit("autopilot:state", room, true);
        } catch (_) {
            /* le ticker resynchronise les autres instances */
        }
    }
    return added === 1;
}

async function deactivate(io, room) {
    const removed = await redis.srem(ACTIVE_SET, room);
    state.activeRooms.delete(room);
    state.leaderRooms.delete(room);
    await redis.del(lockKey(room));
    if (removed) {
        log(`[AUTOPILOT] DÉSACTIVÉ room="${room}"`);
        try {
            io.serverSideEmit("autopilot:state", room, false);
        } catch (_) {
            /* idem */
        }
    }
    return removed === 1;
}

/**
 * Appelé au disconnect d'un admin (après releaseAdmin).
 * Active l'autopilot s'il reste des lots en cours et qu'aucun admin n'est là.
 */
async function onAdminGone(io, room) {
    if (!room) return false;
    if (!(await redis.sismember(LIVE_SET, room))) return false;
    if (await roomService.getRealAdmin(room)) return false;

    const now = Date.now();
    const entries = await loadLots(room);
    if (!entries.some(([, l]) => !l.ended && l.endAt > now)) return false;

    return activate(io, room);
}

/**
 * Appelé quand un admin reprend la main (claimAdmin).
 * Stoppe l'autopilot et rejoue les enchères en cours vers le switcher.
 */
async function onAdminBack(io, socket, room) {
    const wasActive = await deactivate(io, room);
    if (!wasActive) return;

    // État complet (prix, adjudicataires, temps restants réels) envoyé au
    // switcher : il met à jour ses formulaires puis renvoie la date de fin.
    const entries = await loadLots(room);
    socket.emit("autopilotSync", {
        room,
        list: buildList(entries, Date.now()),
    });

    log(
        `[AUTOPILOT] admin de retour room="${room}" : état envoyé (${entries.length} lot(s))`,
    );
}

// ── Traitement des enchères pendant l'autopilot ───────────────────────────────

async function handleBid(io, socket, room, data) {
    const meta = socket.data.meta;
    const amount = parseInt(data.myEnchere, 10);

    const refuse = () =>
        socket.emit(
            "sendMsg",
            payload(room, "confirmEnchere", { lot: data.lot, state: false }),
        );

    if (!Number.isFinite(amount) || data.lot === undefined || data.lot === null) {
        return refuse();
    }

    const id = String(data.lot).slice(0, 50);
    const email = String(data.email || meta.email || "").slice(0, 200);

    const res = JSON.parse(
        await redis.autoPlaceBid(
            lotsKey(room),
            id,
            amount,
            Date.now(),
            EXTRA_TIME_S,
            socket.id,
            meta.pseudo || "unknown",
            email,
        ),
    );

    if (!res.ok) {
        log(
            `[AUTOPILOT] enchère refusée lot=${id} montant=${amount} (${res.reason}) socket=${socket.id}`,
        );
        return refuse();
    }

    const now = Date.now();
    const msg = numLotMsg(id, res.lot, now, res.extended);

    log(
        `[AUTOPILOT] enchère validée lot=${id} montant=${amount} socket=${socket.id}${res.extended ? " (+60s)" : ""}`,
    );

    io.to(room).emit("sendMsg", payload(room, "numLot", msg));
    socket.emit(
        "sendMsg",
        payload(room, "confirmEnchere", {
            lot: data.lot,
            state: true,
            manuel: true,
        }),
    );
    cacheLotState(room, msg);
}

async function sendListTo(socket, room) {
    const entries = await loadLots(room);
    if (entries.length === 0) return;
    socket.emit(
        "sendMsg",
        payload(room, "listLot", { list: buildList(entries, Date.now()) }),
    );
}

async function relinkBidder(socket, room, email) {
    if (!email) return;
    const entries = await loadLots(room);
    for (const [id, lot] of entries) {
        if (lot.ended || lot.email !== email || lot.toid === socket.id) continue;

        const old = await redis.autoRelink(lotsKey(room), id, email, socket.id);
        if (old === null) continue;

        // Comme switcher.php : confirmation au nouvel appareil, arrêt de l'ancien
        socket.emit(
            "sendMsg",
            payload(room, "confirmEnchere", { lot: id, state: true, manuel: true }),
        );
        if (old && old !== socket.id) {
            socket.server.to(old).emit(
                "sendMsg",
                payload(room, "changeDevice", { manuel: true }),
            );
        }
    }
}

// ── Boucle principale (timers) ────────────────────────────────────────────────

const lastResync = new Map();

async function isLeader(room) {
    const key = lockKey(room);
    if (await redis.set(key, INSTANCE, "PX", LOCK_MS, "NX")) return true;
    if ((await redis.get(key)) === INSTANCE) {
        await redis.pexpire(key, LOCK_MS);
        return true;
    }
    return false;
}

function finishLot(io, room, id, lot) {
    const msg = {
        numLot: id,
        price: String(lot.price),
        reserveInfo: lot.reserveInfo || 0,
        time: "0",
        extratime: lot.extratime,
        statut: lot.statut,
    };

    log(
        `[AUTOPILOT] lot ${id} clôturé : ${lot.price}€ → ${lot.name || "aucun adjudicataire"} (${lot.email || "-"})`,
    );

    io.to(room).emit("sendMsg", payload(room, "numLot", msg));
    cacheLotState(room, msg);

    if (lot.toid) {
        io.to(lot.toid).emit(
            "sendMsg",
            payload(room, "validEnchere", { lot: id, state: true }),
        );
    }
}

async function runRoom(io, room, now) {
    const entries = await loadLots(room);
    let allEnded = true;

    for (const [id, lot] of entries) {
        if (lot.ended) continue;

        if (lot.endAt <= now) {
            const raw = await redis.autoEndLot(lotsKey(room), id, now);
            if (raw) {
                finishLot(io, room, id, JSON.parse(raw));
            }
            lot.ended = true;
            continue;
        }
        allEnded = false;
    }

    if (now - (lastResync.get(room) || 0) >= RESYNC_MS) {
        lastResync.set(room, now);

        // Timer de fin de vente : suit le lot le plus long (prolongations incluses)
        const maxRemaining = entries.reduce(
            (m, [, l]) => Math.max(m, remaining(l, now)),
            0,
        );
        if (maxRemaining > 0) setSaleEndTimer(io, room, maxRemaining);

        io.to(room).emit(
            "sendMsg",
            payload(room, "listLot", { list: buildList(entries, now) }),
        );
    }

    if (allEnded) {
        log(`[AUTOPILOT] tous les lots sont clôturés room="${room}" — fin`);
        lastResync.delete(room);
        await deactivate(io, room);
        await redis.srem(LIVE_SET, room);
        await roomService.broadcastUserList(io, room);
    }
}

async function tick(io) {
    // Resynchronise le cache local des rooms en autopilot
    const active = await redis.smembers(ACTIVE_SET);
    state.activeRooms.clear();
    for (const r of active) state.activeRooms.add(r);

    const rooms = await redis.smembers(LIVE_SET);
    const now = Date.now();

    for (const room of rooms) {
        const [admin, exists] = await Promise.all([
            roomService.getRealAdmin(room),
            redis.exists(lotsKey(room)),
        ]);

        if (!exists) {
            await redis.srem(LIVE_SET, room);
            await redis.srem(ACTIVE_SET, room);
            continue;
        }

        if (admin) {
            state.leaderRooms.delete(room);
            // Admin présent : l'autopilot ne doit pas tourner
            if (active.includes(room)) {
                await deactivate(io, room);
                await roomService.broadcastUserList(io, room);
            }
            continue;
        }

        if (!(await isLeader(room))) {
            state.leaderRooms.delete(room);
            continue;
        }
        state.leaderRooms.add(room);

        if (await activate(io, room)) {
            await roomService.broadcastUserList(io, room);
        }
        await runRoom(io, room, now);
    }
}

let started = false;

function startAutopilot(io) {
    if (started) return;
    started = true;

    io.on("autopilot:state", (room, on) => {
        if (on) state.activeRooms.add(room);
        else state.activeRooms.delete(room);
    });

    const t = setInterval(() => {
        tick(io).catch(logErr("tick"));
    }, TICK_MS);
    t.unref();

    log(`[AUTOPILOT] prêt (instance=${INSTANCE}, resync=${RESYNC_MS / 1000}s)`);
}

// ── Listeners par socket ──────────────────────────────────────────────────────

function registerAutopilotHandler(io, socket) {
    startAutopilot(io);

    const allow = createLimiter(BID_MAX_PER_SEC);

    // Admin présent : on mémorise l'état des lots (lecture seule, aucun effet
    // sur le broadcast réel géré par roomHandler)
    socket.on("getMsgRoom", (data) => {
        if (!socket.data.meta.isAdmin) return;
        if (!data || typeof data.room !== "string") return;
        if (!socket.rooms.has(data.room)) return;

        if (data.type === "listLot") {
            const list = data.msg?.list;
            captureList(data.room, list).catch(logErr("captureList"));

            // Timer de fin de vente recalé sur la liste complète (peut diminuer,
            // ex: "Terminer la vente" met tous les lots à 60 s)
            if (Array.isArray(list)) {
                const maxTime = list.reduce(
                    (m, l) => Math.max(m, parseInt(l?.time, 10) || 0),
                    0,
                );
                setSaleEndTimer(io, data.room, maxTime);
            }
        } else if (data.type === "numLot") {
            captureNumLot(data.room, data.msg).catch(logErr("captureNumLot"));
        }
    });

    // Enchères : validées ici seulement si l'autopilot est actif sur la room
    socket.on("doEncheres", (data) => {
        if (!data) return;
        const room = resolveRoom(socket, data);
        if (!room) return;

        if (state.activeRooms.has(room)) {
            if (!allow()) return;
            handleBid(io, socket, room, data).catch(logErr("handleBid"));
        } else {
            recordLastBid(room, socket, data);
        }
    });

    // Bidder qui (re)connecte pendant l'autopilot : liste des lots en privé
    // + rattachement à son enchère en cours (même email, nouvel appareil)
    const onArrival = async (data, sendList) => {
        const room = resolveRoom(socket, data);
        if (!room || !state.activeRooms.has(room)) return;
        if (!allow()) return;

        const email = String(data?.email || socket.data.meta.email || "").slice(0, 200);
        await relinkBidder(socket, room, email);
        if (sendList) await sendListTo(socket, room);
    };

    socket.on("connected", (d) => onArrival(d, false).catch(logErr("connected")));
    socket.on("reconnection", (d) => onArrival(d, true).catch(logErr("reconnection")));
    socket.on("getEncheresList", (d) => onArrival(d, true).catch(logErr("getEncheresList")));

    // Messages privés adressés à l'admin virtuel
    socket.on("getMsgPrivate", (data) => {
        if (!data || typeof data.toid !== "string") return;
        const room = socket.data.meta.room;
        if (!room || !state.activeRooms.has(room)) return;
        if (data.toid !== state.virtualAdminId(room)) return;
        if (!allow()) return;

        if (data.type === "follow") {
            socket.emit("sendMsg", payload(room, "follow", { statut: true }));
        } else if (data.type === "requestRefresh") {
            sendListTo(socket, room).catch(logErr("requestRefresh"));
        }
        // 'getScreen' : déjà servi par le cache de screenHandler
    });
}

module.exports = {
    startAutopilot,
    registerAutopilotHandler,
    onAdminGone,
    onAdminBack,
};
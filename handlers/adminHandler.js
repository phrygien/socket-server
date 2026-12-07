// ─── Admin Handler ────────────────────────────────────────────────────────────
// Événements émis par switcher.php
//
// SÉCURITÉ :
//   L'event 'admin' exige la clé ADMIN_KEY en 2ᵉ argument :
//       socket.emit("admin", pseudo, ADMIN_KEY, (res) => { /* res.ok */ })
//   Le 3ᵉ argument (callback) est optionnel : il reçoit { ok: true|false }.
//   La clé est vérifiée en temps constant. Si ADMIN_KEY n'est pas configurée,
//   aucun admin n'est accepté (fail closed).
//
//   Anti brute-force :
//     - par socket : déconnexion après MAX_ADMIN_FAILS échecs
//     - par IP     : blocage après MAX_FAILS_PER_IP échecs sur FAIL_WINDOW_MS
//
// Anti double-admin (cross-instance) :
//   io.in(id).fetchSockets() / disconnectSockets() passent par l'adapter Redis.
//
// Clustering (Redis store) :
//   Le meta est relu juste avant l'écriture pour ne pas écraser un joinroom
//   concurrent. Seuls pseudo et isAdmin sont modifiés.
//
// PERF : l'admin de la salle est enregistré dans room:admin:<room>
//   (setAdminOfRoom) pour que getAdminOfRoom soit en O(1).
// ─────────────────────────────────────────────────────────────────────────────

const store = require("../store");
const { ADMIN_KEY } = require("../config");
const safeEqual = require("../utils/safeEqual");
const { log } = require("../utils/logger");
const {
  broadcastUserList,
  getAdminOfRoom,
  setAdminOfRoom,
  clearAdminOfRoom,
} = require("../services/roomService");

const MAX_ADMIN_FAILS = 3; // par socket
const MAX_FAILS_PER_IP = 10; // par IP sur la fenêtre
const FAIL_WINDOW_MS = 60_000;

// ip -> { count, resetAt } (local à l'instance)
const failsByIp = new Map();

setInterval(() => {
  const now = Date.now();
  for (const [ip, f] of failsByIp) {
    if (f.resetAt <= now) failsByIp.delete(ip);
  }
}, FAIL_WINDOW_MS).unref();

function getClientIp(socket) {
  const forwarded = socket.handshake.headers["x-forwarded-for"];
  if (forwarded) return String(forwarded).split(",")[0].trim();
  return socket.handshake.address || "unknown";
}

function isIpBlocked(ip) {
  const f = failsByIp.get(ip);
  if (!f) return false;
  if (f.resetAt <= Date.now()) {
    failsByIp.delete(ip);
    return false;
  }
  return f.count >= MAX_FAILS_PER_IP;
}

function registerIpFail(ip) {
  const now = Date.now();
  const f = failsByIp.get(ip);
  if (!f || f.resetAt <= now) {
    failsByIp.set(ip, { count: 1, resetAt: now + FAIL_WINDOW_MS });
  } else {
    f.count++;
  }
}

/**
 * Expulse l'ancien admin d'une room, quelle que soit son instance.
 */
async function evictOtherAdmin(io, room, selfId, source) {
  const existingAdminId = await getAdminOfRoom(room);
  if (!existingAdminId || existingAdminId === selfId) return;

  let alive = [];
  try {
    alive = await io.in(existingAdminId).fetchSockets();
  } catch (err) {
    log(`  [ADMIN REPLACE] fetchSockets a échoué (${err.message}), repli local`);
    const local = io.sockets.sockets.get(existingAdminId);
    alive = local ? [local] : [];
  }

  if (alive.length > 0) {
    log(
        `  [ADMIN REPLACE] (${source}) ancien admin=${existingAdminId} expulsé de room="${room}" (remplacé par ${selfId})`,
    );
    io.in(existingAdminId).disconnectSockets(true);
  } else {
    log(
        `  [ADMIN REPLACE] (${source}) ancien admin=${existingAdminId} fantôme, nettoyage direct du store`,
    );
    await store.delete(existingAdminId);
    await clearAdminOfRoom(room, existingAdminId);
  }
}

function registerAdminHandler(io, socket) {
  /**
   * Identification de l'admin — émis avant joinroom.
   * socket.emit('admin', pseudo, key, ack)
   */
  socket.on("admin", async (pseudo, key, ack) => {
    const done = (ok) => {
      if (typeof ack === "function") ack({ ok });
    };

    if (!ADMIN_KEY) {
      log(`  [admin]    : REFUSÉ – ADMIN_KEY non configurée (${socket.id})`);
      done(false);
      return;
    }

    const ip = getClientIp(socket);

    if (isIpBlocked(ip)) {
      log(`  [admin]    : REFUSÉ – IP bloquée (trop d'échecs) ip=${ip} socket=${socket.id}`);
      done(false);
      socket.disconnect(true);
      return;
    }

    if (typeof key !== "string" || !safeEqual(key, ADMIN_KEY)) {
      socket.data.adminFails = (socket.data.adminFails || 0) + 1;
      registerIpFail(ip);
      log(
          `  [admin]    : REFUSÉ – clé invalide (${socket.data.adminFails}/${MAX_ADMIN_FAILS}) socket=${socket.id} ip=${ip}`,
      );
      done(false);
      if (socket.data.adminFails >= MAX_ADMIN_FAILS) socket.disconnect(true);
      return;
    }

    const cleanPseudo =
        typeof pseudo === "string" && pseudo.trim()
            ? pseudo.trim().slice(0, 50)
            : "Admin";

    try {
      const meta = await store.get(socket.id);
      if (!meta) {
        log(`  [admin]    : REFUSÉ – pas de meta pour ${socket.id}`);
        done(false);
        return;
      }

      // Déjà dans une room (reconnexion rapide, ou 'admin' après 'joinroom')
      if (meta.room) {
        await evictOtherAdmin(io, meta.room, socket.id, "event admin");
      }

      // Relecture juste avant l'écriture : un joinroom concurrent a pu
      // modifier room pendant les await ci-dessus.
      const fresh = (await store.get(socket.id)) || meta;
      fresh.pseudo = cleanPseudo;
      fresh.isAdmin = true;
      await store.set(socket.id, fresh);

      if (fresh.room) await setAdminOfRoom(fresh.room, socket.id);

      log(`  [admin]    : ${socket.id} → "${cleanPseudo}"`);

      if (fresh.room) await broadcastUserList(io, fresh.room);

      done(true);
    } catch (err) {
      log(`  [admin]    : ERREUR ${socket.id} : ${err.message}`);
      done(false);
    }
  });
}

module.exports = { registerAdminHandler };
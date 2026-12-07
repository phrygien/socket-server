// ─── Bidder Handler ───────────────────────────────────────────────────────────
//
// Clustering (Redis store) : store.get() retourne un objet désérialisé,
// chaque mutation doit être persistée via store.set().
//
// Anti-doublon : 'username' vit dans roomHandler.js, 'follow' dans
// followHandler.js, 'getMsgPrivate' uniquement ici (messageHandler.js est vide).
//
// PERF / PROTECTION (anti-lag) :
//   1. Plus de fan-out : les messages destinés à l'admin (connected,
//      reconnection, getEncheresList, getEncheres, doEncheres) sont envoyés
//      UNIQUEMENT à la socket admin, plus à toute la salle (coût N² avant).
//   2. Rate limit par socket (local, sans Redis) avant tout accès au store.
//   3. Validation des enchères + appartenance à la salle (anti-forgery).
//   4. getMsgPrivate : types sensibles (numLot, listLot, confirmEnchere...)
//      réservés à l'admin ; un non-admin ne peut pas diffuser à la salle.
// ─────────────────────────────────────────────────────────────────────────────

const store = require("../store");
const { log } = require("../utils/logger");
const { getAdminOfRoom } = require("../services/roomService");
const { updateSaleEndTimer } = require("../services/saleEndService");

// ── Réglages ──────────────────────────────────────────────────────────────────
const MIN_BID_INTERVAL_MS = 150; // max ~6 enchères/s par socket
const MIN_LIST_INTERVAL_MS = 2000; // getEncheresList / getEncheres
const MIN_JOIN_INTERVAL_MS = 2000; // connected / reconnection
const MIN_PRIVATE_INTERVAL_MS = 50; // getMsgPrivate (admin répond vite)
const MAX_BID_AMOUNT = 1e9;
const MAX_ROOM_LEN = 100;

// Types que seul l'admin a le droit d'envoyer via getMsgPrivate
const ADMIN_ONLY_PRIVATE_TYPES = new Set([
  "numLot",
  "listLot",
  "confirmEnchere",
  "previousLot",
  "closeEnchere",
  "updateLot",
]);

/**
 * Limiteur "intervalle minimum" : retourne true si l'événement est autorisé.
 * Vit dans la closure de la socket → nettoyé automatiquement à la déconnexion.
 */
function makeLimiter(minIntervalMs) {
  let last = 0;
  return () => {
    const now = Date.now();
    if (now - last < minIntervalMs) return false;
    last = now;
    return true;
  };
}

function isValidRoom(room) {
  return (
      typeof room === "string" && room.length > 0 && room.length <= MAX_ROOM_LEN
  );
}

function isValidAmount(n) {
  return typeof n === "number" && Number.isFinite(n) && n > 0 && n <= MAX_BID_AMOUNT;
}

/**
 * Envoie un sendMsg à l'admin de la salle uniquement.
 * io.to(socketId) passe par l'adapter Redis → fonctionne cross-instance.
 * Retourne false s'il n'y a pas d'admin connecté.
 */
async function emitToAdmin(io, room, payload) {
  const adminId = await getAdminOfRoom(room);
  if (!adminId) return false;
  io.to(adminId).emit("sendMsg", payload);
  return true;
}

function registerBidderHandler(io, socket) {
  const allowBid = makeLimiter(MIN_BID_INTERVAL_MS);
  const allowList = makeLimiter(MIN_LIST_INTERVAL_MS);
  const allowJoin = makeLimiter(MIN_JOIN_INTERVAL_MS);
  const allowPrivate = makeLimiter(MIN_PRIVATE_INTERVAL_MS);

  /**
   * Connexion initiale du bidder.
   * socket.emit('connected', { name, email, room })
   */
  socket.on("connected", async (data) => {
    if (!allowJoin()) return;

    const meta = await store.get(socket.id);

    if (meta && data) {
      meta.pseudo = data.name || meta.pseudo;
      meta.email = data.email || "";
      if (isValidRoom(data.room)) {
        socket.join(data.room);
        meta.room = data.room;
      }
      await store.set(socket.id, meta);
    }

    const room = meta?.room;
    if (!room) return;

    log(`  [connected]: ${socket.id} "${data?.name}" (${data?.email}) → ${room}`);

    // Admin uniquement (avant : toute la salle)
    await emitToAdmin(io, room, {
      type: "connected",
      msg: data || {},
      name: meta?.pseudo || "unknown",
      from: socket.id,
    });
  });

  /**
   * Reconnexion d'un bidder (changement de device / rechargement).
   * socket.emit('reconnection', { name, email, room })
   */
  socket.on("reconnection", async (data) => {
    if (!allowJoin()) return;

    const meta = await store.get(socket.id);

    if (meta && data) {
      meta.pseudo = data.name || meta.pseudo;
      meta.email = data.email || "";
      if (isValidRoom(data.room)) {
        socket.join(data.room);
        meta.room = data.room;
      }
      await store.set(socket.id, meta);
    }

    const room = meta?.room;
    if (!room) return;

    log(`  [reconnect]: ${socket.id} "${data?.name}" (${data?.email}) → ${room}`);

    await emitToAdmin(io, room, {
      type: "reconnection",
      msg: data || {},
      name: meta?.pseudo || "unknown",
      from: socket.id,
    });
  });

  /**
   * Demande de la liste des lots.
   * Émis par vente_list.php : socket.emit('getEncheresList', { room })
   * L'admin répond en privé avec getMsgPrivate({ toid: from, type: 'listLot' }).
   *
   * NB : on accepte data.room en fallback (la socket peut ne pas avoir fini
   * son joinroom asynchrone), c'est sans risque car le message ne va qu'à l'admin.
   */
  socket.on("getEncheresList", async (data) => {
    if (!allowList()) return;

    const meta = await store.get(socket.id);
    const room = meta?.room || (isValidRoom(data?.room) ? data.room : null);
    if (!room) return;

    log(`  [getList]  : ${socket.id} → ${room}`);

    await emitToAdmin(io, room, {
      type: "getEncheresList",
      msg: data || {},
      name: meta?.pseudo || "unknown",
      from: socket.id,
    });
  });

  /**
   * Bidder qui se connecte sur une vente de type "list" (switcher_list.php).
   */
  socket.on("getEncheres", async (data) => {
    if (!allowList()) return;

    const meta = await store.get(socket.id);
    const room = meta?.room || (isValidRoom(data?.room) ? data.room : null);
    if (!room) return;

    log(`  [getEnch]  : ${socket.id} → ${room}`);

    await emitToAdmin(io, room, {
      type: "getEncheres",
      msg: data || {},
      name: meta?.pseudo || "unknown",
      from: socket.id,
    });
  });

  /**
   * Enchère placée par un bidder.
   * socket.emit('doEncheres', { lot, myEnchere, room, ts })
   */
  socket.on("doEncheres", async (data) => {
    if (!allowBid()) {
      log(`  [enchère]  : RATE LIMIT ${socket.id}`);
      return;
    }

    // Validation du payload
    const lot = Number(data?.lot);
    const amount = Number(data?.myEnchere);
    if (!Number.isFinite(lot) || lot <= 0 || !isValidAmount(amount)) {
      log(`  [enchère]  : REFUSÉ payload invalide ${socket.id}`);
      return;
    }

    const meta = await store.get(socket.id);
    const room = meta?.room || data?.room;
    if (!isValidRoom(room)) return;

    // Anti-forgery : la socket doit réellement être dans la salle
    if (!socket.rooms.has(room)) {
      log(`  [enchère]  : REFUSÉ ${socket.id} n'appartient pas à "${room}"`);
      return;
    }

    log(`  [enchère]  : ${socket.id} lot=${lot} montant=${amount}`);

    // Admin uniquement (avant : toute la salle → ~460 copies par enchère)
    await emitToAdmin(io, room, {
      type: "doEncheres",
      msg: data,
      name: meta?.pseudo || "unknown",
      from: socket.id,
    });
  });

  /**
   * Message privé admin ↔ bidder.
   * socket.emit('getMsgPrivate', { toid, type, msg, name })
   * SEUL listener 'getMsgPrivate' (messageHandler.js est vide).
   */
  socket.on("getMsgPrivate", async (data) => {
    if (!data || typeof data.type !== "string") return;
    if (!allowPrivate()) return;

    const { toid, type, msg, name } = data;
    const meta = await store.get(socket.id);
    const room = meta?.room;
    const isAdmin = meta?.isAdmin === true;

    // Types sensibles : admin uniquement (anti faux prix / fausse confirmation /
    // manipulation du timer de fin de vente)
    if (ADMIN_ONLY_PRIVATE_TYPES.has(type) && !isAdmin) {
      log(`  [getMsgPrv]: REFUSÉ type admin "${type}" émis par non-admin ${socket.id}`);
      return;
    }

    // Un non-admin ne peut pas diffuser à toute la salle
    if (!toid && !isAdmin) {
      log(`  [getMsgPrv]: REFUSÉ broadcast par non-admin ${socket.id}`);
      return;
    }

    if (toid !== undefined && typeof toid !== "string") return;

    log(`  [getMsgPrv]: from=${socket.id} to=${toid || "room"} type=${type}`);

    // ── Mise à jour timer de fin de vente (admin uniquement ici) ───────────

    if (type === "numLot" && msg?.time > 0 && room) {
      log(`  [saleEnd]  : numLot lot=${msg.numLot} time=${msg.time}s room=${room}`);
      updateSaleEndTimer(io, room, msg.time);
    }

    if (type === "listLot" && Array.isArray(msg?.list) && room) {
      const maxTime = msg.list.reduce((max, lot) => {
        return lot?.time > max ? lot.time : max;
      }, 0);

      if (maxTime > 0) {
        log(`  [saleEnd]  : listLot maxTime=${maxTime}s room=${room}`);
        updateSaleEndTimer(io, room, maxTime);
      }
    }

    // ── confirmEnchere : compat ancien format (price absent, myEnchere présent)
    if (type === "confirmEnchere" && msg) {
      if (msg.price === undefined && msg.myEnchere !== undefined) {
        msg.price = msg.myEnchere;
        log(
            `  [confirmEnchere] price absent → copié depuis myEnchere=${msg.price} lot=${msg.lot}`,
        );
      }
    }

    // ── Routage ────────────────────────────────────────────────────────────

    const payload = {
      type,
      msg: msg || {},
      name: name || meta?.pseudo || "unknown",
      from: socket.id,
    };

    if (toid) {
      io.to(toid).emit("sendMsg", payload);
      return;
    }

    // Broadcast salle : admin uniquement (vérifié plus haut)
    if (room) io.to(room).emit("sendMsg", payload);
  });
}

module.exports = { registerBidderHandler };
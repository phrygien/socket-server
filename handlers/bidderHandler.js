// ─── Bidder Handler ───────────────────────────────────────────────────────────
// Meta locale (socket.data.meta) : plus aucun accès Redis sur le chemin des
// enchères. 'username' → roomHandler.js ; 'follow' → followHandler.js ;
// 'getMsgPrivate' n'est écouté QU'ICI (+ passif dans screenHandler/autopilot).

const { log, debug } = require("../utils/logger");
const { createLimiter } = require("../utils/rateLimit");
const { updateSaleEndTimer } = require("../services/saleEndService");
const { isRefusalSuppressed } = require("../services/autopilotState");

const BIDDER_MAX_PER_SEC = 30; // admin exempté

function resolveRoom(socket, data) {
  const meta = socket.data.meta;
  if (meta.room) return meta.room;
  const r = data?.room;
  return typeof r === "string" && socket.rooms.has(r) ? r : null;
}

function registerBidderHandler(io, socket) {
  const allow = createLimiter(BIDDER_MAX_PER_SEC);

  const throttled = () => !socket.data.meta.isAdmin && !allow();

  function emitToRoom(room, type, data, meta) {
    io.to(room).emit("sendMsg", {
      type,
      msg: data || {},
      name: meta.pseudo || "unknown",
      from: socket.id,
    });
  }

  /**
   * socket.emit('connected', { name, email, room })
   */
  socket.on("connected", (data) => {
    const meta = socket.data.meta;

    if (data) {
      meta.pseudo = data.name || meta.pseudo;
      meta.email = data.email || "";
      if (typeof data.room === "string" && data.room) {
        socket.join(data.room);
        meta.room = data.room;
      }
    }

    if (!meta.room) return;

    debug(`  [connected]: ${socket.id} "${data?.name}" → ${meta.room}`);
    emitToRoom(meta.room, "connected", data, meta);
  });

  /**
   * socket.emit('reconnection', { name, email, room })
   */
  socket.on("reconnection", (data) => {
    const meta = socket.data.meta;

    if (data) {
      meta.pseudo = data.name || meta.pseudo;
      meta.email = data.email || "";
      if (typeof data.room === "string" && data.room) {
        socket.join(data.room);
        meta.room = data.room;
      }
    }

    if (!meta.room) return;

    debug(`  [reconnect]: ${socket.id} "${data?.name}" → ${meta.room}`);
    emitToRoom(meta.room, "reconnection", data, meta);
  });

  socket.on("getEncheresList", (data) => {
    if (throttled()) return;
    const room = resolveRoom(socket, data);
    if (!room) return;
    emitToRoom(room, "getEncheresList", data, socket.data.meta);
  });

  socket.on("getEncheres", (data) => {
    if (throttled()) return;
    const room = resolveRoom(socket, data);
    if (!room) return;
    emitToRoom(room, "getEncheres", data, socket.data.meta);
  });

  /**
   * socket.emit('doEncheres', { lot, myEnchere, room })
   * Hot path : aucun I/O.
   */
  socket.on("doEncheres", (data) => {
    if (throttled()) return;
    const room = resolveRoom(socket, data);
    if (!room) return;

    debug(
        `  [enchère]  : ${socket.id} lot=${data?.lot} montant=${data?.myEnchere}`,
    );
    emitToRoom(room, "doEncheres", data, socket.data.meta);
  });

  /**
   * socket.emit('getMsgPrivate', { toid, type, msg, name })
   * Relais admin ↔ bidder + mise à jour du timer de fin de vente.
   */
  socket.on("getMsgPrivate", (data) => {
    if (!data) return;
    if (throttled()) return;

    const { toid, type, msg, name } = data;
    const meta = socket.data.meta;
    const room = meta.room;

    // Rejeu autopilot → switcher : un "refusé" dû au prix déjà égal ne doit
    // pas atteindre le bidder qui est en réalité l'adjudicataire.
    if (
        meta.isAdmin &&
        type === "confirmEnchere" &&
        msg?.state === false &&
        toid &&
        isRefusalSuppressed(toid, msg.lot)
    ) {
      return;
    }

    debug(`  [getMsgPrv]: from=${socket.id} to=${toid || "room"} type=${type}`);

    // ── Timer de fin de vente ──
    if (type === "numLot" && msg?.time > 0 && room) {
      log(`  [saleEnd]  : numLot lot=${msg.numLot} time=${msg.time}s room=${room}`);
      updateSaleEndTimer(io, room, msg.time);
    }

    if (type === "listLot" && Array.isArray(msg?.list) && room) {
      const maxTime = msg.list.reduce(
          (max, lot) => (lot?.time > max ? lot.time : max),
          0,
      );
      if (maxTime > 0) {
        log(`  [saleEnd]  : listLot maxTime=${maxTime}s room=${room}`);
        updateSaleEndTimer(io, room, maxTime);
      }
    }

    // ── confirmEnchere : compat ancien format (myEnchere → price) ──
    if (type === "confirmEnchere" && msg) {
      if (msg.price === undefined && msg.myEnchere !== undefined) {
        msg.price = msg.myEnchere;
      }
    }

    // ── Routage ──
    const payload = {
      type,
      msg: msg || {},
      name: name || meta.pseudo || "unknown",
      from: socket.id,
    };

    if (toid) {
      io.to(toid).emit("sendMsg", payload);
      return;
    }

    if (room) io.to(room).emit("sendMsg", payload);
  });
}

module.exports = { registerBidderHandler };
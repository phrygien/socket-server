// ─── Screen Handler ───────────────────────────────────────────────────────────
// Cache du dernier état de lot par room (clé Redis dédiée, TTL réel) pour
// répondre immédiatement à un screen qui rafraîchit.
// Le cache n'est alimenté par getMsgRoom que si l'émetteur est admin
// (comme roomHandler) : un client quelconque ne peut plus l'empoisonner.

const redis = require("../utils/redis");
const { log, debug } = require("../utils/logger");

const LOTSTATE_TTL_SECONDS = 6 * 60 * 60;

const lotStateKey = (room) => `lotstate:${room}`;

async function cacheLotState(room, msg) {
  if (!room || !msg) return;
  try {
    await redis.set(lotStateKey(room), JSON.stringify(msg), "EX", LOTSTATE_TTL_SECONDS);
  } catch (err) {
    log(`  [cacheLotState] error: ${err.message}`);
  }
}

async function getCachedLotState(room) {
  try {
    const raw = await redis.get(lotStateKey(room));
    return raw ? JSON.parse(raw) : null;
  } catch (err) {
    return null;
  }
}

function registerScreenHandler(io, socket) {
  // Passif : coexiste avec bidderHandler (qui relaie la demande à l'admin)
  socket.on("getMsgPrivate", async (data) => {
    if (!data || data.type !== "getScreen") return;

    const room = socket.data.meta.room;
    if (!room) return;

    const cached = await getCachedLotState(room);
    if (!cached) return;

    debug(`  [getMsgPrivate→cache hit] getScreen ${socket.id} (room=${room})`);

    socket.emit("sendMsg", {
      type: "numLot",
      msg: cached,
      name: "System",
      from: null,
    });
  });

  socket.on("getScreen", async (data) => {
    const meta = socket.data.meta;
    const room = meta.room;
    if (!room) return;

    debug(`  [getScreen]: ${socket.id} "${meta.pseudo}" → ${room}`);

    const cached = await getCachedLotState(room);
    if (cached) {
      socket.emit("sendMsg", {
        type: "numLot",
        msg: cached,
        name: "System",
        from: null,
      });
    }

    io.to(room).emit("sendMsg", {
      type: "getScreen",
      msg: data || {},
      name: meta.pseudo || "unknown",
      from: socket.id,
    });
  });

  socket.on("numLot", async (data) => {
    const meta = socket.data.meta;
    const room = meta.room;
    if (!room) return;

    debug(`  [numLot]   : ${socket.id} lot=${data?.numLot} → ${room}`);

    // Diffusion d'abord (latence), cache ensuite
    io.to(room).emit("sendMsg", {
      type: "numLot",
      msg: data || {},
      name: meta.pseudo || "unknown",
      from: socket.id,
    });

    await cacheLotState(room, data);
  });

  socket.on("previousLot", (data) => {
    const meta = socket.data.meta;
    const room = meta.room;
    if (!room) return;

    debug(`  [prevLot]  : ${socket.id} lot=${data?.numLot} → ${room}`);

    io.to(room).emit("sendMsg", {
      type: "previousLot",
      msg: data || {},
      name: meta.pseudo || "unknown",
      from: socket.id,
    });
  });

  // Passif : met en cache les numLot admin envoyés via getMsgRoom
  socket.on("getMsgRoom", async (data) => {
    if (!data || data.type !== "numLot") return;
    if (!socket.data.meta.isAdmin) return;
    if (typeof data.room !== "string" || !data.room.trim()) return;
    if (!socket.rooms.has(data.room)) return;

    await cacheLotState(data.room, data.msg || {});
  });
}

/**
 * Écrans d'une room, toutes instances (debug REST uniquement).
 */
async function getScreensInRoom(io, room) {
  const sockets = await io.in(room).fetchSockets();
  return sockets
      .filter((s) => !s.data.meta?.isAdmin)
      .map((s) => ({
        id: s.id,
        pseudo: s.data.meta?.pseudo,
        isScreen: s.data.meta?.pseudo?.startsWith("Screen_") || false,
      }));
}

module.exports = {
  registerScreenHandler,
  getScreensInRoom,
  cacheLotState,
  getCachedLotState,
};
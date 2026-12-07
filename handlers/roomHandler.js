// ─── Room Handler ─────────────────────────────────────────────────────────────
// - meta locale (socket.data.meta) : zéro I/O sur getMsgRoom
// - index admin Redis O(1)
// - rate limit par socket (admin exempté)
// - historique bufferisé async (NDJSON)

const { log, debug } = require("../utils/logger");
const { createLimiter } = require("../utils/rateLimit");
const {
  getAdminOfRoom,
  claimAdmin,
  releaseAdmin,
  broadcastUserList,
} = require("../services/roomService");
const fs = require("fs");
const path = require("path");

const HISTORIQUE_PATH = path.resolve(__dirname, "../historique.json");

const MSG_MAX_PER_SEC = 40;

const ALLOWED_TYPES = new Set([
  "listLot",
  "numLot",
  "previousLot",
  "message",
  "users",
  "closeEnchere",
  "updateLot",
]);

const ADMIN_ONLY_TYPES = new Set([
  "listLot",
  "numLot",
  "previousLot",
  "closeEnchere",
  "updateLot",
]);

// ── Historique (buffer + flush async toutes les 5s) ───────────────────────────

let historiqueBuffer = [];
let flushScheduled = false;

function appendHistorique(entry) {
  historiqueBuffer.push(entry);
  if (flushScheduled) return;
  flushScheduled = true;
  setTimeout(flushHistorique, 5000);
}

function flushHistorique() {
  flushScheduled = false;
  if (historiqueBuffer.length === 0) return;

  const toWrite = historiqueBuffer.splice(0);
  const lines = toWrite.map((e) => JSON.stringify(e)).join("\n") + "\n";

  fs.appendFile(HISTORIQUE_PATH, lines, "utf8", (err) => {
    if (err) log(`[historique] ERREUR flush : ${err.message}`);
  });
}

function flushHistoriqueSync() {
  if (historiqueBuffer.length === 0) return;
  const toWrite = historiqueBuffer.splice(0);
  const lines = toWrite.map((e) => JSON.stringify(e)).join("\n") + "\n";
  try {
    fs.appendFileSync(HISTORIQUE_PATH, lines, "utf8");
  } catch (err) {
    log(`[historique] ERREUR flush sync : ${err.message}`);
  }
}

process.on("SIGTERM", flushHistoriqueSync);
process.on("SIGINT", flushHistoriqueSync);

function updateBufferPseudo(socketId, pseudo) {
  for (let i = historiqueBuffer.length - 1; i >= 0; i--) {
    if (
        historiqueBuffer[i].socketId === socketId &&
        historiqueBuffer[i].event === "joinroom"
    ) {
      historiqueBuffer[i].pseudo = pseudo;
      break;
    }
  }
}

function getClientIp(socket) {
  const forwarded = socket.handshake.headers["x-forwarded-for"];
  if (forwarded) return forwarded.split(",")[0].trim();
  return socket.handshake.address || "inconnue";
}

// ─────────────────────────────────────────────────────────────────────────────

function registerRoomHandler(io, socket) {
  const allow = createLimiter(MSG_MAX_PER_SEC);

  /**
   * Rejoindre une salle.
   */
  socket.on("joinroom", async (room) => {
    if (typeof room !== "string" || !room.trim() || room.length > 100) {
      log(`  [joinroom] REFUSÉ room invalide – socket=${socket.id}`);
      return;
    }

    const meta = socket.data.meta;
    const prev = meta.room;
    const clientIp = getClientIp(socket);

    try {
      // Partie synchrone : l'état local est à jour avant tout await,
      // donc les events suivants du client voient déjà la bonne room.
      if (prev && prev !== room) socket.leave(prev);
      socket.join(room);
      meta.room = room;

      debug(
          `  [joinroom] socket=${socket.id} → room="${room}" ip=${clientIp} admin=${meta.isAdmin}`,
      );

      appendHistorique({
        event: "joinroom",
        socketId: socket.id,
        ip: clientIp,
        room,
        pseudo: meta.pseudo || "inconnu",
        isAdmin: meta.isAdmin,
        timestamp: new Date().toISOString(),
      });

      if (meta.isAdmin) {
        if (prev && prev !== room) {
          await releaseAdmin(socket, prev);
          await broadcastUserList(io, prev);
        }
        await claimAdmin(io, socket, room);
        await broadcastUserList(io, room);
      } else {
        const adminId = await getAdminOfRoom(room);
        socket.emit("userList", { admin: adminId });
      }
    } catch (err) {
      log(`  [joinroom] ERREUR socket=${socket.id} : ${err.message}`);
    }
  });

  // ───────────────────────────────────────────────────────────────────────────

  /**
   * Identification par pseudo. SEUL listener 'username' du socket.
   */
  socket.on("username", async (pseudo) => {
    if (typeof pseudo !== "string" || !pseudo.trim()) return;

    const trimmed = pseudo.trim().slice(0, 50);
    const meta = socket.data.meta;
    meta.pseudo = trimmed;

    debug(`  [username] socket=${socket.id} pseudo="${trimmed}"`);
    updateBufferPseudo(socket.id, trimmed);

    if (!meta.room) return;

    try {
      const adminId = await getAdminOfRoom(meta.room);
      socket.emit("userList", { admin: adminId });
    } catch (err) {
      log(`  [username] ERREUR socket=${socket.id} : ${err.message}`);
    }
  });

  // ───────────────────────────────────────────────────────────────────────────

  /**
   * Message vers toute la salle. Aucun I/O.
   */
  socket.on("getMsgRoom", (data) => {
    const meta = socket.data.meta;

    if (!meta.isAdmin && !allow()) return;

    if (!data || typeof data.room !== "string" || !data.room.trim()) return;
    if (typeof data.type !== "string" || !data.type.trim()) return;

    if (!socket.rooms.has(data.room)) {
      log(
          `  [getMsgRoom] REFUSÉ – ${socket.id} n'appartient pas à "${data.room}"`,
      );
      return;
    }

    if (!ALLOWED_TYPES.has(data.type)) {
      log(
          `  [getMsgRoom] REFUSÉ – type non autorisé "${data.type}" depuis ${socket.id}`,
      );
      return;
    }

    if (ADMIN_ONLY_TYPES.has(data.type) && !meta.isAdmin) {
      log(
          `  [getMsgRoom] REFUSÉ – type admin "${data.type}" émis par non-admin ${socket.id}`,
      );
      return;
    }

    debug(`  [room→${data.room}] type="${data.type}" from=${socket.id}`);

    io.to(data.room).emit("sendMsg", {
      type: data.type,
      msg: data.msg || {},
      name: data.name || meta.pseudo || "unknown",
      from: socket.id,
    });av
  });
}

module.exports = { registerRoomHandler, flushHistoriqueSync };
// ─── Room Handler ─────────────────────────────────────────────────────────────
//
//  Optimisations latence :
//  1. Écriture historique asynchrone + buffer (ne bloque plus la event loop)
//  2. socketMeta accès optimisé (une seule récupération par event)
//  3. Payload nettoyé en amont
//
//  Sécurité conservée :
//  1. Validation des entrées (room, type)
//  2. Le socket doit appartenir à data.room (anti-room-forgery)
//  3. Liste blanche des types autorisés (ALLOWED_TYPES)
//  4. Types sensibles réservés à l'admin (ADMIN_ONLY_TYPES)
//
//  Anti double-admin (cross-instance) :
//  5. Quand un admin rejoint une room qui a déjà un admin, l'ancien est
//     expulsé immédiatement. io.in(id).fetchSockets() / disconnectSockets()
//     passent par l'adapter Redis : ça marche même si l'ancien admin est
//     sur une autre instance (app1..app4).
//
//  Clustering (Redis store) :
//  6. Chaque changement d'état est persisté via store.set(socketId, meta).
//
//  Doublon 'username' :
//  7. C'est le SEUL listener 'username' du socket (retiré de bidderHandler.js).
//
//  PERF (admin de salle en O(1)) :
//  8. L'admin de chaque salle est stocké dans room:admin:<room>
//     (setAdminOfRoom / clearAdminOfRoom / getAdminOfRoom) au lieu de
//     scanner tout le store à chaque appel.
// ─────────────────────────────────────────────────────────────────────────────

const store = require("../store");
const { log } = require("../utils/logger");
const {
  getAdminOfRoom,
  setAdminOfRoom,
  clearAdminOfRoom,
  broadcastUserList,
} = require("../services/roomService");
const fs = require("fs");
const path = require("path");

// ── Chemin vers l'historique ──────────────────────────────────────────────────
const HISTORIQUE_PATH = path.resolve(__dirname, "../historique.json");

// ── Listes de contrôle ────────────────────────────────────────────────────────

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

// ─────────────────────────────────────────────────────────────────────────────
// HISTORIQUE — ÉCRITURE ASYNCHRONE BUFFERISÉE (NDJSON, flush toutes les 5 s)
// Le buffer est LOCAL à chaque instance : chaque app écrit son propre fichier
// (volumes ./data/historique-appN.json dans le docker-compose).
// ─────────────────────────────────────────────────────────────────────────────

let historiqueBuffer = [];
let flushScheduled = false;

function appendHistorique(entry) {
  historiqueBuffer.push(entry);
  scheduleFlush();
}

function scheduleFlush() {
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

// ── Utilitaire IP ─────────────────────────────────────────────────────────────

function getClientIp(socket) {
  const forwarded = socket.handshake.headers["x-forwarded-for"];
  if (forwarded) return String(forwarded).split(",")[0].trim();
  return socket.handshake.address || "inconnue";
}

// ─────────────────────────────────────────────────────────────────────────────
// ANTI DOUBLE-ADMIN (cross-instance)
//
// Si un autre socket est déjà admin de la room :
//   - vivant (sur n'importe quelle instance) → disconnectSockets via l'adapter
//     Redis, ce qui déclenche son disconnectHandler sur son instance ;
//   - fantôme (plus de socket vivant) → nettoyage direct du store + de la clé
//     room:admin (suppression conditionnelle, n'efface pas le nouvel admin).
// ─────────────────────────────────────────────────────────────────────────────

async function evictStaleAdmin(io, room, incomingSocketId) {
  const existingAdminId = await getAdminOfRoom(room);
  if (!existingAdminId || existingAdminId === incomingSocketId) return;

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
        `  [ADMIN REPLACE] ancien admin=${existingAdminId} expulsé de room="${room}" (remplacé par ${incomingSocketId})`,
    );
    io.in(existingAdminId).disconnectSockets(true);
  } else {
    log(
        `  [ADMIN REPLACE] ancien admin=${existingAdminId} fantôme, nettoyage direct du store`,
    );
    await store.delete(existingAdminId);
    await clearAdminOfRoom(room, existingAdminId);
  }
}

// ─────────────────────────────────────────────────────────────────────────────

function registerRoomHandler(io, socket) {
  /**
   * Rejoindre une salle.
   */
  socket.on("joinroom", async (room) => {
    if (typeof room !== "string" || !room.trim()) {
      log(`  [joinroom] REFUSÉ room invalide – socket=${socket.id}`);
      return;
    }

    const meta = await store.get(socket.id);
    const clientIp = getClientIp(socket);

    // Quitter l'ancienne salle
    if (meta?.room) {
      socket.leave(meta.room);
      if (meta.isAdmin) {
        await clearAdminOfRoom(meta.room, socket.id); // avant le broadcast
        await broadcastUserList(io, meta.room);
      }
    }

    // Anti double-admin : expulser tout admin précédent sur cette room
    if (meta?.isAdmin) {
      await evictStaleAdmin(io, room, socket.id);
    }

    socket.join(room);

    // Persister le changement de room dans le store partagé
    if (meta) {
      meta.room = room;
      await store.set(socket.id, meta);
      if (meta.isAdmin) await setAdminOfRoom(room, socket.id);
    }

    log(
        `  [joinroom] socket=${socket.id} → room="${room}" ip=${clientIp} admin=${meta?.isAdmin}`,
    );

    // Historique — asynchrone, ne bloque pas
    appendHistorique({
      event: "joinroom",
      socketId: socket.id,
      ip: clientIp,
      room,
      pseudo: meta?.pseudo || "inconnu",
      isAdmin: meta?.isAdmin ?? false,
      timestamp: new Date().toISOString(),
    });

    if (meta?.isAdmin) {
      await broadcastUserList(io, room);
    } else {
      const adminId = await getAdminOfRoom(room);
      socket.emit("userList", { admin: adminId });
      log(`  [userList→${socket.id}] admin=${adminId || "none"}`);
    }
  });

  // ───────────────────────────────────────────────────────────────────────────

  /**
   * Identification par pseudo. SEUL listener 'username' du socket.
   * Notifie le socket de l'admin courant de sa salle.
   */
  socket.on("username", async (pseudo) => {
    if (typeof pseudo !== "string" || !pseudo.trim()) return;

    const trimmed = pseudo.trim();
    const meta = await store.get(socket.id);

    if (meta) {
      meta.pseudo = trimmed;
      await store.set(socket.id, meta);
    }

    log(`  [username] socket=${socket.id} pseudo="${trimmed}"`);

    updateBufferPseudo(socket.id, trimmed);

    const room = meta?.room;
    if (room) {
      const adminId = await getAdminOfRoom(room);
      socket.emit("userList", { admin: adminId });
      log(`  [userList→${socket.id}] admin=${adminId || "none"}`);
    }
  });

  // ───────────────────────────────────────────────────────────────────────────

  socket.on("getMsgRoom", async (data) => {
    // Contrôle 1 : champs obligatoires
    if (!data || typeof data.room !== "string" || !data.room.trim()) {
      log(
          `  [getMsgRoom] REFUSÉ champ room absent/invalide – socket=${socket.id}`,
      );
      return;
    }
    if (typeof data.type !== "string" || !data.type.trim()) {
      log(
          `  [getMsgRoom] REFUSÉ champ type absent/invalide – socket=${socket.id}`,
      );
      return;
    }

    // Contrôle 2 : appartenance à la salle
    if (!socket.rooms.has(data.room)) {
      log(
          `  [getMsgRoom] REFUSÉ – ${socket.id} n'appartient pas à "${data.room}"`,
      );
      return;
    }

    // Contrôle 3 : type dans la liste blanche
    if (!ALLOWED_TYPES.has(data.type)) {
      log(
          `  [getMsgRoom] REFUSÉ – type non autorisé "${data.type}" depuis ${socket.id}`,
      );
      return;
    }

    // Contrôle 4 : types admin uniquement
    const meta = await store.get(socket.id);
    if (ADMIN_ONLY_TYPES.has(data.type) && !meta?.isAdmin) {
      log(
          `  [getMsgRoom] REFUSÉ – type admin "${data.type}" émis par non-admin ${socket.id}`,
      );
      return;
    }

    const payload = {
      type: data.type,
      msg: data.msg || {},
      name: data.name || meta?.pseudo || "unknown",
      from: socket.id,
    };

    log(
        `  [room→${data.room}] type="${data.type}" from=${socket.id} (admin=${meta?.isAdmin})`,
    );

    // Diffuse à toute la salle (adapter Redis → cross-instance)
    io.to(data.room).emit("sendMsg", payload);
  });
}

module.exports = { registerRoomHandler, flushHistoriqueSync };
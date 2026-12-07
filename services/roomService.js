// ─── Room Service ─────────────────────────────────────────────────────────────
// Index admin par room dans Redis : room:admin:<room> = socketId (TTL 90s,
// rafraîchi toutes les 30s tant que l'admin est connecté).
// Si une instance crash, la clé expire seule.
//
// Autopilot : quand l'admin est absent mais que la vente continue côté
// serveur, getAdminOfRoom() renvoie un id d'admin virtuel pour que les
// bidders gardent leur formulaire d'enchère.

const redis = require("../utils/redis");
const { log, debug } = require("../utils/logger");
const { activeRooms, virtualAdminId } = require("./autopilotState");

const ADMIN_TTL_S = 90;
const ADMIN_REFRESH_MS = 30_000;

const adminKey = (room) => `room:admin:${room}`;

// Supprime la clé seulement si elle appartient encore à ce socket
redis.defineCommand("clearAdminIf", {
  numberOfKeys: 1,
  lua: `
if redis.call("get", KEYS[1]) == ARGV[1] then
  return redis.call("del", KEYS[1])
end
return 0`,
});

// Prolonge le TTL ; si la clé a disparu, la recrée
redis.defineCommand("refreshAdmin", {
  numberOfKeys: 1,
  lua: `
local v = redis.call("get", KEYS[1])
if v == ARGV[1] then
  return redis.call("expire", KEYS[1], ARGV[2])
elseif not v then
  redis.call("set", KEYS[1], ARGV[1], "EX", ARGV[2])
  return 2
end
return 0`,
});

const refreshTimers = new Map(); // socketId -> Timeout (hors socket.data : non sérialisable)

function startAdminRefresh(socket, room) {
  stopAdminRefresh(socket.id);
  const t = setInterval(() => {
    redis
        .refreshAdmin(adminKey(room), socket.id, ADMIN_TTL_S)
        .catch((err) => log(`[admin-refresh] ${err.message}`));
  }, ADMIN_REFRESH_MS);
  t.unref();
  refreshTimers.set(socket.id, t);
}

function stopAdminRefresh(socketId) {
  const t = refreshTimers.get(socketId);
  if (t) {
    clearInterval(t);
    refreshTimers.delete(socketId);
  }
}

/**
 * Déclare ce socket admin de la room (atomique, un seul aller-retour).
 * L'ancien admin éventuel est déconnecté, quelle que soit son instance.
 * Si l'autopilot tournait, il s'arrête et l'état est rejoué vers cet admin.
 */
async function claimAdmin(io, socket, room) {
  const old = await redis.set(adminKey(room), socket.id, "EX", ADMIN_TTL_S, "GET");

  if (old && old !== socket.id) {
    log(
        `  [ADMIN REPLACE] ancien admin=${old} expulsé de room="${room}" (remplacé par ${socket.id})`,
    );
    io.in(old).disconnectSockets(true);
  }

  // Le socket a pu se déconnecter pendant l'await
  if (!socket.connected) {
    await redis.clearAdminIf(adminKey(room), socket.id);
    return;
  }

  startAdminRefresh(socket, room);

  // Reprise de la main : arrêt de l'autopilot + resynchro du switcher
  try {
    await require("./autopilot").onAdminBack(io, socket, room);
  } catch (err) {
    log(`[autopilot] ERREUR onAdminBack : ${err.message}`);
  }
}

/**
 * Libère l'index admin (room quittée ou déconnexion).
 */
async function releaseAdmin(socket, room) {
  stopAdminRefresh(socket.id);
  if (room) await redis.clearAdminIf(adminKey(room), socket.id);
}

/**
 * socket.id du vrai admin de la room, ou null. O(1).
 */
async function getRealAdmin(room) {
  return (await redis.get(adminKey(room))) || null;
}

/**
 * Admin annoncé aux clients : le vrai admin, sinon l'admin virtuel si
 * l'autopilot est actif sur la room, sinon null.
 */
async function getAdminOfRoom(room) {
  const id = await getRealAdmin(room);
  if (id) return id;
  return activeRooms.has(room) ? virtualAdminId(room) : null;
}

/**
 * Diffuse userList({ admin }) à toute la salle.
 */
async function broadcastUserList(io, room) {
  const adminId = await getAdminOfRoom(room);
  io.to(room).emit("userList", { admin: adminId });
  debug(`  [userList] : room=${room} admin=${adminId || "none"}`);
}

module.exports = {
  getAdminOfRoom,
  getRealAdmin,
  claimAdmin,
  releaseAdmin,
  broadcastUserList,
};
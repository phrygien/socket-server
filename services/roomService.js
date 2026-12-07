// ─── Room Service ─────────────────────────────────────────────────────────────
//
// PERF : l'admin de chaque salle est stocké dans une clé Redis dédiée
// (room:admin:<room> → socketId) au lieu de parcourir tout le store à chaque
// appel (store.entries() = O(N) par message → saturation à 500+ clients).
//
// Cycle de vie de la clé :
//   - setAdminOfRoom   : quand un admin rejoint une salle (admin / joinroom)
//   - clearAdminOfRoom : quand il la quitte ou se déconnecte (joinroom,
//                        disconnectHandler) → suppression conditionnelle :
//                        seulement si la clé contient encore CET id (un nouvel
//                        admin n'est pas effacé par la déconnexion tardive de
//                        l'ancien).
// ─────────────────────────────────────────────────────────────────────────────

const Redis = require("ioredis");
const store = require("../store");
const { log } = require("../utils/logger");

const REDIS_URL = process.env.REDIS_URL || "redis://redis:6379";
const KEY_PREFIX = "room:admin:";

const redis = new Redis(REDIS_URL, {
  enableAutoPipelining: true,
  maxRetriesPerRequest: null,
});
redis.on("error", (err) => log(`[ROOM SERVICE] Erreur Redis : ${err.message}`));

const key = (room) => `${KEY_PREFIX}${room}`;

// Suppression conditionnelle atomique (compare-and-delete)
const CLEAR_IF_EQUALS = `
if redis.call('GET', KEYS[1]) == ARGV[1] then
  return redis.call('DEL', KEYS[1])
end
return 0
`;

/**
 * Retourne le socket.id de l'admin de la salle, ou null. O(1).
 */
async function getAdminOfRoom(room) {
  if (typeof room !== "string" || !room) return null;
  try {
    return (await redis.get(key(room))) || null;
  } catch (err) {
    log(`[ROOM SERVICE] getAdminOfRoom a échoué : ${err.message}`);
    return null;
  }
}

/**
 * Enregistre socketId comme admin de la salle.
 */
async function setAdminOfRoom(room, socketId) {
  if (typeof room !== "string" || !room || !socketId) return;
  try {
    await redis.set(key(room), socketId);
    // Variante avec expiration automatique (24 h) :
    // await redis.set(key(room), socketId, "EX", 86400);
  } catch (err) {
    log(`[ROOM SERVICE] setAdminOfRoom a échoué : ${err.message}`);
  }
}

/**
 * Retire socketId comme admin de la salle, seulement s'il l'est encore.
 */
async function clearAdminOfRoom(room, socketId) {
  if (typeof room !== "string" || !room || !socketId) return;
  try {
    await redis.eval(CLEAR_IF_EQUALS, 1, key(room), socketId);
  } catch (err) {
    log(`[ROOM SERVICE] clearAdminOfRoom a échoué : ${err.message}`);
  }
}

/**
 * Diffuse userList({ admin }) à toute la salle.
 * Appelé quand un admin rejoint ou quitte une salle.
 */
async function broadcastUserList(io, room) {
  const adminId = await getAdminOfRoom(room);
  io.to(room).emit("userList", { admin: adminId });
  log(`  [userList] : room=${room} admin=${adminId || "none"}`);
}

/**
 * Statistiques des salles actives.
 * Debug uniquement : O(N), à ne jamais appeler dans un handler.
 */
async function getRoomStats() {
  const entries = await store.entries();
  const stats = {};
  for (const [, meta] of entries) {
    const r = meta.room || "none";
    if (!stats[r]) stats[r] = { count: 0, admins: [] };
    stats[r].count++;
    if (meta.isAdmin) stats[r].admins.push(meta.pseudo);
  }
  return stats;
}

module.exports = {
  getAdminOfRoom,
  setAdminOfRoom,
  clearAdminOfRoom,
  broadcastUserList,
  getRoomStats,
};
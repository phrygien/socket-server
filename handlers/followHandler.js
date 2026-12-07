// ─── Follow Handler ───────────────────────────────────────────────────────────
// Salle "auctav_follow" (follow.php). Meta locale, zéro I/O.

const { debug } = require("../utils/logger");

const FOLLOW_ROOM = "auctav_follow";

function registerFollowHandler(io, socket) {
  socket.on("follow", (data) => {
    const meta = socket.data.meta;
    if (!meta.room) return;

    debug(`  [follow]   : ${socket.id} "${meta.pseudo}" → ${meta.room}`);

    io.to(meta.room).emit("sendMsg", {
      type: "follow",
      msg: data || {},
      name: meta.pseudo || "unknown",
      from: socket.id,
    });
  });

  socket.on("getUsers", (data) => {
    const meta = socket.data.meta;
    if (!meta.room) return;

    debug(`  [getUsers] : ${socket.id} → ${meta.room}`);

    io.to(meta.room).emit("sendMsg", {
      type: "getUsers",
      msg: data || {},
      name: meta.pseudo || "unknown",
      from: socket.id,
    });
  });
}

/**
 * Followers d'une salle, toutes instances (debug REST uniquement).
 */
async function getFollowersInRoom(io, room) {
  const sockets = await io.in(room).fetchSockets();
  return sockets
      .filter((s) => !s.data.meta?.isAdmin)
      .map((s) => ({
        id: s.id,
        pseudo: s.data.meta?.pseudo,
        isAdmin: false,
        isFollower: s.data.meta?.pseudo?.startsWith("Follow_") || false,
      }));
}

module.exports = { registerFollowHandler, getFollowersInRoom, FOLLOW_ROOM };
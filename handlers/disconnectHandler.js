// ─── Disconnect Handler ───────────────────────────────────────────────────────
const { log } = require("../utils/logger");
const { releaseAdmin, broadcastUserList } = require("../services/roomService");
const { onAdminGone } = require("../services/autopilot");

function registerDisconnectHandler(io, socket) {
  socket.on("disconnect", async (reason) => {
    const meta = socket.data.meta;

    log(`- Déconnexion: ${socket.id} (${reason})`);

    if (!meta) return;

    try {
      if (meta.isAdmin) {
        // Libérer l'index admin EN PREMIER (broadcastUserList ne doit plus le voir)
        await releaseAdmin(socket, meta.room);

        // Vente en cours : l'autopilot prend le relais AVANT le broadcast,
        // pour que les bidders reçoivent l'admin virtuel (formulaire conservé)
        if (meta.room) await onAdminGone(io, meta.room);
      }

      if (!meta.room) return;

      io.to(meta.room).emit("sendMsg", {
        type: "exit",
        msg: { room: meta.room, email: meta.email || "" },
        name: meta.pseudo || "unknown",
        from: socket.id,
      });

      if (meta.isAdmin) await broadcastUserList(io, meta.room);
    } catch (err) {
      log(`[disconnect] ERREUR socket=${socket.id} : ${err.message}`);
    }
  });
}

module.exports = { registerDisconnectHandler };
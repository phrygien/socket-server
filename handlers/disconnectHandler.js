// ─── Disconnect Handler ───────────────────────────────────────────────────────
//
// Changements :
//   1. clearAdminOfRoom (suppression conditionnelle) AVANT broadcastUserList :
//      la clé room:admin:<room> ne doit plus pointer vers un admin parti.
//   2. 'exit' envoyé uniquement à l'admin (avant : toute la salle, soit N
//      messages par départ → N² à la fermeture d'une vente).
//   3. Pas de 'exit' quand la déconnexion vient d'un arrêt/redéploiement
//      d'instance ("server shutting down") : sinon des milliers de messages
//      d'un coup vers l'admin, alors que les clients se reconnectent ailleurs.
//   4. try/catch : une erreur Redis ne doit pas produire d'unhandledRejection.
// ─────────────────────────────────────────────────────────────────────────────

const store = require("../store");
const { log } = require("../utils/logger");
const {
  broadcastUserList,
  getAdminOfRoom,
  clearAdminOfRoom,
} = require("../services/roomService");

function registerDisconnectHandler(io, socket) {
  socket.on("disconnect", async (reason) => {
    try {
      const meta = await store.get(socket.id);

      log(`- Déconnexion: ${socket.id} (${reason})`);

      // Supprimer du store EN PREMIER
      await store.delete(socket.id);

      if (!meta?.room) return;

      // ── Admin parti ────────────────────────────────────────────────────
      if (meta.isAdmin) {
        // Suppression conditionnelle : n'efface pas un nouvel admin déjà en place
        await clearAdminOfRoom(meta.room, socket.id);
        // Les bidders doivent cacher le formulaire d'enchère
        await broadcastUserList(io, meta.room);
        return;
      }

      // ── Bidder parti : prévenir l'admin uniquement ─────────────────────
      if (reason === "server shutting down") return;

      const adminId = await getAdminOfRoom(meta.room);
      if (!adminId) return;

      io.to(adminId).emit("sendMsg", {
        type: "exit",
        msg: { room: meta.room, email: meta.email || "" },
        name: meta.pseudo || "unknown",
        from: socket.id,
      });
    } catch (err) {
      log(`[disconnect] ERREUR ${socket.id} : ${err.message}`);
    }
  });
}

module.exports = { registerDisconnectHandler };
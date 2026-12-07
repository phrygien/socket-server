// ─── Admin Handler ────────────────────────────────────────────────────────────
// socket.emit("admin", pseudo, ADMIN_KEY, (res) => { res.ok })
// Clé vérifiée en temps constant ; fail closed si ADMIN_KEY absente ;
// déconnexion après MAX_ADMIN_FAILS échecs.
// L'ancien admin de la room est expulsé (cross-instance) via claimAdmin.
// Si l'autopilot tournait, claimAdmin l'arrête et envoie 'autopilotSync'.

const { ADMIN_KEY } = require("../config");
const safeEqual = require("../utils/safeEqual");
const { log } = require("../utils/logger");
const { claimAdmin, broadcastUserList } = require("../services/roomService");

const MAX_ADMIN_FAILS = 3;

function registerAdminHandler(io, socket) {
  socket.on("admin", async (pseudo, key, ack) => {
    const done = (ok) => {
      if (typeof ack === "function") ack({ ok });
    };

    if (!ADMIN_KEY) {
      log(`  [admin]    : REFUSÉ – ADMIN_KEY non configurée (${socket.id})`);
      done(false);
      return;
    }

    if (typeof key !== "string" || !safeEqual(key, ADMIN_KEY)) {
      socket.data.adminFails = (socket.data.adminFails || 0) + 1;
      log(
          `  [admin]    : REFUSÉ – clé invalide (${socket.data.adminFails}/${MAX_ADMIN_FAILS}) socket=${socket.id}`,
      );
      done(false);
      if (socket.data.adminFails >= MAX_ADMIN_FAILS) socket.disconnect(true);
      return;
    }

    const cleanPseudo =
        typeof pseudo === "string" && pseudo.trim()
            ? pseudo.trim().slice(0, 50)
            : "Admin";

    const meta = socket.data.meta;
    meta.pseudo = cleanPseudo;
    meta.isAdmin = true;

    log(`  [admin]    : ${socket.id} → "${cleanPseudo}"`);

    try {
      // Déjà dans une room (admin émis après joinroom) → prendre la main dessus
      if (meta.room) {
        await claimAdmin(io, socket, meta.room);
        await broadcastUserList(io, meta.room);
      }
      done(true);
    } catch (err) {
      log(`  [admin] ERREUR socket=${socket.id} : ${err.message}`);
      done(false);
    }
  });
}

module.exports = { registerAdminHandler };
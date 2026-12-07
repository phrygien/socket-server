// ─── Message Handler ──────────────────────────────────────────────────────────
// 'getMsgPrivate' n'est écouté QUE dans bidderHandler.js (évite le doublon qui
// causait "enchère validée puis refusée").
//
// Ce module enregistre désormais les listeners de l'autopilot (poursuite de la
// vente côté serveur si le switcher admin est fermé). Ils sont passifs :
// aucun doublon d'émission tant que l'admin est présent.

const { registerAutopilotHandler } = require("../services/autopilot");

function registerMessageHandler(io, socket) {
    registerAutopilotHandler(io, socket);
}

module.exports = { registerMessageHandler };
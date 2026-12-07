// ─── Autopilot : état partagé minimal (aucune dépendance → pas d'import circulaire)

// Rooms dont l'autopilot est actif (cache local, synchronisé via Redis)
const activeRooms = new Set();

// Rooms dont CETTE instance est le leader de l'autopilot (fait tourner les timers)
const leaderRooms = new Set();

// Id d'admin "virtuel" annoncé aux bidders pendant l'autopilot
// (userList.admin) pour que le formulaire d'enchère reste affiché.
const virtualAdminId = (room) => `autopilot:${room}`;

// Quand l'admin revient, le serveur rejoue les enchères en cours vers le
// switcher (pour restaurer prix + adjudicataire). Si le switcher répond
// "refusée" (prix déjà égal), ce refus ne doit PAS atteindre le bidder.
const suppressed = new Map();
const SUPPRESS_MS = 5000;

function suppressRefusal(toid, lot) {
    suppressed.set(`${toid}|${lot}`, Date.now() + SUPPRESS_MS);
}

function isRefusalSuppressed(toid, lot) {
    const key = `${toid}|${lot}`;
    const exp = suppressed.get(key);
    if (!exp) return false;
    if (exp < Date.now()) {
        suppressed.delete(key);
        return false;
    }
    return true;
}

module.exports = {
    activeRooms,
    leaderRooms,
    virtualAdminId,
    suppressRefusal,
    isRefusalSuppressed,
};
// ─── Sale End Service ─────────────────────────────────────────────────────────
//
// Deux modes de mise à jour du timer de fin de vente :
//   - updateSaleEndTimer : ne fait qu'AUGMENTER (un seul lot connu : numLot)
//   - setSaleEndTimer    : valeur EXACTE (liste complète des lots : listLot),
//                          peut donc aussi DIMINUER (ex: "Terminer la vente")
//
// Les timers sont locaux à chaque instance. Pendant l'autopilot, seule
// l'instance "leader" de la room émet 'saleEndTimer' : un ancien timer resté
// sur l'instance où l'admin était connecté est muet (sinon les clients
// recevraient deux valeurs différentes en alternance).

const { log } = require('../utils/logger');
const { activeRooms, leaderRooms } = require('./autopilotState');

// Écart toléré (secondes) avant de recaler le timer sur la liste complète
const TOLERANCE_S = 3;

// Map : room -> { maxTime, updatedAt, intervalId, io }
const roomEndTimers = new Map();

function remainingOf(entry) {
    return entry.maxTime - Math.floor((Date.now() - entry.updatedAt) / 1000);
}

function startTimer(io, room, time) {

    const existing = roomEndTimers.get(room);
    if (existing?.intervalId) {
        clearInterval(existing.intervalId);
    }

    const entry = {
        maxTime   : time,
        updatedAt : Date.now(),
        io,
        intervalId: null
    };

    entry.intervalId = setInterval(() => {

        const remaining = remainingOf(entry);

        // Autopilot actif et cette instance n'est pas le leader : on se tait
        const muted = activeRooms.has(room) && !leaderRooms.has(room);

        if (remaining <= 0) {
            clearInterval(entry.intervalId);
            if (roomEndTimers.get(room) === entry) roomEndTimers.delete(room);
            if (muted) return;
            log(`[SALE-END] Vente terminée : room=${room}`);
            io.to(room).emit('saleEndTimer', {
                room,
                remainingSeconds : 0,
                ended            : true
            });
            return;
        }

        if (muted) return;

        io.to(room).emit('saleEndTimer', {
            room,
            remainingSeconds : remaining,
            ended            : false
        });

    }, 30000);

    roomEndTimers.set(room, entry);

    // Diffuse immédiatement
    io.to(room).emit('saleEndTimer', {
        room,
        remainingSeconds : time,
        ended            : false
    });
}

/**
 * Augmente le timer si `time` dépasse le temps restant (jamais de baisse).
 */
function updateSaleEndTimer(io, room, time) {

    if (!time || time <= 0) return;

    const existing = roomEndTimers.get(room);

    if (!existing || time > remainingOf(existing)) {
        log(`[SALE-END] Nouveau max room=${room} : ${time}s`);
        startTimer(io, room, time);
    }
}

/**
 * Cale le timer sur une valeur exacte (plus long temps restant de la liste
 * complète des lots) : peut augmenter OU diminuer.
 * time <= 0 : tous les lots sont clos → fin de vente annoncée.
 */
function setSaleEndTimer(io, room, time) {

    time = Math.max(0, parseInt(time, 10) || 0);

    const existing = roomEndTimers.get(room);

    if (time <= 0) {
        if (!existing) return;
        clearInterval(existing.intervalId);
        roomEndTimers.delete(room);
        log(`[SALE-END] Vente terminée (liste complète) : room=${room}`);
        io.to(room).emit('saleEndTimer', {
            room,
            remainingSeconds : 0,
            ended            : true
        });
        return;
    }

    if (existing && Math.abs(remainingOf(existing) - time) <= TOLERANCE_S) return;

    log(`[SALE-END] Ajustement room=${room} : ${time}s`);
    startTimer(io, room, time);
}

function clearSaleEndTimer(room) {
    const entry = roomEndTimers.get(room);
    if (!entry) return;
    clearInterval(entry.intervalId);
    roomEndTimers.delete(room);
    log(`[SALE-END] Timer supprimé : room=${room}`);
}

function getSaleEndRemaining(room) {
    const entry = roomEndTimers.get(room);
    if (!entry) return null;
    return Math.max(0, remainingOf(entry));
}

function getActiveTimers() {
    const result = {};
    for (const [room, entry] of roomEndTimers.entries()) {
        result[room] = {
            maxTime          : entry.maxTime,
            remainingSeconds : Math.max(0, remainingOf(entry))
        };
    }
    return result;
}

module.exports = {
    updateSaleEndTimer,
    setSaleEndTimer,
    clearSaleEndTimer,
    getSaleEndRemaining,
    getActiveTimers
};
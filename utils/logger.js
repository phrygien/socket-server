// ─── Logger ───────────────────────────────────────────────────────────────────
// log()   : toujours affiché
// debug() : uniquement si DEBUG_LOGS=1 (hot path : enchères, messages, joinroom)

const DEBUG = process.env.DEBUG_LOGS === "1";

function log(msg, ...args) {
  const ts = new Date().toISOString().slice(11, 19);
  console.log(`[${ts}] ${msg}`, ...args);
}

function debug(msg, ...args) {
  if (DEBUG) log(msg, ...args);
}

module.exports = { log, debug };
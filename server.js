/**
 * Serveur Socket.IO — Auctav Live Sales
 * VERSION CLUSTERISÉE — Docker + Traefik + Redis adapter (multi-instances)
 * Optimisée pour plusieurs milliers de clients par instance.
 *
 * Sécurité :
 *  1. allowRequest  : seules les origines de ALLOWED_ORIGINS peuvent ouvrir un socket
 *  2. rate limiting par IP (local à l'instance, MAX_CONN_PER_IP)
 *  3. event "admin" protégé par ADMIN_KEY (voir handlers/adminHandler.js)
 *  4. routes de debug protégées par l'en-tête x-debug-key
 */

const express = require("express");
const http = require("http");
const { monitorEventLoopDelay } = require("perf_hooks");
const { Server } = require("socket.io");
const { createAdapter } = require("@socket.io/redis-adapter");
const Redis = require("ioredis");

const { PORT, ALLOWED_ORIGINS, ADMIN_KEY, DEBUG_KEY } = require("./config");
const store = require("./store");
const { log } = require("./utils/logger");
const safeEqual = require("./utils/safeEqual");

const { registerAdminHandler } = require("./handlers/adminHandler");
const { registerBidderHandler } = require("./handlers/bidderHandler");
const { registerRoomHandler } = require("./handlers/roomHandler");
const { registerMessageHandler } = require("./handlers/messageHandler");
const { registerDisconnectHandler } = require("./handlers/disconnectHandler");

const {
  registerFollowHandler,
  getFollowersInRoom,
} = require("./handlers/followHandler");

const {
  registerScreenHandler,
  getScreensInRoom,
} = require("./handlers/screenHandler");

// ─────────────────────────────────────────────────────────────
// CONFIG PERF
// ─────────────────────────────────────────────────────────────

const REDIS_URL = process.env.REDIS_URL || "redis://redis:6379";
const MAX_CONN = parseInt(process.env.MAX_CONN_PER_IP, 10) || 30;
const MAX_BUFFER = parseInt(process.env.MAX_HTTP_BUFFER, 10) || 1e6; // 1 Mo
const DEBUG_LOGS = ["1", "true"].includes(
    String(process.env.DEBUG_LOGS || "").toLowerCase(),
);

// Logs verbeux (connexion/déconnexion/transport) : coûteux avec des milliers
// de clients → activés uniquement avec DEBUG_LOGS=1
const dlog = DEBUG_LOGS ? log : () => {};

let shuttingDown = false;

// Mesure du lag de l'event loop (indicateur n°1 de saturation d'une instance)
const loopDelay = monitorEventLoopDelay({ resolution: 20 });
loopDelay.enable();

// ─────────────────────────────────────────────────────────────
// EXPRESS
// ─────────────────────────────────────────────────────────────

const app = express();
const server = http.createServer(app);

// Doit être > keepAlive de Traefik pour éviter les 502 sporadiques
server.keepAliveTimeout = 65_000;
server.headersTimeout = 66_000;

app.disable("x-powered-by");
app.use(express.json({ limit: "100kb" }));

function requireDebugKey(req, res, next) {
  const given = req.get("x-debug-key");
  if (!DEBUG_KEY || !given || !safeEqual(given, DEBUG_KEY)) {
    return res.status(404).json({ error: "Not found" });
  }
  next();
}

// ─────────────────────────────────────────────────────────────
// UTILITAIRES
// ─────────────────────────────────────────────────────────────

function getClientIp(headers, address) {
  const forwarded = headers["x-forwarded-for"];
  if (forwarded) return String(forwarded).split(",")[0].trim();
  return address || "unknown";
}

function isOriginAllowed(origin) {
  return typeof origin === "string" && ALLOWED_ORIGINS.includes(origin);
}

// ─────────────────────────────────────────────────────────────
// RATE LIMITING PAR IP (local à l'instance)
// ─────────────────────────────────────────────────────────────

const connPerIP = new Map();

setInterval(() => {
  let cleaned = 0;
  for (const [ip, count] of connPerIP.entries()) {
    if (count <= 0) {
      connPerIP.delete(ip);
      cleaned++;
    }
  }
  if (cleaned > 0) dlog(`[RATE LIMIT] Nettoyage : ${cleaned} entrées supprimées`);
}, 60_000);

// ─────────────────────────────────────────────────────────────
// HEALTH CHECK — léger (appelé toutes les 10s par Docker + Traefik)
// Retourne 503 pendant l'arrêt pour que Traefik retire l'instance.
// ─────────────────────────────────────────────────────────────

app.get("/", (_req, res) => {
  if (shuttingDown) return res.status(503).json({ status: "shutting_down" });

  res.json({
    status: "ok",
    instance: process.env.INSTANCE_ID || "unknown",
    uptime: process.uptime(),
    sockets: io.engine.clientsCount,
    connPerIP: connPerIP.size,
    eventLoopP99ms: Math.round(loopDelay.percentile(99) / 1e6),
    rssMB: Math.round(process.memoryUsage().rss / 1048576),
  });
});

// Stats détaillées (protégé) — store.size() fait un aller-retour Redis
app.get("/stats", requireDebugKey, async (_req, res) => {
  const lag = {
    meanMs: Math.round(loopDelay.mean / 1e6),
    p99Ms: Math.round(loopDelay.percentile(99) / 1e6),
    maxMs: Math.round(loopDelay.max / 1e6),
  };
  loopDelay.reset();

  res.json({
    instance: process.env.INSTANCE_ID || "unknown",
    localSockets: io.engine.clientsCount,
    storeSockets: await store.size(),
    connPerIP: connPerIP.size,
    eventLoop: lag,
    memory: process.memoryUsage(),
  });
});

app.get("/follow/:room", requireDebugKey, async (req, res) => {
  res.json({
    room: req.params.room,
    followers: await getFollowersInRoom(req.params.room),
  });
});

app.get("/screen/:room", requireDebugKey, async (req, res) => {
  res.json({
    room: req.params.room,
    screens: await getScreensInRoom(req.params.room),
  });
});

// ─────────────────────────────────────────────────────────────
// SOCKET.IO
// ─────────────────────────────────────────────────────────────

const io = new Server(server, {
  // Ping moins fréquent = moins de charge CPU/réseau avec des milliers de sockets
  pingInterval: 20000,
  pingTimeout: 25000,

  connectTimeout: 10000,

  // Payload max réduit (10 Mo → 1 Mo par défaut, réglable via MAX_HTTP_BUFFER)
  maxHttpBufferSize: MAX_BUFFER,

  // Compression désactivée : ~300 Ko de mémoire zlib + CPU par socket.
  // Les messages d'enchères sont petits, le gain est nul.
  perMessageDeflate: false,
  httpCompression: false,

  allowEIO3: true,

  // Le client décide : s'il force ["websocket"], le polling n'est jamais utilisé
  transports: ["polling", "websocket"],

  allowRequest: (req, callback) => {
    const origin = req.headers.origin;

    if (isOriginAllowed(origin)) {
      return callback(null, true);
    }

    const ip = getClientIp(req.headers, req.socket.remoteAddress);
    log(`[ORIGIN BLOQUÉE] origin=${origin || "(aucune)"} ip=${ip}`);

    return callback("Origin not allowed", false);
  },

  cors: {
    origin: ALLOWED_ORIGINS,
    methods: ["GET", "POST"],
    credentials: true,
  },
});

// ─────────────────────────────────────────────────────────────
// REDIS ADAPTER — propagation des events entre app1..appN
// ─────────────────────────────────────────────────────────────

const pubClient = new Redis(REDIS_URL, {
  enableAutoPipelining: true, // regroupe les PUBLISH simultanés en un seul envoi
  maxRetriesPerRequest: null,
});
const subClient = pubClient.duplicate();

pubClient.on("error", (err) =>
    log(`[REDIS ADAPTER] Erreur pubClient : ${err.message}`),
);
subClient.on("error", (err) =>
    log(`[REDIS ADAPTER] Erreur subClient : ${err.message}`),
);

io.adapter(createAdapter(pubClient, subClient));

log(`[REDIS ADAPTER] Adapter Socket.IO branché sur ${REDIS_URL}`);

// ─────────────────────────────────────────────────────────────
// MIDDLEWARE : refus pendant l'arrêt + rate limit + entrée store
// ─────────────────────────────────────────────────────────────

io.use(async (socket, next) => {
  if (shuttingDown) return next(new Error("Server shutting down"));

  const ip = getClientIp(socket.handshake.headers, socket.handshake.address);

  const count = connPerIP.get(ip) || 0;

  if (count >= MAX_CONN) {
    log(`[RATE LIMIT] IP bloquée : ${ip} (${count} connexions)`);
    return next(new Error("Too many connections"));
  }

  connPerIP.set(ip, count + 1);

  let released = false;
  const release = () => {
    if (released) return;
    released = true;
    const n = (connPerIP.get(ip) || 1) - 1;
    n <= 0 ? connPerIP.delete(ip) : connPerIP.set(ip, n);
  };

  try {
    await store.set(socket.id, {
      pseudo: "unknown",
      room: null,
      isAdmin: false,
    });
  } catch (err) {
    release();
    log(`[STORE] Erreur création entrée ${socket.id} : ${err.message}`);
    return next(new Error("Server error"));
  }

  socket.on("disconnect", () => {
    release();
    if (!socket.data.connected) {
      store.delete(socket.id).catch(() => {});
    }
  });

  next();
});

// ─────────────────────────────────────────────────────────────
// SOCKET CONNECTION (synchrone : handlers enregistrés immédiatement)
// ─────────────────────────────────────────────────────────────

io.on("connection", (socket) => {
  socket.data.connected = true;

  dlog(`+ Connexion : ${socket.id} (${socket.conn.transport.name})`);

  if (DEBUG_LOGS) {
    socket.conn.on("upgrade", () => {
      dlog(`[UPGRADE] ${socket.id} -> ${socket.conn.transport.name}`);
    });

    socket.on("disconnect", (reason) => {
      dlog(`- Déconnexion: ${socket.id} (${reason})`);
    });
  }

  registerAdminHandler(io, socket);
  registerBidderHandler(io, socket);
  registerRoomHandler(io, socket);
  registerMessageHandler(io, socket);
  registerFollowHandler(io, socket);
  registerScreenHandler(io, socket);
  registerDisconnectHandler(io, socket);
});

// ─────────────────────────────────────────────────────────────
// START SERVER
// ─────────────────────────────────────────────────────────────

server.listen(PORT, () => {
  log(`Socket.IO server démarré sur port ${PORT}`);
  log(
      `Mode : PRODUCTION (clusterisé, instance=${process.env.INSTANCE_ID || "unknown"}, maxConnPerIP=${MAX_CONN}, debugLogs=${DEBUG_LOGS})`,
  );
  log(`Origines autorisées : ${ALLOWED_ORIGINS.join(", ")}`);
  if (!ADMIN_KEY) {
    log("[ADMIN] ATTENTION : ADMIN_KEY non défini — aucun admin ne pourra se connecter");
  }
  log(`Health : http://localhost:${PORT}/`);
});

// ─────────────────────────────────────────────────────────────
// GRACEFUL SHUTDOWN
// io.close() déconnecte les clients (ils se reconnectent sur une autre
// instance) puis ferme le serveur HTTP. server.close() seul attendrait
// indéfiniment les WebSockets ouverts jusqu'au SIGKILL.
// ─────────────────────────────────────────────────────────────

function shutdown(signal) {
  if (shuttingDown) return;
  shuttingDown = true;
  log(`${signal} reçu — arrêt propre`);

  // Filet de sécurité : stop_grace_period est de 30s
  const force = setTimeout(() => {
    log("[SHUTDOWN] Timeout — arrêt forcé");
    process.exit(1);
  }, 25_000);
  force.unref();

  io.close(async () => {
    try {
      await store.close();
      await pubClient.quit();
      await subClient.quit();
    } catch (err) {
      log(`[SHUTDOWN] Erreur fermeture Redis : ${err.message}`);
    }
    clearTimeout(force);
    process.exit(0);
  });
}

process.on("SIGTERM", () => shutdown("SIGTERM"));
process.on("SIGINT", () => shutdown("SIGINT"));

// ─────────────────────────────────────────────────────────────
// PROTECTION GLOBALE
// uncaughtException : exit(1) (état potentiellement corrompu)
// unhandledRejection : log seulement — un seul handler fautif ne doit pas
// couper des milliers de clients connectés à l'instance.
// ─────────────────────────────────────────────────────────────

process.on("uncaughtException", (err) => {
  log(`[FATAL] uncaughtException: ${err.message}`);
  log(err.stack || "");
  process.exit(1);
});

process.on("unhandledRejection", (reason) => {
  log(`[ERREUR] unhandledRejection: ${reason && reason.stack ? reason.stack : reason}`);
});
/**
 * Serveur Socket.IO — Auctav Live Sales
 * CLUSTERISÉ — Docker + Traefik + Redis adapter (app1..app4)
 *
 * Perf :
 *  - meta par socket en mémoire locale (socket.data.meta), aucun I/O Redis par event
 *  - index admin par room dans Redis (O(1))
 *  - perMessageDeflate désactivé, logs hot-path désactivés (DEBUG_LOGS=1 pour les voir)
 *
 * Continuité de vente :
 *  - autopilot : si le switcher admin se ferme, le serveur continue la vente
 *    (validation des enchères, timers, clôture des lots) — services/autopilot.js
 *
 * Sécurité :
 *  1. allowRequest : origines de ALLOWED_ORIGINS uniquement
 *  2. rate limiting par IP (local à l'instance)
 *  3. event "admin" protégé par ADMIN_KEY
 *  4. routes de debug protégées par x-debug-key
 */

const express = require("express");
const http = require("http");
const { Server } = require("socket.io");
const { createAdapter } = require("@socket.io/redis-adapter");

const { PORT, ALLOWED_ORIGINS, ADMIN_KEY, DEBUG_KEY } = require("./config");
const redis = require("./utils/redis");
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
const { startAutopilot } = require("./services/autopilot");

// ─────────────────────────────────────────────────────────────
// EXPRESS
// ─────────────────────────────────────────────────────────────

const app = express();
const server = http.createServer(app);

app.use(express.json());

function requireDebugKey(req, res, next) {
  const given = req.get("x-debug-key");
  if (!DEBUG_KEY || !given || !safeEqual(given, DEBUG_KEY)) {
    return res.status(404).json({ error: "Not found" });
  }
  next();
}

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
// Une salle de vente derrière un même NAT/wifi partage une IP : limite large.
// ─────────────────────────────────────────────────────────────

const connPerIP = new Map();
const MAX_CONN = parseInt(process.env.MAX_CONN_PER_IP, 10) || 30;

// ─────────────────────────────────────────────────────────────
// HEALTH CHECK (O(1), aucun appel Redis)
// ─────────────────────────────────────────────────────────────

app.get("/", (_req, res) => {
  res.json({
    status: "ok",
    instance: process.env.INSTANCE_ID || "unknown",
    uptime: process.uptime(),
    memory: process.memoryUsage(),
    sockets: io.engine.clientsCount, // sockets de CETTE instance
    connPerIP: connPerIP.size,
  });
});

app.get("/follow/:room", requireDebugKey, async (req, res) => {
  try {
    res.json({
      room: req.params.room,
      followers: await getFollowersInRoom(io, req.params.room),
    });
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

app.get("/screen/:room", requireDebugKey, async (req, res) => {
  try {
    res.json({
      room: req.params.room,
      screens: await getScreensInRoom(io, req.params.room),
    });
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

// ─────────────────────────────────────────────────────────────
// SOCKET.IO
// ─────────────────────────────────────────────────────────────

const io = new Server(server, {
  pingInterval: 10000,
  pingTimeout: 20000,
  connectTimeout: 10000,

  maxHttpBufferSize: 1e6, // 1Mo

  // Désactivé : zlib par connexion = CPU + ~300Ko RAM chacune.
  // Les messages sont petits ; Traefik peut compresser si besoin.
  perMessageDeflate: false,

  allowEIO3: true,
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
// REDIS ADAPTER
// ─────────────────────────────────────────────────────────────

const pubClient = redis.duplicate();
const subClient = redis.duplicate();

pubClient.on("error", (err) =>
    log(`[REDIS ADAPTER] Erreur pubClient : ${err.message}`),
);
subClient.on("error", (err) =>
    log(`[REDIS ADAPTER] Erreur subClient : ${err.message}`),
);

io.adapter(createAdapter(pubClient, subClient));

// ─────────────────────────────────────────────────────────────
// AUTOPILOT : démarre dès le boot (timers actifs même sans client connecté)
// ─────────────────────────────────────────────────────────────

startAutopilot(io);

// ─────────────────────────────────────────────────────────────
// MIDDLEWARE : rate limit IP + meta locale (synchrone)
// ─────────────────────────────────────────────────────────────

io.use((socket, next) => {
  const ip = getClientIp(socket.handshake.headers, socket.handshake.address);
  const count = connPerIP.get(ip) || 0;

  if (count >= MAX_CONN) {
    log(`[RATE LIMIT] IP bloquée : ${ip} (${count} connexions)`);
    return next(new Error("Too many connections"));
  }

  connPerIP.set(ip, count + 1);

  socket.once("disconnect", () => {
    const n = (connPerIP.get(ip) || 1) - 1;
    n <= 0 ? connPerIP.delete(ip) : connPerIP.set(ip, n);
  });

  // Source de vérité de l'état du socket (le socket vit sur UNE instance)
  socket.data.meta = {
    pseudo: "unknown",
    room: null,
    isAdmin: false,
  };

  next();
});

// ─────────────────────────────────────────────────────────────
// CONNECTION (handlers enregistrés de façon synchrone)
// ─────────────────────────────────────────────────────────────

io.on("connection", (socket) => {
  registerAdminHandler(io, socket);
  registerBidderHandler(io, socket);
  registerRoomHandler(io, socket);
  registerMessageHandler(io, socket); // → listeners autopilot
  registerFollowHandler(io, socket);
  registerScreenHandler(io, socket);
  registerDisconnectHandler(io, socket);
});

// ─────────────────────────────────────────────────────────────
// START
// ─────────────────────────────────────────────────────────────

server.listen(PORT, () => {
  log(`Socket.IO démarré port ${PORT} (instance=${process.env.INSTANCE_ID || "unknown"}, maxConn/IP=${MAX_CONN})`);
  log(`Origines autorisées : ${ALLOWED_ORIGINS.join(", ")}`);
  if (!ADMIN_KEY) {
    log("[ADMIN] ATTENTION : ADMIN_KEY non défini — aucun admin ne pourra se connecter");
  }
});

// ─────────────────────────────────────────────────────────────
// GRACEFUL SHUTDOWN
// io.close() déconnecte les clients → les disconnectHandler libèrent
// l'index admin et notifient les salles, puis on ferme Redis.
// ─────────────────────────────────────────────────────────────

let shuttingDown = false;

function shutdown(signal) {
  if (shuttingDown) return;
  shuttingDown = true;
  log(`${signal} reçu — arrêt propre`);

  setTimeout(() => process.exit(0), 10000).unref();

  io.close(async () => {
    try {
      await new Promise((r) => setTimeout(r, 200)); // laisse partir les derniers commandes
      await pubClient.quit();
      await subClient.quit();
      await redis.quit();
    } catch (err) {
      log(`[SHUTDOWN] Erreur fermeture Redis : ${err.message}`);
    }
    process.exit(0);
  });
}

process.on("SIGTERM", () => shutdown("SIGTERM"));
process.on("SIGINT", () => shutdown("SIGINT"));

process.on("uncaughtException", (err) => {
  log(`[FATAL] uncaughtException: ${err.message}`);
  log(err.stack || "");
  process.exit(1);
});

process.on("unhandledRejection", (reason) => {
  log(`[FATAL] unhandledRejection: ${reason}`);
  process.exit(1);
});
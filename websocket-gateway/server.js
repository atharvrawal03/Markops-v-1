"use strict";

const WebSocket = require("ws");
const Redis     = require("ioredis");
const http      = require("http");

const REDIS_URL             = process.env.REDIS_URL  || "redis://redis:6379";
const WS_PORT               = parseInt(process.env.WS_PORT || "8080", 10);
const LOG_LEVEL             = process.env.LOG_LEVEL  || "info";
const HEARTBEAT_INTERVAL_MS = 30_000;

function log(level, message, meta = {}) {
  if (LOG_LEVEL === "debug" || level !== "debug") {
    const ts      = new Date().toISOString();
    const metaStr = Object.keys(meta).length ? " " + JSON.stringify(meta) : "";
    console.log(`[${ts}] ${level.toUpperCase()} | ${message}${metaStr}`);
  }
}

const metrics = {
  connections:       0,
  messagesBroadcast: 0,
  startTime:         Date.now(),
  redisReconnects:   0,
};

setInterval(() => log("debug", "Metrics", metrics), 30_000);

const redisOpts = {
  retryStrategy(times) {
    const delay = Math.min(times * 200, 5_000);
    log("warn", `Redis reconnect attempt ${times} in ${delay}ms`);
    return delay;
  },
  enableReadyCheck:     true,
  maxRetriesPerRequest: null,
};

const redisSub = new Redis(REDIS_URL, redisOpts);

// FIX BUG 7: subscribe inside `ready` so the subscription is re-issued
// on every reconnect, not only at process start.
redisSub.on("ready", () => {
  log("info", "Redis ready — (re-)subscribing to ticker:updates");
  metrics.redisReconnects++;
  redisSub.subscribe("ticker:updates", (err) => {
    if (err) {
      log("error", "Subscribe failed", { error: err.message });
    } else {
      log("info", "Subscribed to ticker:updates");
    }
  });
});

redisSub.on("error", (err) => {
  log("error", "Redis sub error", { error: err.message });
});

const server = http.createServer((req, res) => {
  res.setHeader("Content-Type", "application/json");
  res.setHeader("Access-Control-Allow-Origin", "*");
  if (req.url === "/health") {
    res.writeHead(200);
    res.end(JSON.stringify({
      status:          "healthy",
      service:         "websocket-gateway",
      connections:     metrics.connections,
      uptimeSec:       Math.floor((Date.now() - metrics.startTime) / 1000),
      redisReconnects: Math.max(0, metrics.redisReconnects - 1),
    }));
    return;
  }
  if (req.url === "/metrics") {
    res.writeHead(200);
    res.end(JSON.stringify({
      connections:       metrics.connections,
      messagesBroadcast: metrics.messagesBroadcast,
      uptimeSec:         Math.floor((Date.now() - metrics.startTime) / 1000),
    }));
    return;
  }
  res.writeHead(404);
  res.end(JSON.stringify({ error: "Not found" }));
});

const wss = new WebSocket.Server({ server, perMessageDeflate: false });

function heartbeat() { this.isAlive = true; }

wss.on("connection", (ws, req) => {
  ws.isAlive = true;
  ws.on("pong", heartbeat);
  metrics.connections++;
  log("info", "Client connected", { ip: req.socket.remoteAddress, total: metrics.connections });
  ws.on("close", () => {
    metrics.connections--;
    log("info", "Client disconnected", { total: metrics.connections });
  });
  ws.on("error", (err) => log("error", "WebSocket error", { error: err.message }));
});

const heartbeatInterval = setInterval(() => {
  wss.clients.forEach((ws) => {
    if (!ws.isAlive) { ws.terminate(); metrics.connections = Math.max(0, metrics.connections - 1); return; }
    ws.isAlive = false;
    ws.ping();
  });
}, HEARTBEAT_INTERVAL_MS);

redisSub.on("message", (_channel, message) => {
  if (wss.clients.size === 0) return;
  wss.clients.forEach((client) => {
    if (client.readyState === WebSocket.OPEN) {
      client.send(message, (err) => {
        if (err) log("error", "Send error", { error: err.message });
      });
    }
  });
  metrics.messagesBroadcast++;
});

function shutdown(signal) {
  log("info", `Received ${signal}, shutting down...`);
  clearInterval(heartbeatInterval);
  wss.clients.forEach((c) => c.close(1001, "Server shutting down"));
  server.close(() => log("info", "HTTP server closed"));
  wss.close(()    => log("info", "WebSocket server closed"));
  redisSub.disconnect();
  setTimeout(() => { log("info", "Shutdown complete"); process.exit(0); }, 1_000);
}

process.on("SIGTERM", () => shutdown("SIGTERM"));
process.on("SIGINT",  () => shutdown("SIGINT"));

server.listen(WS_PORT, () => {
  log("info", `WebSocket Gateway running on port ${WS_PORT}`, {
    redis: REDIS_URL, nodeVersion: process.version, pid: process.pid,
  });
});

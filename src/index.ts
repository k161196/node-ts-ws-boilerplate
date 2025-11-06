import "dotenv";
import express from "express";
import { createServer } from "http";
import { WebSocketServer } from "ws";
import { v4 as uuidv4 } from "uuid";
import jwt from "jsonwebtoken";
import url from "url";

const app = express();
const server = createServer(app);

const { NODE_ENV, JWT_SECRET = "dev_secret_change_me" } = process.env;

console.log("envirement", NODE_ENV);

app.use(express.json());
app.use(express.static("public"));

const PORT = process.env.PORT || 3000;

// ... HTML template code from above ...

const wss = new WebSocketServer({ server });

// Keep maps for sticky sessions
// wsid -> ws
const wsidToSocket = new Map();
// ws -> wsid
const socketToWsid = new WeakMap();

wss.on("connection", function connection(ws, req) {
  console.log("New client incoming");

  ws.isAlive = true;
  ws.on("pong", () => {
    console.log("pong")
    ws.isAlive = true;
  });

  // Parse query params for token + wsid
  // e.g. ws://host?token=...&wsid=...
  const { query } = url.parse(req.url, true);
  const token = query?.token;
  let clientWsid = query?.wsid;

  // 1) Verify JWT
  try {
    if (!token) throw new Error("Missing token");
    const payload = jwt.verify(token, JWT_SECRET, { issuer: "ws-chat-demo" });
    ws.user = { id: payload.sub, role: payload.role }; // attach decoded user
  } catch (err) {
    ws.close(4001, "Unauthorized"); // custom close code
    return;
  }

  // 2) Ensure/assign sticky wsid
  if (
    !clientWsid ||
    typeof clientWsid !== "string" ||
    clientWsid.length > 100
  ) {
    clientWsid = uuidv4();
  }

  // If an old connection with same wsid exists, close it (sticky takeover)
  const existing = wsidToSocket.get(clientWsid);
  if (existing && existing !== ws) {
    try {
      existing.close(4002, "Replaced by new connection");
    } catch {}
  }

  // Register this socket
  wsidToSocket.set(clientWsid, ws);
  socketToWsid.set(ws, clientWsid);

  console.log("New client connected", {
    user: ws.user?.id,
    wsid: clientWsid,
    ip: req.socket.remoteAddress,
  });

  // Let client know its wsid (so it can persist it)
  ws.send(JSON.stringify({ type: "welcome", wsid: clientWsid, user: ws.user }));

  // --- Message handling ---
  ws.on("message", (data) => {
    const text = data.toString();
    console.log("Received:", { wsid: clientWsid, user: ws.user?.id, text });

    // Echo back tagged with wsid (you can broadcast or route here)
    ws.send(JSON.stringify({ type: "echo", wsid: clientWsid, text }));
  });

  ws.on("close", (code, reason) => {
    const thisId = socketToWsid.get(ws);
    const current = wsidToSocket.get(thisId);
    if (current === ws) wsidToSocket.delete(thisId);
    console.log("Client disconnected", {
      wsid: thisId,
      code,
      reason: reason?.toString(),
    });
  });

  ws.on("error", (err) => {
    console.error("WS error:", err);
  });
});

// Heartbeat to kill dead connections
const interval = setInterval(() => {
  wss.clients.forEach((ws) => {
    if (ws.isAlive === false) {
      const id = socketToWsid.get(ws);
      wsidToSocket.delete(id);
      return ws.terminate();
    }
    ws.isAlive = false;
    ws.ping();
  });
}, 30000);

wss.on("close", () => clearInterval(interval));

app.post("/auth/login", (req, res) => {
  const { username = "guest" } = req.body || {};
  const token = jwt.sign({ sub: username, role: "user" }, JWT_SECRET, {
    expiresIn: "2h",
    issuer: "ws-chat-demo",
  });
  res.json({ token });
});

app.get("/", (req, res) => {
  res.send("<h1>Hello world</h1>");
});

server.listen(PORT, () => {
  console.log(`Server running on http://localhost:${PORT}`);
});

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
const rooms = new Map(); // roomId -> Set<ws>
function validRoomId(id) {
  return typeof id === "string" && /^[a-zA-Z0-9_-]{1,64}$/.test(id);
}
// Track which room a socket is in
const socketToRoom = new WeakMap();

function joinRoom(ws, roomId) {
  if (!validRoomId(roomId)) {
    ws.send(JSON.stringify({ type: "error", error: "Invalid room id" }));
    return;
  }
  // Leave previous
  const oldRoom = socketToRoom.get(ws);
  if (oldRoom && rooms.has(oldRoom)) {
    rooms.get(oldRoom).delete(ws);
  }
  // Ensure room exists
  if (!rooms.has(roomId)) rooms.set(roomId, new Set());
  rooms.get(roomId).add(ws);
  socketToRoom.set(ws, roomId);
  ws.send(JSON.stringify({ type: "joined", room: roomId }));
}

function broadcastToRoom(roomId, payload, exceptWs = null) {
  const members = rooms.get(roomId);
  if (!members) return;
  for (const client of members) {
    if (client.readyState === client.OPEN && client !== exceptWs) {
      client.send(JSON.stringify(payload));
    }
  }
}

wss.on("connection", function connection(ws, req) {
  console.log("New client incoming");

  ws.isAlive = true;
  ws.on("pong", () => {
    console.log("pong");
    ws.isAlive = true;
  });

  // Parse query params for token + wsid
  // e.g. ws://host?token=...&wsid=...
  const { query } = url.parse(req.url, true);
  const token = query?.token;
  let clientWsid = query?.wsid;
  const initialRoom = query?.room;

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
  // Join initial room if provided
  if (initialRoom) joinRoom(ws, initialRoom);

  console.log("New client connected", {
    user: ws.user?.id,
    wsid: clientWsid,
    ip: req.socket.remoteAddress,
    room: socketToRoom.get(ws) || null,
  });

  // Let client know its wsid (so it can persist it)
  ws.send(JSON.stringify({ type: "welcome", wsid: clientWsid, user: ws.user }));

  // --- Message handling ---
  ws.on("message", (data) => {
    let msg;
    try {
      msg = JSON.parse(data.toString());
    } catch {
      msg = { type: "text", text: data.toString() };
    }

    const wsid = socketToWsid.get(ws);
    const roomId = socketToRoom.get(ws);

    // Commands
    if (msg.type === "join" && msg.room) {
      joinRoom(ws, msg.room);
      return;
    }
    if (msg.type === "leave") {
      const r = socketToRoom.get(ws);
      if (r && rooms.has(r)) rooms.get(r).delete(ws);
      socketToRoom.delete(ws);
      ws.send(JSON.stringify({ type: "left" }));
      return;
    }

    // Chat message (scoped to room if in one; else echo to sender)
    const payload = {
      type: "chat",
      wsid,
      user: ws.user?.id,
      room: roomId || null,
      text: msg.text ?? (typeof msg === "string" ? msg : (msg?.message ?? "")),
      ts: Date.now(),
    };

    if (roomId) {
      // broadcast within the room
      broadcastToRoom(roomId, payload);
    } else {
      // not in a room: just echo back
      ws.send(JSON.stringify(payload));
    }
  });

  ws.on("close", (code, reason) => {
    const id = socketToWsid.get(ws);
    const roomId = socketToRoom.get(ws);
    if (wsidToSocket.get(id) === ws) wsidToSocket.delete(id);
    if (roomId && rooms.has(roomId)) rooms.get(roomId).delete(ws);
    socketToRoom.delete(ws);
    console.log("Client disconnected", {
      wsid: id,
      code,
      reason: reason?.toString(),
    });
  });

  ws.on("error", (err) => {
    console.error("WS error:", err);
  });
});

// Heartbeat to kill dead connections
// Heartbeat
const interval = setInterval(() => {
  wss.clients.forEach((ws) => {
    if (ws.isAlive === false) {
      const id = socketToWsid.get(ws);
      const roomId = socketToRoom.get(ws);
      if (roomId && rooms.has(roomId)) rooms.get(roomId).delete(ws);
      wsidToSocket.delete(id);
      return ws.terminate();
    }
    ws.isAlive = false;
    ws.ping();
  });
}, 30000);

wss.on('close', () => clearInterval(interval));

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

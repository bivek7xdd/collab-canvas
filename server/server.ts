import { WebSocketServer, WebSocket } from "ws";
import { v4 as uuidv4 } from "uuid";
import http from "http";

// 1. TYPESCRIPT INTERFACES (The Data Contract)
// What the client sends to the server
type ClientMessage =
  | { type: "draw"; x: number; y: number; color: string }
  | { type: "clear" };

// What the server pushes to the client
type ServerMessage =
  | { type: "init"; clientId: string; history: DrawEvent[] }
  | { type: "draw"; clientId: string; x: number; y: number; color: string }
  | { type: "clear"; clientId: string }
  | { type: "user_joined"; clientId: string };

interface DrawEvent {
  x: number;
  y: number;
  color: string;
}

// 2. IN-MEMORY STATE (The "Rooms")
//  We store connections in RAM for now.
interface Room {
  // Map is faster than Array for lookups and deletions
  clients: Map<string, WebSocket>;
  history: DrawEvent[]; // To sync new users who join late
}

const rooms = new Map<string, Room>();
const MAX_HISTORY = 100; // Don't let memory grow infinitely

// 3. THE WEBSOCKET SERVER
// We wrap it in an HTTP server so we can extract the roomId from the URL
const server = http.createServer();
const wss = new WebSocketServer({ server });

wss.on("connection", (ws: WebSocket, req) => {
  // Client connects to: ws://localhost:8080?roomId=room_123
  const url = new URL(req.url || "", `http://${req.headers.host}`);
  const roomId = url.searchParams.get("roomId") || "default_room";
  const clientId = uuidv4();

  console.log(`[+] Client ${clientId} connected to ${roomId}`);

  // 1. Initialize the room if it doesn't exist
  if (!rooms.has(roomId)) {
    rooms.set(roomId, { clients: new Map(), history: [] });
  }
  const room = rooms.get(roomId)!;

  // 2. Add client to the room's memory Map
  room.clients.set(clientId, ws);

  // 3. PUSH INITIAL STATE (State Synchronization)
  // Before they get live updates, they need to see what was already drawn
  const initMsg: ServerMessage = {
    type: "init",
    clientId,
    history: room.history,
  };
  ws.send(JSON.stringify(initMsg));

  // 4. BROADCAST "USER JOINED" TO OTHERS
  broadcast(roomId, clientId, { type: "user_joined", clientId });

  // 4. LISTEN FOR INCOMING MESSAGES
  ws.on("message", (data) => {
    try {
      const message: ClientMessage = JSON.parse(data.toString());

      if (message.type === "draw") {
        // Save to history for future joiners
        room.history.push({ x: message.x, y: message.y, color: message.color });
        if (room.history.length > MAX_HISTORY) room.history.shift();

        // THE ACTUAL "PUSH": Broadcast to everyone else in the room
        broadcast(roomId, clientId, {
          type: "draw",
          clientId,
          x: message.x,
          y: message.y,
          color: message.color,
        });
      } else if (message.type === "clear") {
        room.history = [];
        broadcast(roomId, clientId, { type: "clear", clientId });
      }
    } catch (err) {
      console.error("Invalid JSON received");
    }
  });

  // 5. HANDLE DISCONNECTS (Crucial for Barebone)
  ws.on("close", () => {
    console.log(`[-] Client ${clientId} disconnected`);
    // Remove from memory to prevent memory leaks!
    room.clients.delete(clientId);

    // If room is empty, delete it from memory
    if (room.clients.size === 0) {
      rooms.delete(roomId);
    }
  });
});

// 6. THE BROADCAST FUNCTION (The Core Push Logic)
function broadcast(roomId: string, senderId: string, message: ServerMessage) {
  const room = rooms.get(roomId);
  if (!room) return;

  const payload = JSON.stringify(message);

  // Loop through every connection in the room
  room.clients.forEach((clientWs, clientId) => {
    // BAREBONE CONCEPT 1: Don't push the message back to the sender
    if (clientId === senderId) return;

    // BAREBONE CONCEPT 2: Check if connection is actually open!
    // If a user's internet dropped, the socket might be closing.
    // If you try to push to a closing socket, the server crashes.
    if (clientWs.readyState === WebSocket.OPEN) {
      clientWs.send(payload);
    }
  });
}

const PORT = 8080;
server.listen(PORT, () => {
  console.log(`WebSocket server running on ws://localhost:${PORT}`);
});

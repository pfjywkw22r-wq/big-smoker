// BIG SMOKE — hardened development WebSocket relay
// Still a relay prototype: production requires identity/auth, authoritative gameplay,
// persistent storage, moderation, TLS hosting, monitoring and load/security testing.
const WebSocket = require("ws");
const PORT = Number(process.env.PORT || 8080);
const MAX_PLAYERS = 64;
const MAX_COORD = 10000;
const MOVE_INTERVAL_MS = 80;
const MAX_SPEED_UNITS_PER_SEC = 95;
const CHAT_INTERVAL_MS = 900;
const MAX_CHAT_LENGTH = 120;
const MAX_ROOM_SIZE = 8;
const rooms = new Map();
const friendRequests = new Map();
const factions = new Map(); // in-memory prototype; database persistence is a later deployment step
const playerFaction = new Map();
const MAX_MESSAGES_PER_SECOND = 30;
const allowedOrigins = (process.env.ALLOWED_ORIGINS || "")
  .split(",").map(s => s.trim()).filter(Boolean);
const wss = new WebSocket.Server({
  port: PORT,
  maxPayload: 2048,
  perMessageDeflate: false,
  verifyClient: ({ origin }, done) => {
    // If ALLOWED_ORIGINS is configured, reject browser origins not on the list.
    if (allowedOrigins.length && !allowedOrigins.includes(origin || "")) {
      done(false, 403, "Origin not allowed");
      return;
    }
    done(true);
  }
});
const players = new Map();
let nextId = 1;
function send(ws, data) {
  if (ws.readyState === WebSocket.OPEN) ws.send(JSON.stringify(data));
}
function broadcast(data, exceptId = null) {
  for (const [id, p] of players) if (id !== exceptId) send(p.ws, data);
}
function validPosition(p) {
  return p && typeof p === "object" &&
    [p.x, p.y, p.z].every(v => typeof v === "number" && Number.isFinite(v)) &&
    Math.abs(p.x) <= MAX_COORD && Math.abs(p.z) <= MAX_COORD && Math.abs(p.y) <= 1000;
}
function leaveRoom(id, record) {
  if (!record.room) return;
  const roomId=record.room, room=rooms.get(roomId);
  if(room){ room.delete(id); for(const member of room) if(players.has(member)) send(players.get(member).ws,{type:"room_member_left",id,room:roomId}); if(!room.size) rooms.delete(roomId); }
  record.room=null;
}
function cleanChat(value) {
  return String(value ?? "").replace(/[<>\u0000-\u001f\u007f]/g, " ")
    .replace(/\s+/g, " ").trim().slice(0, MAX_CHAT_LENGTH);
}
wss.on("connection", ws => {
  if (players.size >= MAX_PLAYERS) { ws.close(1013, "Server full"); return; }
  const id = `p${nextId++}`;
  const record = { ws, x: 0, y: 0, z: 0, lastMove: 0, lastChat: 0, messageWindow: Date.now(), messageCount: 0, alive: true, room: null, friends: new Set() };
  players.set(id, record);
  const snapshot = [...players.entries()].filter(([otherId]) => otherId !== id)
    .map(([otherId, p]) => ({ id: otherId, payload: { x: p.x, y: p.y, z: p.z } }));
  send(ws, { type: "welcome", id, serverVersion: "1.9-dev-relay", players: snapshot });
  broadcast({ type: "player_joined", id }, id);

  ws.on("message", raw => {
    let data;
    try { data = JSON.parse(raw.toString()); } catch { return; }
    if (!data || typeof data.type !== "string" || !["move", "chat", "friend_request", "friend_accept", "room_create", "room_join", "room_leave", "room_invite", "room_invite_accept", "room_message", "profile", "faction_create", "faction_join", "faction_leave", "faction_list", "faction_chat"].includes(data.type)) return;
    const now = Date.now();
    if (now - record.messageWindow >= 1000) { record.messageWindow = now; record.messageCount = 0; }
    record.messageCount++;
    if (record.messageCount > MAX_MESSAGES_PER_SECOND) { ws.close(1008, "Message rate exceeded"); return; }
    if (data.type === "move") {
      const q = data.payload;
      if (!validPosition(q) || now - record.lastMove < MOVE_INTERVAL_MS) return;
      const elapsed = record.lastMove ? Math.max(0.08, (now - record.lastMove) / 1000) : 1;
      const distance = Math.hypot(q.x - record.x, q.y - record.y, q.z - record.z);
      // Prevent gross teleporting; this is a basic relay guard, not authoritative anti-cheat.
      if (record.lastMove && distance > MAX_SPEED_UNITS_PER_SEC * elapsed + 12) return;
      record.lastMove = now;
      record.x = q.x; record.y = q.y; record.z = q.z;
      broadcast({ type: "move", id, payload: { x: q.x, y: q.y, z: q.z } }, id);
    } else if (data.type === "move") {
      // handled above
    } else if (data.type === "chat") {
      if (now - record.lastChat < CHAT_INTERVAL_MS) return;
      record.lastChat = now;
      const rawText = data.payload && data.payload.text;
      if (typeof rawText !== "string") return;
      const text = cleanChat(rawText);
      if (text) broadcast({ type: "chat", id, payload: { text } });
    } else if (data.type === "profile") {
      const name = cleanChat(data.payload && data.payload.name).slice(0, 20) || id;
      record.name = name;
      broadcast({ type: "profile", id, payload: { name } });
      send(ws, { type: "profile_ok", id, payload: { name } });
    } else if (data.type === "friend_request") {
      const target = String(data.payload && data.payload.to || '');
      if (target === id || !players.has(target)) { send(ws,{type:'notice',message:'لوبغاړی آنلاین نه دی.'}); return; }
      send(players.get(target).ws,{type:'friend_request',id,payload:{name:record.name||id}});
      send(ws,{type:'notice',message:'د ملګرتیا غوښتنه ولېږل شوه.'});
    } else if (data.type === "friend_accept") {
      const target = String(data.payload && data.payload.from || '');
      if (!players.has(target)) return;
      record.friends.add(target); players.get(target).friends.add(id);
      send(ws,{type:'friend_added',id:target}); send(players.get(target).ws,{type:'friend_added',id});
    } else if (data.type === "room_create") {
      if (record.room) leaveRoom(id, record);
      const roomId = 'R' + Math.random().toString(36).slice(2,8).toUpperCase();
      rooms.set(roomId,new Set([id])); record.room=roomId;
      send(ws,{type:'room_created',room:roomId,members:[id]});
    } else if (data.type === "room_join" || data.type === "room_invite_accept") {
      const roomId=String(data.payload && data.payload.room || '').slice(0,12), room=rooms.get(roomId);
      if (!room || room.size>=MAX_ROOM_SIZE) { send(ws,{type:'notice',message:'کوټه نشته یا ډکه ده.'}); return; }
      if (record.room) leaveRoom(id,record);
      room.add(id); record.room=roomId;
      for (const member of room) if(member!==id && players.has(member)) send(players.get(member).ws,{type:'room_member_joined',id,room:roomId});
      send(ws,{type:'room_joined',room:roomId,members:[...room]});
    } else if (data.type === "room_invite") {
      const target=String(data.payload && data.payload.to || ''), room=record.room && rooms.get(record.room);
      if(!room){send(ws,{type:'notice',message:'لومړی خپله کوټه جوړه کړه یا هغې ته ننوځه.'});return;}
      if(!players.has(target) || target===id){send(ws,{type:'notice',message:'دا ملګری آنلاین نه دی.'});return;}
      send(players.get(target).ws,{type:'room_invite',id,room:record.room,payload:{name:record.name||id}});
      send(ws,{type:'notice',message:'د کوټې بلنه ولېږل شوه.'});
    } else if (data.type === "room_leave") {
      leaveRoom(id,record); send(ws,{type:'room_left'});
    } else if (data.type === "faction_create") {
      const name = cleanChat(data.payload && data.payload.name).slice(0, 24);
      if (!name) { send(ws,{type:"notice",message:"د مافیا ډلې نوم ولیکه."}); return; }
      if (playerFaction.has(id)) { send(ws,{type:"notice",message:"ته لا له یوې ډلې سره تړلی یې؛ لومړی ترې ووځه."}); return; }
      if ([...factions.values()].some(f => f.name.toLowerCase() === name.toLowerCase())) { send(ws,{type:"notice",message:"دا نوم مخکې کارول شوی."}); return; }
      const code = "M" + Math.random().toString(36).slice(2,7).toUpperCase();
      factions.set(code,{name,leader:id,members:new Set([id])}); playerFaction.set(id,code);
      send(ws,{type:"faction_created",faction:{code,name,leader:id,members:[id]}});
      broadcast({type:"faction_update",faction:{code,name,members:1}});
    } else if (data.type === "faction_join") {
      const code=String(data.payload && data.payload.code || "").trim().toUpperCase(), f=factions.get(code);
      if (!f) { send(ws,{type:"notice",message:"د مافیا ډلې کوډ ناسم دی."}); return; }
      if (playerFaction.has(id)) { send(ws,{type:"notice",message:"لومړی له خپلې اوسنۍ ډلې ووځه."}); return; }
      f.members.add(id); playerFaction.set(id,code);
      send(ws,{type:"faction_joined",faction:{code,name:f.name,leader:f.leader,members:[...f.members]}});
      for (const member of f.members) if(member!==id && players.has(member)) send(players.get(member).ws,{type:"faction_member_joined",id,payload:{name:record.name||id}});
      broadcast({type:"faction_update",faction:{code,name:f.name,members:f.members.size}});
    } else if (data.type === "faction_leave") {
      const code=playerFaction.get(id), f=code && factions.get(code);
      if (f) { f.members.delete(id); playerFaction.delete(id); for(const member of f.members) if(players.has(member)) send(players.get(member).ws,{type:"faction_member_left",id,payload:{code}}); if(!f.members.size) factions.delete(code); else if(f.leader===id) f.leader=f.members.values().next().value; }
      send(ws,{type:"faction_left"});
    } else if (data.type === "faction_list") {
      send(ws,{type:"faction_list",factions:[...factions.entries()].map(([code,f])=>({code,name:f.name,leader:f.leader,members:f.members.size}))});
    } else if (data.type === "faction_chat") {
      const code=playerFaction.get(id), f=code && factions.get(code), text=cleanChat(data.payload && data.payload.text);
      if (!f || !text || now-record.lastChat<CHAT_INTERVAL_MS) return;
      record.lastChat=now;
      for(const member of f.members) if(players.has(member)) send(players.get(member).ws,{type:"faction_chat",id,payload:{name:record.name||id,text}});
    } else if (data.type === "room_message") {
      const room=record.room && rooms.get(record.room), text=cleanChat(data.payload && data.payload.text);
      if (room && text && now-record.lastChat>=CHAT_INTERVAL_MS) {
        record.lastChat=now; for(const member of room) if(member!==id && players.has(member)) send(players.get(member).ws,{type:'room_message',id,payload:{text}});
      }
    }
  });
  ws.on("pong", () => { record.alive = true; });
  const cleanup = () => {
    if (!players.has(id)) return;
    leaveRoom(id, record);
    const factionCode=playerFaction.get(id), faction=factionCode && factions.get(factionCode);
    if(faction){faction.members.delete(id);playerFaction.delete(id);if(!faction.members.size)factions.delete(factionCode);else if(faction.leader===id)faction.leader=faction.members.values().next().value;}
    players.delete(id);
    broadcast({ type: "player_left", id });
  };
  ws.on("close", cleanup);
  ws.on("error", cleanup);
});
const heartbeat = setInterval(() => {
  for (const [id, p] of players) {
    if (!p.alive) {
      try { p.ws.terminate(); } catch {}
      players.delete(id);
      broadcast({ type: "player_left", id });
      continue;
    }
    p.alive = false;
    try { p.ws.ping(); } catch { p.ws.terminate(); }
  }
}, 30000);
wss.on("close", () => clearInterval(heartbeat));
process.on("SIGINT", () => { clearInterval(heartbeat); wss.close(() => process.exit(0)); });
process.on("SIGTERM", () => { clearInterval(heartbeat); wss.close(() => process.exit(0)); });
console.log(`BIG SMOKE relay listening on port ${PORT}`);

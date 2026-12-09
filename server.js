const express = require("express");
const http = require("http");
const WebSocket = require("ws");
const fs = require("fs");
const path = require("path");
const crypto = require("crypto");

const app = express();
const server = http.createServer(app);
const wss = new WebSocket.Server({ server });
const PORT = process.env.PORT || 3000;
const DATA_FILE = path.join(__dirname, "data.json");
const rooms = new Map();
const sockets = new Map();

let database = { leaderboard: {}, history: [] };
try {
  if (fs.existsSync(DATA_FILE)) database = { ...database, ...JSON.parse(fs.readFileSync(DATA_FILE, "utf8")) };
} catch (e) { console.error("Не удалось прочитать data.json:", e.message); }

function saveDatabase() {
  const temp = DATA_FILE + ".tmp";
  fs.writeFileSync(temp, JSON.stringify(database, null, 2), "utf8");
  fs.renameSync(temp, DATA_FILE);
}
function cleanName(value) {
  return String(value || "Игрок").replace(/[<>]/g, "").trim().slice(0, 18) || "Игрок";
}
function makeCode() {
  const alphabet = "ABCDEFGHJKLMNPQRSTUVWXYZ23456789";
  let code = "";
  do {
    code = Array.from({ length: 6 }, () => alphabet[Math.floor(Math.random() * alphabet.length)]).join("");
  } while (rooms.has(code));
  return code;
}
function send(ws, payload) {
  if (ws.readyState === WebSocket.OPEN) ws.send(JSON.stringify(payload));
}
function getRoomFor(ws) {
  const info = sockets.get(ws);
  return info && rooms.get(info.code);
}
function broadcast(room) {
  for (const [ws, info] of sockets.entries()) {
    if (info.code === room.code) send(ws, { type: "state", state: publicState(room, info.playerId) });
  }
}
function publicState(room, playerId) {
  const revealed = room.phase === "result" || room.phase === "finished";
  return {
    code: room.code,
    phase: room.phase,
    round: room.round,
    players: room.players.map(p => ({
      id: p.id, name: p.name, score: p.score, connected: p.connected,
      choice: revealed ? p.choice : null,
      hasChosen: !!p.choice
    })),
    myPlayerId: playerId,
    myChoice: (room.players.find(p => p.id === playerId) || {}).choice || null,
    result: room.lastResult,
    rematchVotes: room.rematchVotes.length
  };
}
function announce(room, message) {
  for (const [ws, info] of sockets.entries()) if (info.code === room.code) send(ws, { type: "notice", message });
}
function evaluateRound(room) {
  const choices = room.players.map(p => p.choice);
  const unique = [...new Set(choices)];
  let winners = [];
  let reason = "";
  if (unique.length === 1 || unique.length === 3) {
    reason = unique.length === 1 ? "Все выбрали одинаково" : "Все три варианта — ничья";
  } else {
    const a = unique[0], b = unique[1];
    const beats = { rock: "scissors", scissors: "paper", paper: "rock" };
    const winningChoice = beats[a] === b ? a : b;
    winners = room.players.filter(p => p.choice === winningChoice);
    reason = winners.length > 1 ? "Победила пара" : "Победитель раунда";
    winners.forEach(p => p.score++);
  }
  room.lastResult = {
    winners: winners.map(p => ({ id: p.id, name: p.name })),
    winnerIds: winners.map(p => p.id),
    reason,
    choices: room.players.map(p => ({ id: p.id, name: p.name, choice: p.choice }))
  };
  room.phase = "result";

  const matchWinners = room.players.filter(p => p.score >= 3);
  if (matchWinners.length) {
    room.phase = "finished";
    const record = {
      id: crypto.randomUUID(),
      date: new Date().toISOString(),
      room: room.code,
      players: room.players.map(p => ({ id: p.id, name: p.name, score: p.score })),
      winners: matchWinners.map(p => p.name)
    };
    database.history.unshift(record);
    database.history = database.history.slice(0, 100);
    for (const p of room.players) {
      const row = database.leaderboard[p.id] || { id: p.id, name: p.name, matches: 0, wins: 0, roundWins: 0 };
      row.name = p.name;
      row.matches += 1;
      if (matchWinners.some(w => w.id === p.id)) row.wins += 1;
      row.roundWins += p.score;
      database.leaderboard[p.id] = row;
    }
    saveDatabase();
  }
}
function startNextRound(room) {
  room.round++;
  room.players.forEach(p => p.choice = null);
  room.lastResult = null;
  room.phase = "playing";
  room.rematchVotes = [];
}
function handleMessage(ws, msg) {
  if (!msg || typeof msg.type !== "string") return;
  if (msg.type === "create" || msg.type === "join") {
    const playerId = String(msg.playerId || "").slice(0, 80) || crypto.randomUUID();
    const name = cleanName(msg.name);
    let room;
    if (msg.type === "create") {
      const code = makeCode();
      room = { code, phase: "waiting", round: 0, players: [], lastResult: null, rematchVotes: [] };
      rooms.set(code, room);
    } else {
      const code = String(msg.code || "").toUpperCase().replace(/[^A-Z0-9]/g, "").slice(0, 6);
      room = rooms.get(code);
      if (!room) return send(ws, { type: "error", message: "Комната не найдена. Проверь код или создай новую." });
    }
    let player = room.players.find(p => p.id === playerId);
    if (!player) {
      if (room.players.length >= 3) return send(ws, { type: "error", message: "В этой комнате уже 3 игрока." });
      if (room.phase !== "waiting") return send(ws, { type: "error", message: "Эта партия уже началась." });
      player = { id: playerId, name, score: 0, choice: null, connected: true };
      room.players.push(player);
    } else {
      player.name = name;
      player.connected = true;
    }
    sockets.set(ws, { code: room.code, playerId });
    send(ws, { type: "joined", code: room.code, playerId });
    if (room.players.length === 3 && room.phase === "waiting") {
      room.phase = "playing";
      room.round = 1;
      announce(room, "Все трое на месте! Первый раунд начинается.");
    }
    broadcast(room);
    return;
  }

  const room = getRoomFor(ws);
  if (!room) return send(ws, { type: "error", message: "Сначала войдите в комнату." });
  const info = sockets.get(ws);
  const player = room.players.find(p => p.id === info.playerId);
  if (!player) return;
  if (msg.type === "pick") {
    if (room.phase !== "playing") return;
    if (!["rock", "scissors", "paper"].includes(msg.choice)) return;
    if (player.choice) return send(ws, { type: "error", message: "Вы уже сделали выбор в этом раунде." });
    player.choice = msg.choice;
    if (room.players.every(p => p.choice)) evaluateRound(room);
    broadcast(room);
  } else if (msg.type === "continue") {
    if (room.phase !== "result") return;
    if (room.players.every(p => p.connected)) {
      startNextRound(room);
      broadcast(room);
    } else {
      send(ws, { type: "notice", message: "Ждём подключения всех игроков." });
    }
  } else if (msg.type === "rematch") {
    if (room.phase !== "finished") return;
    if (!room.rematchVotes.includes(player.id)) room.rematchVotes.push(player.id);
    if (room.rematchVotes.length === 3) {
      room.players.forEach(p => { p.score = 0; p.choice = null; });
      room.round = 1;
      room.lastResult = null;
      room.phase = "playing";
      room.rematchVotes = [];
      announce(room, "Новый матч! Удачи!");
    }
    broadcast(room);
  }
}

wss.on("connection", ws => {
  ws.on("message", raw => {
    try { handleMessage(ws, JSON.parse(raw.toString())); }
    catch (e) { send(ws, { type: "error", message: "Не удалось обработать действие." }); }
  });
  ws.on("close", () => {
    const info = sockets.get(ws);
    sockets.delete(ws);
    if (!info) return;
    const room = rooms.get(info.code);
    if (!room) return;
    const player = room.players.find(p => p.id === info.playerId);
    if (player) player.connected = false;
    broadcast(room);
  });
});

app.use(express.static(path.join(__dirname, "public")));
app.get("/health", (_req, res) => res.json({ ok: true }));
app.get("/api/leaderboard", (_req, res) => {
  const leaderboard = Object.values(database.leaderboard)
    .sort((a, b) => b.wins - a.wins || b.roundWins - a.roundWins || a.name.localeCompare(b.name))
    .slice(0, 20);
  res.json({ leaderboard, history: database.history.slice(0, 30) });
});
server.listen(PORT, () => console.log(`Игра запущена на порту ${PORT}`));

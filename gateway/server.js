/**
 * Gateway Service
 * - Accepts WebSocket connections from browser clients
 * - Forwards incoming strokes to the current RAFT leader
 * - Receives committed strokes from leader and broadcasts to all clients
 * - Performs automatic leader re-discovery on failover
 */

const express = require('express');
const WebSocket = require('ws');
const axios = require('axios');
const http = require('http');
const path = require('path');

const app = express();
app.use(express.json());
app.use(express.static(path.join(__dirname, 'public')));

const PORT = process.env.PORT || 4000;
const REPLICAS = process.env.REPLICAS
  ? process.env.REPLICAS.split(',')
  : ['http://replica1:3001', 'http://replica2:3002', 'http://replica3:3003'];

const server = http.createServer(app);
const wss = new WebSocket.Server({ server });

let currentLeaderUrl = null;
let clients = new Set();
let committedStrokes = []; // In-memory canvas state for new joiners

// ─────────────────────────────── WebSocket ────────────────────────────────

wss.on('connection', (ws) => {
  clients.add(ws);
  console.log(`[Gateway] Client connected. Total: ${clients.size}`);

  // Send full canvas state to newly connected client
  if (committedStrokes.length > 0) {
    ws.send(JSON.stringify({ type: 'init', strokes: committedStrokes }));
  }

  ws.on('message', async (data) => {
    try {
      const msg = JSON.parse(data);
      if (msg.type === 'stroke') {
        await forwardToLeader('/stroke', { stroke: msg.stroke });
      } else if (msg.type === 'clear') {
        await forwardToLeader('/clear', {});
      }
    } catch (e) {
      console.error('[Gateway] Message handler error:', e.message);
    }
  });

  ws.on('close', () => {
    clients.delete(ws);
    console.log(`[Gateway] Client disconnected. Total: ${clients.size}`);
  });

  ws.on('error', (err) => {
    console.error('[Gateway] WS client error:', err.message);
    clients.delete(ws);
  });
});

// ─────────────────────────────── Leader Forwarding ────────────────────────

async function forwardToLeader(path, body, retries = 3) {
  for (let attempt = 0; attempt < retries; attempt++) {
    if (!currentLeaderUrl) {
      await discoverLeader();
    }
    if (!currentLeaderUrl) {
      await sleep(300);
      continue;
    }
    try {
      const res = await axios.post(`${currentLeaderUrl}${path}`, body, { timeout: 1500 });
      return res.data;
    } catch (e) {
      console.warn(`[Gateway] Forward to ${currentLeaderUrl}${path} failed: ${e.message}`);
      currentLeaderUrl = null; // Force re-discovery on next attempt
      await sleep(200);
    }
  }
  console.error('[Gateway] All forwarding attempts failed');
}

async function discoverLeader() {
  for (const replica of REPLICAS) {
    try {
      const res = await axios.get(`${replica}/status`, { timeout: 500 });
      if (res.data.state === 'LEADER') {
        currentLeaderUrl = replica;
        console.log(`[Gateway] Discovered leader: ${replica} (term ${res.data.currentTerm})`);
        return;
      }
    } catch (_) {
      // Replica unreachable, try next
    }
  }
  console.warn('[Gateway] No leader found during discovery scan');
}

// ─────────────────────────────── Internal REST APIs ───────────────────────

// Called by a replica when it wins an election and becomes leader
app.post('/leader', (req, res) => {
  const { leaderId, leaderUrl, term } = req.body;
  currentLeaderUrl = leaderUrl;
  console.log(`[Gateway] ✅ New leader: ${leaderId} @ ${leaderUrl} (term ${term})`);
  res.json({ ok: true });
});

// Called by the leader after it commits an entry — broadcasts to all WS clients
app.post('/broadcast', (req, res) => {
  const { stroke, index, type } = req.body;

  if (type === 'clear') {
    committedStrokes = [];
    broadcastToClients(JSON.stringify({ type: 'clear' }));
    console.log('[Gateway] Broadcast CLEAR');
  } else {
    committedStrokes.push(stroke);
    broadcastToClients(JSON.stringify({ type: 'stroke', stroke, index }));
    console.log(`[Gateway] Broadcast stroke #${index} to ${clients.size} clients`);
  }

  res.json({ ok: true });
});

function broadcastToClients(msg) {
  const dead = [];
  for (const ws of clients) {
    if (ws.readyState === WebSocket.OPEN) {
      ws.send(msg);
    } else {
      dead.push(ws);
    }
  }
  dead.forEach(ws => clients.delete(ws));
}

// ─────────────────────────────── Status & Health ──────────────────────────

app.get('/status', (_req, res) => {
  res.json({
    leaderUrl: currentLeaderUrl,
    clients: clients.size,
    strokes: committedStrokes.length,
  });
});

app.get('/health', (_req, res) => res.json({ ok: true }));

// ─────────────────────────────── Background Tasks ─────────────────────────

// Verify leader health every second; re-discover if stale
setInterval(async () => {
  if (!currentLeaderUrl) {
    await discoverLeader();
    return;
  }
  try {
    const res = await axios.get(`${currentLeaderUrl}/status`, { timeout: 500 });
    if (res.data.state !== 'LEADER') {
      console.log('[Gateway] Tracked node is no longer leader, re-discovering…');
      currentLeaderUrl = null;
    }
  } catch (_) {
    console.log('[Gateway] Leader unreachable, re-discovering…');
    currentLeaderUrl = null;
  }
}, 1000);

// ─────────────────────────────── Start ────────────────────────────────────

function sleep(ms) { return new Promise(r => setTimeout(r, ms)); }

server.listen(PORT, () => {
  console.log(`[Gateway] Listening on port ${PORT}`);
  console.log(`[Gateway] Known replicas: ${REPLICAS.join(', ')}`);
  discoverLeader();
});

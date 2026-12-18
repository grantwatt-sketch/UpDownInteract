const express = require('express');
const http = require('http');
const WebSocket = require('ws');

const app = express();
const PORT = process.env.PORT || 8080;

// Prefer Render Environment Variables; fallback included for initial testing (rotate password afterward)
const SCRATCH_USER = process.env.SCRATCH_USER || 'gsquish';
const SCRATCH_PASS = process.env.SCRATCH_PASS || '547257729';
const SCRATCH_PROJECT_ID = process.env.SCRATCH_PROJECT_ID || '1452608034';

app.use(express.json());

app.use((req, res, next) => {
  res.header('Access-Control-Allow-Origin', '*');
  res.header('Access-Control-Allow-Headers', 'Content-Type');
  res.header('Access-Control-Allow-Methods', 'GET, POST, OPTIONS');
  if (req.method === 'OPTIONS') return res.sendStatus(200);
  next();
});

const onlineUsers = new Map();
let scratchWs = null;
let scratchConnected = false;

// Health Check Route
app.get('/health', (req, res) => {
  res.status(200).json({
    status: 'online',
    service: 'UpDown Interact WSS + Scratch Bridge',
    onlineCount: onlineUsers.size,
    scratchConnected,
    scratchProject: SCRATCH_PROJECT_ID,
    uptimeSeconds: Math.floor(process.uptime())
  });
});

app.get('/', (req, res) => {
  res.status(200).send('UpDown Interact WebSocket & Scratch Relay is running. Connect via wss://https://onrender.com');
});

const server = http.createServer(app);
const wss = new WebSocket.Server({ server, path: '/interact' });

function broadcast(payload, excludeWs = null) {
  const raw = JSON.stringify(payload);
  for (const [client] of onlineUsers.entries()) {
    if (client !== excludeWs && client.readyState === WebSocket.OPEN) {
      client.send(raw);
    }
  }
}

function broadcastPresence() {
  const roster = Array.from(onlineUsers.values()).map(u => ({
    username: u.username,
    displayName: u.displayName,
    role: u.role,
    pfp: u.pfp
  }));

  broadcast({
    type: 'PRESENCE_UPDATE',
    onlineCount: roster.length,
    users: roster,
    timestamp: Date.now()
  });
}

function setScratchCloudVar(name, value) {
  if (!scratchWs || scratchWs.readyState !== WebSocket.OPEN) return false;
  const cleanName = name.startsWith('☁ ') ? name : `☁ ${name}`;
  const cleanVal = String(value).replace(/[^0-9.-]/g, '');
  if (!cleanVal) return false;

  scratchWs.send(JSON.stringify({
    method: 'set',
    user: SCRATCH_USER,
    project_id: String(SCRATCH_PROJECT_ID),
    name: cleanName,
    value: cleanVal
  }) + '\n');
  return true;
}

wss.on('connection', (ws) => {
  ws.isAlive = true;
  ws.on('pong', () => { ws.isAlive = true; });

  ws.send(JSON.stringify({
    type: 'SYSTEM_WELCOME',
    message: 'Connected to UpDown Interact WSS + Scratch relay.',
    scratchConnected,
    timestamp: Date.now()
  }));

  ws.on('message', (rawMessage) => {
    let data;
    try {
      data = JSON.parse(rawMessage.toString());
    } catch (err) {
      ws.send(JSON.stringify({ type: 'ERROR', message: 'Invalid JSON payload' }));
      return;
    }

    switch (data.type) {
      case 'IDENTIFY': {
        if (!data.username) return;
        onlineUsers.set(ws, {
          username: String(data.username),
          displayName: String(data.displayName || data.username),
          role: String(data.role || 'Starter'),
          pfp: String(data.pfp || ''),
          connectedAt: Date.now()
        });
        broadcastPresence();
        break;
      }

      case 'ADMIN_ANNOUNCEMENT': {
        const sender = onlineUsers.get(ws);
        if (!sender || sender.role !== 'Admin') {
          ws.send(JSON.stringify({ type: 'ERROR', message: 'Unauthorized: Admin role required.' }));
          return;
        }
        broadcast({
          type: 'ANNOUNCEMENT',
          from: sender.displayName,
          title: String(data.title || 'SERVER ANNOUNCEMENT'),
          message: String(data.message || ''),
          timestamp: Date.now()
        });
        break;
      }

      case 'TRIGGER_EVENT': {
        const sender = onlineUsers.get(ws);
        if (!sender) return;

        const payload = {
          type: 'LIVE_EVENT',
          eventType: String(data.eventType || 'TROLL'),
          assetName: String(data.assetName || ''),
          from: sender.username,
          targetUser: data.targetUser ? String(data.targetUser) : null,
          timestamp: Date.now()
        };

        if (payload.targetUser) {
          for (const [client, info] of onlineUsers.entries()) {
            if (info.username.toLowerCase() === payload.targetUser.toLowerCase() && client.readyState === WebSocket.OPEN) {
              client.send(JSON.stringify(payload));
            }
          }
        } else {
          broadcast(payload);
        }
        break;
      }

      case 'SYNC_PING': {
        broadcast({
          type: 'SYNC_NOTIFY',
          scope: String(data.scope || 'ALL'),
          targetUser: data.targetUser ? String(data.targetUser) : null,
          timestamp: Date.now()
        }, ws);
        break;
      }

      case 'FORCE_DISCONNECT': {
        const sender = onlineUsers.get(ws);
        if (!sender || sender.role !== 'Admin') return;
        const target = String(data.targetUser || '').toLowerCase();

        for (const [client, info] of onlineUsers.entries()) {
          if (info.username.toLowerCase() === target && client.readyState === WebSocket.OPEN) {
            client.send(JSON.stringify({
              type: 'BANNED_NOTICE',
              reason: String(data.reason || 'Banned by Admin')
            }));
            client.close(4003, 'Banned by Admin');
          }
        }
        break;
      }

      case 'SET_SCRATCH_CLOUD': {
        const varName = String(data.variable || '☁ bridge_data');
        const ok = setScratchCloudVar(varName, data.value);
        if (!ok) {
          ws.send(JSON.stringify({ type: 'ERROR', message: 'Scratch not connected or non-numeric value.' }));
          return;
        }
        ws.send(JSON.stringify({
          type: 'SCRATCH_SET_OK',
          variable: varName,
          value: String(data.value),
          timestamp: Date.now()
        }));
        break;
      }

      default:
        break;
    }
  });

  ws.on('close', () => {
    if (onlineUsers.has(ws)) {
      onlineUsers.delete(ws);
      broadcastPresence();
    }
  });

  ws.on('error', (err) => {
    console.error('WebSocket client error:', err.message);
  });
});

// Native Scratch Cloud WebSocket Login + Handshake
async function startScratchBridge() {
  const scratchBase = 'https://scratch.' + 'mit.edu';
  try {
    const loginRes = await fetch(scratchBase + '/login/', {
      method: 'POST',
      headers: {
        'X-CSRFToken': 'a',
        'X-Requested-With': 'XMLHttpRequest',
        'Referer': scratchBase,
        'Cookie': 'scratchcsrftoken=a; scratchlanguage=en;',
        'Content-Type': 'application/json'
      },
      body: JSON.stringify({ username: SCRATCH_USER, password: SCRATCH_PASS })
    });

    const rawCookies = loginRes.headers.get('set-cookie') || '';
    const sessionMatch = rawCookies.match(/scratchsessionsid="([^"]+)"|scratchsessionsid=([^;]+)/);
    const sessionId = sessionMatch ? (sessionMatch[1] || sessionMatch[2]) : null;

    if (!sessionId) {
      console.error('Scratch login failed (verify credentials or check if Scratch blocked cloud login).');
      return;
    }

    scratchWs = new WebSocket('wss://clouddata.scratch.' + 'mit.edu', {
      headers: {
        'Cookie': `scratchsessionsid=${sessionId};`,
        'Origin': scratchBase
      }
    });

    scratchWs.on('open', () => {
      scratchConnected = true;
      console.log('Connected to Scratch Cloud Project:', SCRATCH_PROJECT_ID);
      scratchWs.send(JSON.stringify({
        method: 'handshake',
        user: SCRATCH_USER,
        project_id: String(SCRATCH_PROJECT_ID)
      }) + '\n');
    });

    scratchWs.on('message', (raw) => {
      const lines = raw.toString().split('\n').filter(Boolean);
      for (const line of lines) {
        try {
          const msg = JSON.parse(line);
          if (msg.method === 'set') {
            broadcast({
              type: 'SCRATCH_UPDATE',
              variable: msg.name,
              value: msg.value,
              timestamp: Date.now()
            });
          }
        } catch (e) {}
      }
    });

    scratchWs.on('close', () => {
      scratchConnected = false;
      console.log('Scratch Cloud disconnected—retrying in 15s...');
      setTimeout(startScratchBridge, 15000);
    });

    scratchWs.on('error', (err) => {
      console.error('Scratch WS error:', err.message);
    });
  } catch (err) {
    console.error('Scratch bridge error:', err.message);
  }
}

const heartbeatInterval = setInterval(() => {
  wss.clients.forEach((ws) => {
    if (ws.isAlive === false) {
      onlineUsers.delete(ws);
      return ws.terminate();
    }
    ws.isAlive = false;
    ws.ping();
  });
}, 30000);

wss.on('close', () => {
  clearInterval(heartbeatInterval);
});

startScratchBridge();

server.listen(PORT, () => {
  console.log(`UpDown Interact WSS + Scratch server listening on port ${PORT} (/interact)`);
});

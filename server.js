const express = require('express');
const http = require('http');
const WebSocket = require('ws');

const app = express();
const PORT = process.env.PORT || 8080;

const TW_USER = process.env.SCRATCH_USER || 'gsquish';
const TW_PROJECT_ID = process.env.SCRATCH_PROJECT_ID || '1452608034';

app.use(express.json());

app.use((req, res, next) => {
  res.header('Access-Control-Allow-Origin', '*');
  res.header('Access-Control-Allow-Headers', 'Content-Type');
  res.header('Access-Control-Allow-Methods', 'GET, POST, OPTIONS');
  if (req.method === 'OPTIONS') return res.sendStatus(200);
  next();
});

const onlineUsers = new Map();
let twWs = null;
let twConnected = false;

// Health Check Route
app.get('/health', (req, res) => {
  res.status(200).json({
    status: 'online',
    service: 'UpDown Interact WSS + TurboWarp Cloud Bridge',
    onlineCount: onlineUsers.size,
    turbowarpConnected: twConnected,
    projectId: TW_PROJECT_ID,
    uptimeSeconds: Math.floor(process.uptime())
  });
});

app.get('/', (req, res) => {
  res.status(200).send('UpDown Interact WebSocket & TurboWarp Relay is running. Connect via wss://https://onrender.com');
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

function setTurboWarpVar(name, value) {
  if (!twWs || twWs.readyState !== WebSocket.OPEN) return false;
  const cleanName = name.startsWith('☁ ') ? name : `☁ ${name}`;
  const cleanVal = String(value).replace(/[^0-9.-]/g, '');
  if (!cleanVal) return false;

  twWs.send(JSON.stringify({
    method: 'set',
    user: TW_USER,
    project_id: String(TW_PROJECT_ID),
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
    message: 'Connected to UpDown Interact WSS + TurboWarp relay.',
    turbowarpConnected: twConnected,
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
        const ok = setTurboWarpVar(varName, data.value);
        if (!ok) {
          ws.send(JSON.stringify({ type: 'ERROR', message: 'TurboWarp not connected or non-numeric value.' }));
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

// Connect to TurboWarp Cloud (Zero cookies or login required)
function startTurboWarpBridge() {
  const twHost = 'clouddata.turbowarp.' + 'org';
  const twOrigin = 'https://turbowarp.' + 'org';

  twWs = new WebSocket('wss://' + twHost, {
    headers: {
      'Origin': twOrigin,
      'User-Agent': 'UpDownInteract-Bridge/1.0'
    }
  });

  twWs.on('open', () => {
    twConnected = true;
    console.log('Connected to TurboWarp Cloud Project:', TW_PROJECT_ID);
    twWs.send(JSON.stringify({
      method: 'handshake',
      user: TW_USER,
      project_id: String(TW_PROJECT_ID)
    }) + '\n');
  });

  twWs.on('message', (raw) => {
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

  twWs.on('close', (code) => {
    twConnected = false;
    console.log(`TurboWarp Cloud closed (Code ${code})—retrying in 10s...`);
    setTimeout(startTurboWarpBridge, 10000);
  });

  twWs.on('error', (err) => {
    console.error('TurboWarp WS error:', err.message);
  });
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

startTurboWarpBridge();

server.listen(PORT, () => {
  console.log(`UpDown Interact WSS + TurboWarp server listening on port ${PORT} (/interact)`);
});

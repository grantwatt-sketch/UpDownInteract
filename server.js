const express = require('express');
const http = require('http');
const WebSocket = require('ws');

const app = express();
const PORT = process.env.PORT || 8080;

const TW_USER = process.env.SCRATCH_USER || 'gsquish';
const TW_PROJECT_ID = process.env.SCRATCH_PROJECT_ID || '1452608034';
const CLOUD_VAR_NAME = process.env.CLOUD_VAR_NAME || '☁ cloud_data67';
const GNEWS_API_KEY = process.env.GNEWS_API_KEY || '';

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

const CHAR_MAP = ' ABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789.,!?-';

function encodeTextForScratch(text) {
  const clean = String(text).toUpperCase().slice(0, 125); // 250 digits max (<256 Scratch limit)
  let digits = '';
  for (const ch of clean) {
    const idx = CHAR_MAP.indexOf(ch);
    const code = idx >= 0 ? idx + 1 : 1; // 01 = space, 02 = A, 03 = B...
    digits += String(code).padStart(2, '0');
  }
  return digits || '01';
}

app.get('/health', (req, res) => {
  res.status(200).json({
    status: 'online',
    service: 'UpDown Interact WSS + TurboWarp GNews Bridge',
    onlineCount: onlineUsers.size,
    turbowarpConnected: twConnected,
    projectId: TW_PROJECT_ID,
    targetVariable: CLOUD_VAR_NAME,
    gnewsConfigured: Boolean(GNEWS_API_KEY),
    uptimeSeconds: Math.floor(process.uptime())
  });
});

app.get('/', (req, res) => {
  res.status(200).send('UpDown Interact WebSocket & TurboWarp GNews Relay is running.');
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

// Fetch GNews (or free fallback) & Push Encoded Digits to ☁ cloud_data67
async function syncNewsToTurboWarp() {
  if (!twConnected) {
    console.log('Skipped news sync: TurboWarp not connected yet.');
    return { ok: false, reason: 'TurboWarp not connected' };
  }

  try {
    let headline = '';
    if (GNEWS_API_KEY) {
      const url = 'https://gnews.io' + encodeURIComponent(GNEWS_API_KEY);
      const res = await fetch(url);
      if (!res.ok) throw new Error('GNews HTTP ' + res.status);
      const data = await res.json();
      headline = (data.articles && data.articles[0] && data.articles[0].title) || 'NO HEADLINES FOUND';
    } else {
      const res = await fetch('https://spaceflightnewsapi.net');
      if (!res.ok) throw new Error('Fallback News HTTP ' + res.status);
      const data = await res.json();
      headline = (data.results && data.results[0] && data.results[0].title) || 'NO HEADLINES FOUND';
    }

    const encoded = encodeTextForScratch(headline);
    const sent = setTurboWarpVar(CLOUD_VAR_NAME, encoded);
    console.log(`Synced News -> ${CLOUD_VAR_NAME} | Sent: ${sent} | Headline: ${headline}`);

    broadcast({
      type: 'NEWS_UPDATE',
      headline,
      encoded,
      timestamp: Date.now()
    });

    return { ok: sent, headline, encoded };
  } catch (err) {
    console.error('News sync failed:', err.message);
    return { ok: false, error: err.message };
  }
}

// Instant browser trigger to force a news update & see the exact result
app.get('/test-news', async (req, res) => {
  const result = await syncNewsToTurboWarp();
  res.json(result);
});

wss.on('connection', (ws) => {
  ws.isAlive = true;
  ws.on('pong', () => { ws.isAlive = true; });

  ws.send(JSON.stringify({
    type: 'SYSTEM_WELCOME',
    message: 'Connected to UpDown Interact WSS + TurboWarp GNews relay.',
    turbowarpConnected: twConnected,
    targetVariable: CLOUD_VAR_NAME,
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
        const varName = String(data.variable || CLOUD_VAR_NAME);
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

      case 'REFRESH_NEWS': {
        syncNewsToTurboWarp();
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

function startTurboWarpBridge() {
  twWs = new WebSocket('wss://clouddata.turbowarp.org', {
    headers: {
      'Origin': 'https://turbowarp.org',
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

    setTimeout(syncNewsToTurboWarp, 2000);
  });

  twWs.on('message', (raw) => {
    const lines = raw.toString().split('\n').filter(Boolean);
    for (const line of lines) {
      try {
        const msg = JSON.parse(line);
        if (msg.method === 'set') {
          if (msg.name === CLOUD_VAR_NAME && String(msg.value) === '1') {
            syncNewsToTurboWarp();
          }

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

// Refresh GNews every 15 minutes (96 requests/day, within GNews's 100/day free limit)
setInterval(syncNewsToTurboWarp, 900000);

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
  console.log(`UpDown Interact WSS + TurboWarp GNews server listening on port ${PORT}`);
});

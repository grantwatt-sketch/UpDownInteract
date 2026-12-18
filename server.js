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

let cachedHeadlines = [];
let headlineIndex = 0;
let lastFetchTime = 0;
let lastPushedHeadline = '';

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
    turbowarpConnected: twConnected,
    projectId: TW_PROJECT_ID,
    targetVariable: CLOUD_VAR_NAME,
    gnewsConfigured: Boolean(GNEWS_API_KEY),
    cachedCount: cachedHeadlines.length,
    lastPushedHeadline,
    uptimeSeconds: Math.floor(process.uptime())
  });
});

app.get('/', (req, res) => {
  res.status(200).send('UpDown Interact Auto-News Relay is running.');
});

const server = http.createServer(app);
const wss = new WebSocket.Server({ server, path: '/interact' });

function broadcast(payload) {
  const raw = JSON.stringify(payload);
  for (const [client] of onlineUsers.entries()) {
    if (client.readyState === WebSocket.OPEN) {
      client.send(raw);
    }
  }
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

async function syncNewsToTurboWarp() {
  if (!twWs || twWs.readyState !== WebSocket.OPEN) {
    twConnected = false;
    startTurboWarpBridge();
    return;
  }

  try {
    const now = Date.now();
    // Refresh batch of 10 headlines every 15 minutes (900,000 ms)
    if (cachedHeadlines.length === 0 || now - lastFetchTime > 900000) {
      if (GNEWS_API_KEY) {
        const gnewsEndpoint = 'https://' + 'gnews.io/api/v4/top-headlines?category=general&lang=en&country=us&max=10&apikey=' + encodeURIComponent(GNEWS_API_KEY);
        const res = await fetch(gnewsEndpoint);
        if (!res.ok) throw new Error('GNews HTTP ' + res.status);
        const data = await res.json();
        cachedHeadlines = (data.articles || []).map(a => a.title).filter(Boolean);
      } else {
        const spaceEndpoint = 'https://' + 'api.spaceflightnewsapi.net/v4/articles/?limit=10';
        const res = await fetch(spaceEndpoint);
        if (!res.ok) throw new Error('Spaceflight HTTP ' + res.status);
        const data = await res.json();
        cachedHeadlines = (data.results || []).map(r => r.title).filter(Boolean);
      }
      lastFetchTime = now;
      headlineIndex = 0;
      console.log(`Fetched ${cachedHeadlines.length} headlines into cache.`);
    }

    if (cachedHeadlines.length === 0) return;

    const headline = cachedHeadlines[headlineIndex % cachedHeadlines.length];
    headlineIndex++;
    lastPushedHeadline = headline;

    const encoded = encodeTextForScratch(headline);
    setTurboWarpVar(CLOUD_VAR_NAME, encoded);
    console.log(`[10s Loop] Pushed -> ${CLOUD_VAR_NAME}: ${headline}`);

    broadcast({ type: 'NEWS_UPDATE', headline, encoded, timestamp: now });
  } catch (err) {
    console.error('News loop error:', err.message);
  }
}

function startTurboWarpBridge() {
  if (twWs && (twWs.readyState === WebSocket.CONNECTING || twWs.readyState === WebSocket.OPEN)) {
    return;
  }

  const twUrl = 'wss://' + 'clouddata.turbowarp.org';
  const twOrigin = 'https://' + 'turbowarp.org';

  twWs = new WebSocket(twUrl, {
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

    setTimeout(syncNewsToTurboWarp, 1000);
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
    twWs = null;
    console.log(`TurboWarp Cloud closed (Code ${code})—reconnecting in 5s...`);
    setTimeout(startTurboWarpBridge, 5000);
  });

  twWs.on('error', (err) => {
    console.error('TurboWarp WS error:', err.message);
  });
}

wss.on('connection', (ws) => {
  onlineUsers.set(ws, { connectedAt: Date.now() });
  ws.send(JSON.stringify({ type: 'SYSTEM_WELCOME', turbowarpConnected: twConnected }));
  ws.on('close', () => onlineUsers.delete(ws));
});

// Start TurboWarp connection immediately and rotate headlines every 10 seconds
startTurboWarpBridge();
setInterval(syncNewsToTurboWarp, 10000);

server.listen(PORT, () => {
  console.log(`Server listening on port ${PORT} — 10s TurboWarp auto-loop active`);
});

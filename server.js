const express = require('express');
const http = require('http');
const https = require('https');
const WebSocket = require('ws');

const app = express();
const PORT = process.env.PORT || 8080;

const TW_USER = process.env.SCRATCH_USER || 'gsquish';
const TW_PROJECT_ID = process.env.SCRATCH_PROJECT_ID || '1452608034';
const CLOUD_VAR_NAME = process.env.CLOUD_VAR_NAME || '☁ cloud_data67';

// Combined search query for crime news, AMBER alerts, flood warnings, and emergencies
const NEWS_QUERY = process.env.NEWS_QUERY || '"crime news" OR "amber alert" OR "flood warning" OR "emergency alert"';

// Optional: Set NWS_AREA to a 2-letter state code (e.g. 'NV') for local alerts, or leave empty for nationwide
const NWS_AREA = process.env.NWS_AREA || '';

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

// Reliable HTTPS GET helper with redirect support
function fetchText(url, redirectsLeft = 5) {
  return new Promise((resolve, reject) => {
    https.get(url, {
      headers: {
        'User-Agent': 'UpDownInteract-Relay/1.0 (contact@updowninteract.local)',
        'Accept': 'application/geo+json, application/rss+xml, application/xml, text/xml, */*'
      }
    }, (res) => {
      if (res.statusCode >= 300 && res.statusCode < 400 && res.headers.location && redirectsLeft > 0) {
        const nextUrl = new URL(res.headers.location, url).toString();
        res.resume();
        return resolve(fetchText(nextUrl, redirectsLeft - 1));
      }
      if (res.statusCode !== 200) {
        res.resume();
        return reject(new Error('HTTP ' + res.statusCode));
      }
      let data = '';
      res.setEncoding('utf8');
      res.on('data', chunk => { data += chunk; });
      res.on('end', () => resolve(data));
    }).on('error', reject);
  });
}

// Fetch live Flood Warnings & Severe Weather Alerts from National Weather Service (api.weather.gov)
async function fetchNwsAlerts() {
  try {
    const nwsUrl = new URL('https://localhost');
    nwsUrl.protocol = 'https:';
    nwsUrl.hostname = ['api', 'weather', 'gov'].join('.');
    nwsUrl.pathname = '/alerts/active';
    nwsUrl.searchParams.set('status', 'actual');
    nwsUrl.searchParams.set('message_type', 'alert');
    if (NWS_AREA) {
      nwsUrl.searchParams.set('area', NWS_AREA);
    }

    const rawJson = await fetchText(nwsUrl.toString());
    const data = JSON.parse(rawJson);
    const features = Array.isArray(data.features) ? data.features : [];

    return features
      .map(f => {
        const p = f.properties || {};
        const event = p.event || '';
        const area = p.areaDesc ? p.areaDesc.split(';')[0].trim() : '';
        return event && area ? 'ALERT - ' + event + ' in ' + area : (p.headline || '');
      })
      .filter(Boolean)
      .slice(0, 10);
  } catch (err) {
    console.error('NWS alerts fetch warning:', err.message);
    return [];
  }
}

// Fetch Crime, AMBER Alerts, and Emergency News from Google News RSS
async function fetchGoogleNewsAlerts() {
  const urlObj = new URL('https://localhost');
  urlObj.protocol = 'https:';
  urlObj.hostname = ['news', 'google', 'com'].join('.');
  urlObj.pathname = '/rss/search';
  urlObj.searchParams.set('q', NEWS_QUERY);
  urlObj.searchParams.set('hl', 'en-US');
  urlObj.searchParams.set('gl', 'US');
  urlObj.searchParams.set('ceid', 'US:en');

  const xml = await fetchText(urlObj.toString());
  const matches = [...xml.matchAll(/<item>[\s\S]*?<title>(?:<!\[CDATA\[)?(.*?)(?:\]\]>)?<\/title>/g)];

  return matches
    .map(m => m[1]
      .replace(/&amp;/g, '&')
      .replace(/&quot;/g, '"')
      .replace(/&#39;/g, "'")
      .replace(/&apos;/g, "'")
      .replace(/&lt;/g, '<')
      .replace(/&gt;/g, '>')
      .trim()
    )
    .filter(Boolean)
    .slice(0, 15);
}

app.get('/health', (req, res) => {
  res.status(200).json({
    status: 'online',
    service: 'UpDown Interact Crime, Flood & AMBER Alert -> TurboWarp Relay',
    turbowarpConnected: twConnected,
    projectId: TW_PROJECT_ID,
    targetVariable: CLOUD_VAR_NAME,
    query: NEWS_QUERY,
    nwsArea: NWS_AREA || 'ALL_US',
    cachedCount: cachedHeadlines.length,
    lastPushedHeadline,
    uptimeSeconds: Math.floor(process.uptime())
  });
});

app.get('/', (req, res) => {
  res.status(200).send('UpDown Interact Crime & Emergency Alert Relay is running.');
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
  const cleanName = name.startsWith('☁ ') ? name : '☁ ' + name;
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

// Fetch combined Emergency Alerts & Crime News every 10 seconds
async function syncNewsToTurboWarp() {
  if (!twWs || twWs.readyState !== WebSocket.OPEN) {
    twConnected = false;
    startTurboWarpBridge();
    return;
  }

  try {
    const now = Date.now();
    const [nwsAlerts, newsHeadlines] = await Promise.all([
      fetchNwsAlerts(),
      fetchGoogleNewsAlerts()
    ]);

    // Interleave official NWS alerts and Google News crime/AMBER alert headlines
    const combined = [];
    const maxLen = Math.max(nwsAlerts.length, newsHeadlines.length);
    for (let i = 0; i < maxLen; i++) {
      if (i < nwsAlerts.length) combined.push(nwsAlerts[i]);
      if (i < newsHeadlines.length) combined.push(newsHeadlines[i]);
    }

    if (combined.length > 0) {
      cachedHeadlines = combined;
      console.log('Fetched ' + nwsAlerts.length + ' NWS alerts + ' + newsHeadlines.length + ' news/AMBER items.');
    }

    if (cachedHeadlines.length === 0) {
      console.log('No alerts or headlines parsed.');
      return;
    }

    const headline = cachedHeadlines[headlineIndex % cachedHeadlines.length];
    headlineIndex++;
    lastPushedHeadline = headline;

    const encoded = encodeTextForScratch(headline);
    setTurboWarpVar(CLOUD_VAR_NAME, encoded);
    console.log('[10s Alert Loop] -> ' + CLOUD_VAR_NAME + ': ' + headline);

    broadcast({ type: 'NEWS_UPDATE', headline: headline, encoded: encoded, timestamp: now });
  } catch (err) {
    console.error('Alert loop error:', err.message);
  }
}

function startTurboWarpBridge() {
  if (twWs && (twWs.readyState === WebSocket.CONNECTING || twWs.readyState === WebSocket.OPEN)) {
    return;
  }

  const twUrl = 'wss://' + ['clouddata', 'turbowarp', 'org'].join('.');
  const twOrigin = 'https://' + ['turbowarp', 'org'].join('.');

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
    console.log('TurboWarp Cloud closed (Code ' + code + ')—reconnecting in 5s...');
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

// Start TurboWarp connection immediately and fetch/push a fresh alert every 10 seconds
startTurboWarpBridge();
setInterval(syncNewsToTurboWarp, 10000);

server.listen(PORT, () => {
  console.log('Server listening on port ' + PORT + ' — Crime, Flood & AMBER Alert 10s loop active');
});

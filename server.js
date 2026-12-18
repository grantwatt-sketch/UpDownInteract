const express = require('express');
const http = require('http');
const https = require('https');
const WebSocket = require('ws');

const app = express();
const PORT = process.env.PORT || 8080;

const TW_USER = process.env.SCRATCH_USER || 'gsquish';
const TW_PROJECT_ID = process.env.SCRATCH_PROJECT_ID || '1452608034';
const CLOUD_VAR_NAME = process.env.CLOUD_VAR_NAME || '☁ cloud_data67';

// Combined query for Crime, AMBER Alerts, and Emergencies
const CRIME_QUERY = process.env.CRIME_QUERY || '"crime news" OR "amber alert" OR "emergency alert"';

// Combined query for Current Wars & Military Conflicts
const WAR_QUERY = process.env.WAR_QUERY || '"war" OR "military conflict" OR "airstrike" OR "missile strike"';

// Optional: Set NWS_AREA to a 2-letter state code (e.g. 'NV') for local EAS/NWS alerts, or leave empty for all US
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
  const clean = String(text).toUpperCase().slice(0, 125);
  let digits = '';
  for (const ch of clean) {
    const idx = CHAR_MAP.indexOf(ch);
    const code = idx >= 0 ? idx + 1 : 1;
    digits += String(code).padStart(2, '0');
  }
  return digits || '01';
}

function fetchText(url, redirectsLeft = 5) {
  return new Promise((resolve, reject) => {
    https.get(url, {
      headers: {
        'User-Agent': 'UpDownInteract-EAS-Relay/1.0 (contact@updowninteract.local)',
        'Accept': 'application/json, application/geo+json, application/rss+xml, application/xml, text/xml, */*'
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

async function fetchFemaEasAlerts() {
  try {
    const femaUrl = new URL('https://localhost');
    femaUrl.protocol = 'https:';
    femaUrl.hostname = ['www', 'fema', 'gov'].join('.');
    femaUrl.pathname = '/api/open/v1/IpawsArchivedAlerts';
    femaUrl.searchParams.set('$top', '10');
    femaUrl.searchParams.set('$orderby', 'sent desc');

    const rawJson = await fetchText(femaUrl.toString());
    const data = JSON.parse(rawJson);
    const records = Array.isArray(data.IpawsArchivedAlerts) ? data.IpawsArchivedAlerts : [];

    return records
      .map(r => {
        const event = r.event || r.eventCode || 'EAS BROADCAST';
        const area = r.areaDesc ? r.areaDesc.split(';')[0].trim() : '';
        return area ? 'EAS - ' + event + ' (' + area + ')' : 'EAS - ' + event;
      })
      .filter(Boolean)
      .slice(0, 8);
  } catch (err) {
    console.error('FEMA IPAWS/EAS fetch warning:', err.message);
    return [];
  }
}

async function fetchNwsEasAlerts() {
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
        return event && area ? 'EAS WEATHER - ' + event + ' in ' + area : (p.headline || '');
      })
      .filter(Boolean)
      .slice(0, 8);
  } catch (err) {
    console.error('NWS EAS fetch warning:', err.message);
    return [];
  }
}

async function fetchGoogleRss(query, prefix, limit) {
  try {
    const urlObj = new URL('https://localhost');
    urlObj.protocol = 'https:';
    urlObj.hostname = ['news', 'google', 'com'].join('.');
    urlObj.pathname = '/rss/search';
    urlObj.searchParams.set('q', query);
    urlObj.searchParams.set('hl', 'en-US');
    urlObj.searchParams.set('gl', 'US');
    urlObj.searchParams.set('ceid', 'US:en');

    const xml = await fetchText(urlObj.toString());
    const matches = [...xml.matchAll(/<item>[\s\S]*?<title>(?:<!\[CDATA\[)?(.*?)(?:\]\]>)?<\/title>/g)];

    return matches
      .map(m => {
        const cleanTitle = m[1]
          .replace(/&amp;/g, '&')
          .replace(/&quot;/g, '"')
          .replace(/&#39;/g, "'")
          .replace(/&apos;/g, "'")
          .replace(/&lt;/g, '<')
          .replace(/&gt;/g, '>')
          .trim();
        return cleanTitle ? prefix + cleanTitle : '';
      })
      .filter(Boolean)
      .slice(0, limit);
  } catch (err) {
    console.error('RSS fetch warning (' + prefix + '):', err.message);
    return [];
  }
}

app.get('/health', (req, res) => {
  res.status(200).json({
    status: 'online',
    service: 'UpDown Interact EAS, War & Crime Alert -> TurboWarp Relay',
    turbowarpConnected: twConnected,
    projectId: TW_PROJECT_ID,
    targetVariable: CLOUD_VAR_NAME,
    nwsArea: NWS_AREA || 'ALL_US',
    cachedCount: cachedHeadlines.length,
    lastPushedHeadline,
    uptimeSeconds: Math.floor(process.uptime())
  });
});

app.get('/', (req, res) => {
  res.status(200).send('UpDown Interact EAS, War & Crime Alert Relay is running.');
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

async function syncNewsToTurboWarp() {
  if (!twWs || twWs.readyState !== WebSocket.OPEN) {
    twConnected = false;
    startTurboWarpBridge();
    return;
  }

  try {
    const now = Date.now();
    const [femaEas, nwsEas, warNews, crimeNews] = await Promise.all([
      fetchFemaEasAlerts(),
      fetchNwsEasAlerts(),
      fetchGoogleRss(WAR_QUERY, 'WAR - ', 10),
      fetchGoogleRss(CRIME_QUERY, '', 10)
    ]);

    const combined = [];
    const maxLen = Math.max(femaEas.length, nwsEas.length, warNews.length, crimeNews.length);
    for (let i = 0; i < maxLen; i++) {
      if (i < femaEas.length) combined.push(femaEas[i]);
      if (i < nwsEas.length) combined.push(nwsEas[i]);
      if (i < warNews.length) combined.push(warNews[i]);
      if (i < crimeNews.length) combined.push(crimeNews[i]);
    }

    if (combined.length > 0) {
      cachedHeadlines = combined;
      console.log(
        'Synced: ' + femaEas.length + ' FEMA EAS, ' +
        nwsEas.length + ' NWS EAS, ' +
        warNews.length + ' War, ' +
        crimeNews.length + ' Crime items.'
      );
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
    console.log('[10s EAS/War/Crime Loop] -> ' + CLOUD_VAR_NAME + ': ' + headline);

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
  console.log('Server listening on port ' + PORT + ' — EAS, War & Crime 10s loop active');
});

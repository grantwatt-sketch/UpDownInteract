const express = require('express');
const http = require('http');
const WebSocket = require('ws');

const app = express();
const PORT = process.env.PORT || 8080;

app.use(express.json());

// Track connected clients: Map<WebSocket, { username, displayName, role, pfp, connectedAt }>
const onlineUsers = new Map();

// 1. Health Check Route (Point UptimeRobot / cron-job.org here every 5 mins)
app.get('/health', (req, res) => {
  res.status(200).json({
    status: 'online',
    service: 'UpDown Interact WSS',
    onlineCount: onlineUsers.size,
    uptimeSeconds: Math.floor(process.uptime())
  });
});

// Root route for quick browser verification
app.get('/', (req, res) => {
  res.status(200).send('UpDown Interact WebSocket Relay is running. Connect via wss://<your-domain>/interact');
});

const server = http.createServer(app);

// Attach WebSocket server strictly to /interact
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

wss.on('connection', (ws, req) => {
  ws.isAlive = true;

  ws.on('pong', () => {
    ws.isAlive = true;
  });

  // Welcome handshake
  ws.send(JSON.stringify({
    type: 'SYSTEM_WELCOME',
    message: 'Connected to UpDown Interact WSS relay.',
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
      // User logs into the Google Slides sidebar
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

      // Admin global top-banner pop-up announcement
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

      // Trolls (global or targeted), Server Boosts, and Audio/GIF triggers
      case 'TRIGGER_EVENT': {
        const sender = onlineUsers.get(ws);
        if (!sender) return;

        const payload = {
          type: 'LIVE_EVENT',
          eventType: String(data.eventType || 'TROLL'), // TROLL | SINGLE_TROLL | SERVER_BOOST
          assetName: String(data.assetName || ''),      // Matches filename without extension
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

      // Live feed ping for new posts, friend requests, or bans
      case 'SYNC_PING': {
        broadcast({
          type: 'SYNC_NOTIFY',
          scope: String(data.scope || 'ALL'), // POSTS | MAILBOX | BANS | FRIENDS
          targetUser: data.targetUser ? String(data.targetUser) : null,
          timestamp: Date.now()
        }, ws);
        break;
      }

            // Instant kick/ban enforcement while user is connected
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

      // 👇 PASTE YOUR NEW SCRATCH CASE RIGHT HERE 👇
      case 'SET_SCRATCH_CLOUD': {
        if (!scratchCloudSession) return;
        const varName = String(data.variable || '☁ bridge_data');
        const numVal = String(data.value || '0').replace(/[^0-9.-]/g, '');
        scratchCloudSession.set(varName, numVal);
        break;
      }

      default:
        break;
    }
  });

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

// Keep-alive heartbeat every 30s so proxies don't drop idle WebSocket connections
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

const ScratchCloud = require('scratch-cloud');
let scratchCloudSession = null;

async function startScratchBridge() {
  if (!process.env.SCRATCH_USER || !process.env.SCRATCH_PASS || !process.env.SCRATCH_PROJECT_ID) {
    console.log('Scratch credentials missing—skipping Scratch Cloud bridge.');
    return;
  }

  try {
    const session = await ScratchCloud.createSession(
      process.env.SCRATCH_USER,
      process.env.SCRATCH_PASS
    );
    scratchCloudSession = session.createCloudSession(process.env.SCRATCH_PROJECT_ID);
    await scratchCloudSession.connect();
    console.log('Connected to Scratch Cloud Project:', process.env.SCRATCH_PROJECT_ID);

    // Relay updates from Scratch -> Your WebSocket clients
    scratchCloudSession.on('set', (name, value) => {
      broadcast({
        type: 'SCRATCH_UPDATE',
        variable: name,
        value: value,
        timestamp: Date.now()
      });
    });
  } catch (err) {
    console.error('Scratch Cloud connection failed:', err.message);
  }
}

// Start the Scratch bridge right alongside your server
startScratchBridge();

server.listen(PORT, () => {
  console.log(`UpDown Interact WSS server listening on port ${PORT} (/interact)`);
});




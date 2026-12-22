import http from 'http';
import path from 'path';
import { fileURLToPath } from 'url';
import express from 'express';
import { Server } from 'socket.io';
import { TikTokLiveConnection, WebcastEvent, ControlEvent } from 'tiktok-live-connector';

const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);

const PORT = Number(process.env.PORT) || 3000;

const app = express();
const server = http.createServer(app);
const io = new Server(server, {
  cors: {
    origin: '*',
    methods: ['GET', 'POST']
  }
});

// Sajikan file statis dari folder "public"
app.use(express.static(path.join(__dirname, 'public')));

// State koneksi TikTok terpusat (single source of truth untuk HP 1 & HP 2)
let activeConnection = null;
let connectionAttemptId = 0;
let currentStatus = {
  connected: false,
  connecting: false,
  username: '',
  message: 'Menunggu koneksi TikTok Live...'
};

function broadcastStatus(partial) {
  currentStatus = { ...currentStatus, ...partial };
  io.emit('status', currentStatus);
}

function broadcastClientCount() {
  io.emit('clients-count', io.engine.clientsCount);
}

function sanitizeUsername(raw) {
  if (typeof raw !== 'string') return '';
  let clean = raw.trim();

  // Dukung jika user menempelkan URL penuh TikTok Live
  const urlMatch = clean.match(/tiktok\.com\/@([a-zA-Z0-9._]+)/i);
  if (urlMatch && urlMatch[1]) {
    clean = urlMatch[1];
  }

  // Hapus semua tanda '@' di awal dan spasi
  clean = clean.replace(/^@+/, '').replace(/\s+/g, '');
  // Sisakan karakter username TikTok yang valid
  clean = clean.replace(/[^a-zA-Z0-9._]/g, '');
  return clean;
}

function extractUser(data) {
  const user = data?.user || {};
  const uniqueId = user.displayId || user.uniqueId || data?.uniqueId || 'penonton';
  const nickname = user.nickname || data?.nickname || '';
  return {
    uniqueId: String(uniqueId),
    nickname: String(nickname),
    displayName: String(nickname || uniqueId)
  };
}

async function disconnectActiveConnection() {
  const prev = activeConnection;
  activeConnection = null;
  if (!prev) return;

  try {
    prev.removeAllListeners();
  } catch (_) {
    // Abaikan error pembersihan listener
  }

  try {
    await prev.disconnect();
  } catch (_) {
    // Abaikan jika koneksi sudah tertutup
  }
}

// Endpoint wake-up / health check untuk Render.com
app.get('/health', (_req, res) => {
  res.status(200).json({
    status: 'ok',
    uptime: Math.floor(process.uptime()),
    connected: currentStatus.connected,
    username: currentStatus.username
  });
});

// Fallback ke public/index.html untuk path root
app.get('/', (_req, res) => {
  res.sendFile(path.join(__dirname, 'public', 'index.html'));
});

io.on('connection', (socket) => {
  console.log(`[Socket] Client terhubung: ${socket.id} (total: ${io.engine.clientsCount})`);

  // Sinkronkan status terakhir dan jumlah perangkat saat HP 1 / HP 2 baru bergabung
  socket.emit('status', currentStatus);
  broadcastClientCount();

  // Mulai pantau TikTok Live
  socket.on('join-live', async (rawUsername) => {
    const username = sanitizeUsername(rawUsername);

    if (!username) {
      socket.emit('status', {
        ...currentStatus,
        connected: false,
        connecting: false,
        error: 'Username TikTok tidak valid. Contoh: @namakamu'
      });
      return;
    }

    const attemptId = ++connectionAttemptId;
    await disconnectActiveConnection();

    // Cek jika ada permintaan baru / stop-live selama menunggu disconnect
    if (attemptId !== connectionAttemptId) return;

    broadcastStatus({
      connected: false,
      connecting: true,
      username,
      message: `Menghubungkan ke live @${username}...`,
      error: undefined
    });

    let connection;
    try {
      connection = new TikTokLiveConnection(username, {
        processInitialData: false,
        enableExtendedGiftInfo: true
      });
    } catch (err) {
      if (attemptId !== connectionAttemptId) return;
      const errMsg = err?.message || 'Gagal menginisialisasi koneksi TikTok.';
      console.error(`[TikTok] Init error @${username}:`, errMsg);
      broadcastStatus({
        connected: false,
        connecting: false,
        username,
        message: '',
        error: errMsg
      });
      return;
    }

    activeConnection = connection;

    // Event penonton baru masuk
    connection.on(WebcastEvent.MEMBER, (data) => {
      if (attemptId !== connectionAttemptId) return;
      const { uniqueId, displayName } = extractUser(data);
      io.emit('member-join', {
        name: displayName,
        uniqueId,
        timestamp: Date.now()
      });
    });

    // Event gift masuk (filter streak agar tidak bunyi ganda)
    connection.on(WebcastEvent.GIFT, (data) => {
      if (attemptId !== connectionAttemptId) return;

      const giftType = data?.giftDetails?.giftType ?? data?.gift?.type ?? data?.giftType;
      const repeatEnd = Boolean(data?.repeatEnd);

      // Abaikan update sementara saat user masih spam klik gift streakable
      if (Number(giftType) === 1 && !repeatEnd) {
        return;
      }

      const { uniqueId, displayName } = extractUser(data);
      const giftName =
        data?.giftDetails?.giftName ||
        data?.extendedGiftInfo?.name ||
        data?.giftName ||
        'Gift';
      const giftId =
        data?.giftId != null
          ? String(data.giftId)
          : String(data?.giftDetails?.giftId ?? '');
      const repeatCount = Math.max(1, Number(data?.repeatCount) || 1);

      io.emit('gift-received', {
        sender: displayName,
        uniqueId,
        giftName: String(giftName),
        giftId,
        repeatCount,
        timestamp: Date.now()
      });
    });

    // Event stream berakhir
    connection.on(ControlEvent.STREAM_END, () => {
      if (attemptId !== connectionAttemptId) return;
      console.log(`[TikTok] Live @${username} telah berakhir.`);
      disconnectActiveConnection();
      broadcastStatus({
        connected: false,
        connecting: false,
        username,
        message: `Siaran live @${username} telah berakhir.`,
        error: undefined
      });
    });

    // Event koneksi terputus
    connection.on(ControlEvent.DISCONNECTED, () => {
      if (attemptId !== connectionAttemptId) return;
      console.log(`[TikTok] Terputus dari @${username}.`);
      activeConnection = null;
      broadcastStatus({
        connected: false,
        connecting: false,
        username,
        message: `Koneksi ke @${username} terputus.`,
        error: undefined
      });
    });

    // Event error internal TikTok connector
    connection.on(ControlEvent.ERROR, (err) => {
      if (attemptId !== connectionAttemptId) return;
      const detail = err?.info || err?.exception?.message || err?.message || 'Terjadi gangguan koneksi TikTok.';
      console.warn(`[TikTok] Warning/Error @${username}:`, detail);
      // Jangan timpa status connected jika hanya warning fetch gift list
      if (!currentStatus.connected) {
        broadcastStatus({
          connected: false,
          connecting: false,
          username,
          message: '',
          error: String(detail)
        });
      }
    });

    // Eksekusi koneksi
    try {
      const state = await connection.connect();
      if (attemptId !== connectionAttemptId) {
        await connection.disconnect().catch(() => {});
        return;
      }
      const roomId = state?.roomId || '';
      console.log(`[TikTok] Terhubung ke @${username} (roomId: ${roomId})`);
      broadcastStatus({
        connected: true,
        connecting: false,
        username,
        roomId: String(roomId),
        message: `Terhubung ke live @${username}!`,
        error: undefined
      });
    } catch (err) {
      if (attemptId !== connectionAttemptId) return;
      activeConnection = null;
      const rawMsg = err?.message || String(err || 'Gagal terhubung ke TikTok Live.');
      const friendlyMsg =
        /offline|not live|room id|found/i.test(rawMsg)
          ? `Akun @${username} sedang tidak live atau username salah.`
          : rawMsg;
      console.error(`[TikTok] Gagal connect @${username}:`, rawMsg);
      broadcastStatus({
        connected: false,
        connecting: false,
        username,
        message: '',
        error: friendlyMsg
      });
    }
  });

  // Hentikan pemantauan TikTok Live
  socket.on('stop-live', async () => {
    const prevUsername = currentStatus.username;
    connectionAttemptId++;
    await disconnectActiveConnection();
    console.log(`[TikTok] Pemantauan dihentikan oleh ${socket.id}`);
    broadcastStatus({
      connected: false,
      connecting: false,
      username: prevUsername,
      message: prevUsername
        ? `Pemantauan @${prevUsername} dihentikan.`
        : 'Pemantauan dihentikan.',
      error: undefined
    });
  });

  // Tes gift tersinkron antara HP 1 (visual) dan HP 2 (suara & kontrol)
  const TEST_GIFT_MAP = {
    rose: { name: 'Rose', id: 'test-rose' },
    donut: { name: 'Doughnut', id: 'test-donut' },
    coffee: { name: 'Coffee', id: 'test-coffee' },
    heart: { name: 'Finger Heart', id: 'test-heart' },
    cap: { name: 'Cap', id: 'test-cap' },
    crown: { name: 'Crown', id: 'test-crown' },
    rocket: { name: 'Rocket', id: 'test-rocket' },
    icecream: { name: 'Ice Cream Cone', id: 'test-icecream' },
    kiss: { name: 'Kiss', id: 'test-kiss' }
  };

  socket.on('test-gift', (payload) => {
    const giftType = String(payload?.giftType || '').toLowerCase();
    const rawSender = typeof payload?.sender === 'string' ? payload.sender.trim() : '';
    const sender = (rawSender || 'Penonton Uji').slice(0, 40);

    const mapped = TEST_GIFT_MAP[giftType];
    if (!mapped) {
      return;
    }

    const giftName = typeof payload?.giftName === 'string' && payload.giftName.trim()
      ? payload.giftName.trim().slice(0, 40)
      : mapped.name;

    console.log(`[Test Gift] ${giftType} (${giftName}) dari ${sender} (dipicu oleh ${socket.id})`);

    io.emit('gift-received', {
      sender,
      uniqueId: 'test_user',
      giftName,
      giftId: mapped.id,
      effectKey: giftType,
      repeatCount: 1,
      isTest: true,
      timestamp: Date.now()
    });
  });

  // Tes sapaan penonton baru tersinkron (opsional untuk tes dari HP 2 ke HP 1/2)
  socket.on('test-member', (payload) => {
    const rawName = typeof payload?.name === 'string' ? payload.name.trim() : '';
    const name = (rawName || 'Budi Santoso').slice(0, 40);
    io.emit('member-join', {
      name,
      uniqueId: 'test_viewer',
      isTest: true,
      timestamp: Date.now()
    });
  });

  socket.on('disconnect', () => {
    console.log(`[Socket] Client terputus: ${socket.id} (sisa: ${io.engine.clientsCount})`);
    broadcastClientCount();
  });
});

// Graceful shutdown untuk Render.com
async function shutdown() {
  console.log('[Server] Menutup server dengan rapi...');
  connectionAttemptId++;
  await disconnectActiveConnection();
  io.close();
  server.close(() => {
    process.exit(0);
  });
  setTimeout(() => process.exit(0), 3000).unref();
}

process.on('SIGTERM', shutdown);
process.on('SIGINT', shutdown);

server.listen(PORT, '0.0.0.0', () => {
  console.log(`Server TikTok Live Interaktif aktif di http://0.0.0.0:${PORT}`);
});

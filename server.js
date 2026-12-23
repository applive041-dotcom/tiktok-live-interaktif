import http from 'http';
import path from 'path';
import { fileURLToPath } from 'url';
import express from 'express';
import { Server } from 'socket.io';
import * as tiktokConnector from 'tiktok-live-connector';
import * as msedgeTtsPkg from 'msedge-tts';

const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);

const PORT = process.env.PORT || 3000;

// Dukungan aman tiktok-live-connector v2.x & fallback v1.x agar tidak crash saat start
const TikTokConnectionClass =
  tiktokConnector.TikTokLiveConnection ||
  tiktokConnector.WebcastPushConnection ||
  tiktokConnector.default?.TikTokLiveConnection ||
  tiktokConnector.default?.WebcastPushConnection ||
  null;

const WebcastEvent = tiktokConnector.WebcastEvent || {
  MEMBER: 'member',
  GIFT: 'gift',
  FOLLOW: 'follow',
  SHARE: 'share',
  SUB_NOTIFY: 'subNotify',
  SUPER_FAN: 'superFan',
  SUPER_FAN_JOIN: 'superFanJoin',
  BARRAGE: 'barrage'
};

const ControlEvent = tiktokConnector.ControlEvent || {
  DISCONNECTED: 'disconnected',
  STREAM_END: 'streamEnd',
  ERROR: 'error'
};

// Dukungan aman msedge-tts (Edge Neural TTS gratis tanpa API key)
const MsEdgeTTS = msedgeTtsPkg.MsEdgeTTS || msedgeTtsPkg.default?.MsEdgeTTS || null;
const TTS_OUTPUT_FORMAT =
  msedgeTtsPkg.OUTPUT_FORMAT?.AUDIO_24KHZ_48KBITRATE_MONO_MP3 ||
  msedgeTtsPkg.default?.OUTPUT_FORMAT?.AUDIO_24KHZ_48KBITRATE_MONO_MP3 ||
  'audio-24khz-48kbitrate-mono-mp3';

const ALLOWED_TTS_VOICES = new Set(['id-ID-GadisNeural', 'id-ID-ArdiNeural']);
const DEFAULT_TTS_VOICE = 'id-ID-GadisNeural';
const TTS_CACHE_MAX = 60;
const TTS_TIMEOUT_MS = 12000;
const ttsCache = new Map();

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

const app = express();
const server = http.createServer(app);
const io = new Server(server, {
  cors: {
    origin: '*',
    methods: ['GET', 'POST']
  }
});

// Sajikan file statis dari folder "public"
const publicDir = path.join(__dirname, 'public');
app.use(express.static(publicDir));

// Health check sederhana untuk Railway (status 200 "OK")
app.get('/health', (_req, res) => {
  res.status(200).send('OK');
});

// Sanitasi teks agar aman untuk SSML XML di Edge Neural TTS
function sanitizeTtsText(raw) {
  if (typeof raw !== 'string') return '';
  let text = raw
    // Hilangkan karakter kontrol & karakter berbahaya untuk XML SSML
    .replace(/[\u0000-\u001F\u007F]/g, ' ')
    .replace(/&/g, ' dan ')
    .replace(/[<>]/g, ' ')
    .replace(/["'`]/g, '')
    // Hilangkan emoji / simbol non-alfanumerik agar pelafalan lebih natural
    .replace(/[^\p{L}\p{N}\s.,!?;:\-()]/gu, ' ')
    .replace(/\s+/g, ' ')
    .trim();

  if (text.length > 260) {
    text = text.slice(0, 260).trim();
  }
  return text;
}

function getCachedTts(key) {
  if (!ttsCache.has(key)) return null;
  const buf = ttsCache.get(key);
  // Refresh urutan LRU
  ttsCache.delete(key);
  ttsCache.set(key, buf);
  return buf;
}

function setCachedTts(key, buf) {
  if (!buf || buf.length === 0 || buf.length > 1024 * 1024) return;
  if (ttsCache.has(key)) ttsCache.delete(key);
  ttsCache.set(key, buf);
  while (ttsCache.size > TTS_CACHE_MAX) {
    const oldestKey = ttsCache.keys().next().value;
    ttsCache.delete(oldestKey);
  }
}

function sanitizeTtsRate(val) {
  const s = typeof val === 'string' ? val.trim() : '';
  const m = s.match(/^([+-]?)(\d{1,2})%$/);
  if (!m) return '';
  const sign = m[1] === '-' ? -1 : 1;
  const num = Math.min(25, Math.max(0, Number(m[2]) || 0));
  if (num === 0) return '';
  return `${sign < 0 ? '-' : '+'}${num}%`;
}

function sanitizeTtsPitch(val) {
  const s = typeof val === 'string' ? val.trim() : '';
  const m = s.match(/^([+-]?)(\d{1,2})Hz$/i);
  if (!m) return '';
  const sign = m[1] === '-' ? -1 : 1;
  const num = Math.min(25, Math.max(0, Number(m[2]) || 0));
  if (num === 0) return '';
  return `${sign < 0 ? '-' : '+'}${num}Hz`;
}

async function synthesizeEdgeTts(text, voice, prosody = {}) {
  if (!MsEdgeTTS) {
    throw new Error('Library msedge-tts belum tersedia.');
  }

  return new Promise((resolve, reject) => {
    let settled = false;
    let tts = null;
    let timer = null;

    const cleanup = () => {
      if (timer) {
        clearTimeout(timer);
        timer = null;
      }
      if (tts) {
        try {
          tts.close();
        } catch (_) {}
        tts = null;
      }
    };

    const fail = (err) => {
      if (settled) return;
      settled = true;
      cleanup();
      reject(err instanceof Error ? err : new Error(String(err)));
    };

    const succeed = (buffer) => {
      if (settled) return;
      settled = true;
      cleanup();
      resolve(buffer);
    };

    timer = setTimeout(() => {
      fail(new Error('TTS timeout'));
    }, TTS_TIMEOUT_MS);

    (async () => {
      try {
        tts = new MsEdgeTTS();
        await tts.setMetadata(voice, TTS_OUTPUT_FORMAT);
        if (settled) return;

        const streamOpts = {};
        if (prosody.rate) streamOpts.rate = prosody.rate;
        if (prosody.pitch) streamOpts.pitch = prosody.pitch;
        const { audioStream } = Object.keys(streamOpts).length > 0
          ? tts.toStream(text, streamOpts)
          : tts.toStream(text);
        const chunks = [];

        audioStream.on('data', (chunk) => {
          if (!settled) chunks.push(chunk);
        });

        audioStream.on('end', () => {
          const buf = Buffer.concat(chunks);
          if (buf.length === 0) {
            fail(new Error('Audio TTS kosong'));
          } else {
            succeed(buf);
          }
        });

        audioStream.on('error', (err) => {
          fail(err);
        });
      } catch (err) {
        fail(err);
      }
    })();
  });
}

async function synthesizeWithRetry(text, voice, attempts = 2, prosody = {}) {
  let lastErr = null;
  for (let i = 0; i < attempts; i++) {
    try {
      return await synthesizeEdgeTts(text, voice, prosody);
    } catch (err) {
      lastErr = err;
      if (i < attempts - 1) {
        await new Promise((r) => setTimeout(r, 350));
      }
    }
  }
  throw lastErr || new Error('Gagal sintesis TTS');
}

// Endpoint diagnostik status Neural TTS untuk pengecekan cepat di Railway / Browser
app.get('/api/tts-check', (_req, res) => {
  res.setHeader('Access-Control-Allow-Origin', '*');
  if (!MsEdgeTTS) {
    return res.status(503).json({
      ok: false,
      engine: 'msedge-tts',
      error: 'Library msedge-tts belum terinstal di server.'
    });
  }
  return res.status(200).json({
    ok: true,
    engine: 'msedge-tts',
    voices: Array.from(ALLOWED_TTS_VOICES),
    cacheEntries: ttsCache.size
  });
});

// Endpoint TTS suara manusia natural (Microsoft Edge Neural TTS)
app.get('/api/tts', async (req, res) => {
  res.setHeader('Access-Control-Allow-Origin', '*');
  const rawText = typeof req.query.text === 'string' ? req.query.text : '';
  const requestedVoice = typeof req.query.voice === 'string' ? req.query.voice.trim() : DEFAULT_TTS_VOICE;
  const voice = ALLOWED_TTS_VOICES.has(requestedVoice) ? requestedVoice : DEFAULT_TTS_VOICE;
  const cleanText = sanitizeTtsText(rawText);

  if (!cleanText) {
    return res.status(400).json({ error: 'Parameter text wajib diisi.' });
  }

  if (!MsEdgeTTS) {
    return res.status(503).json({ error: 'Layanan Edge Neural TTS tidak tersedia di server.' });
  }

  const rate = sanitizeTtsRate(req.query.rate);
  const pitch = sanitizeTtsPitch(req.query.pitch);
  const prosody = {};
  if (rate) prosody.rate = rate;
  if (pitch) prosody.pitch = pitch;
  const hasProsody = Object.keys(prosody).length > 0;

  const sendMp3 = (buf, fromCache) => {
    res.setHeader('Content-Type', 'audio/mpeg');
    res.setHeader('Content-Length', String(buf.length));
    res.setHeader('Accept-Ranges', 'bytes');
    res.setHeader('Cache-Control', 'public, max-age=3600');
    res.setHeader('X-TTS-Engine', 'msedge-tts');
    res.setHeader('X-TTS-Voice', voice);
    res.setHeader('X-TTS-Prosody', hasProsody ? '1' : '0');
    res.setHeader('X-TTS-Cache', fromCache ? 'HIT' : 'MISS');
    return res.status(200).end(buf);
  };

  const cacheKey = `${voice}|${rate || '0%'}|${pitch || '0Hz'}:${cleanText}`;
  const cached = getCachedTts(cacheKey);
  if (cached) {
    return sendMp3(cached, true);
  }

  try {
    const audioBuffer = await synthesizeWithRetry(cleanText, voice, 2, prosody);
    setCachedTts(cacheKey, audioBuffer);
    console.log(`[TTS] OK ${voice} (${rate || '0%'}/${pitch || '0Hz'}, ${audioBuffer.length} bytes): "${cleanText.slice(0, 60)}"`);
    return sendMp3(audioBuffer, false);
  } catch (err) {
    console.warn(`[TTS] Gagal sintesis (${voice}):`, err?.message || err);
    return res.status(502).json({
      error: 'Gagal menghasilkan suara neural dari server.',
      detail: err?.message || String(err)
    });
  }
});

// Root selalu menampilkan public/index.html
app.get('/', (_req, res) => {
  res.sendFile(path.join(publicDir, 'index.html'));
});

// State koneksi TikTok terpusat (single source of truth untuk HP 1 & HP 2)
let activeConnection = null;
let connectionAttemptId = 0;
const clubJoinDedup = new Map();
const CLUB_JOIN_DEDUP_MS = 25000;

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

  // Hapus tanda '@' di awal dan spasi
  clean = clean.replace(/^@+/, '').replace(/\s+/g, '');
  clean = clean.replace(/[^a-zA-Z0-9._]/g, '');
  return clean;
}

function extractUser(data) {
  const user = data?.user || data?.common?.user || {};
  const uniqueId = user.displayId || user.uniqueId || data?.uniqueId || 'penonton';
  const nickname = user.nickname || data?.nickname || '';
  return {
    uniqueId: String(uniqueId),
    nickname: String(nickname),
    displayName: String(nickname || uniqueId)
  };
}

function emitClubJoin(data, eventType = 'subscribe') {
  const { uniqueId, displayName } = extractUser(data);
  const now = Date.now();
  const dedupKey = String(uniqueId || displayName).toLowerCase();
  const lastAt = clubJoinDedup.get(dedupKey) || 0;

  // Cegah duplikasi jika TikTok mengirim event ganda (misal subNotify + subscribe)
  if (now - lastAt < CLUB_JOIN_DEDUP_MS) return;
  clubJoinDedup.set(dedupKey, now);

  // Pangkas entri lama agar memori tetap ringan
  if (clubJoinDedup.size > 200) {
    for (const [key, ts] of clubJoinDedup.entries()) {
      if (now - ts > CLUB_JOIN_DEDUP_MS) clubJoinDedup.delete(key);
    }
  }

  console.log(`[Club Join] ${eventType} oleh @${uniqueId} (${displayName})`);
  io.emit('club_join', {
    name: displayName,
    uniqueId,
    eventType,
    timestamp: now
  });
}

async function disconnectActiveConnection() {
  clubJoinDedup.clear();
  const prev = activeConnection;
  activeConnection = null;
  if (!prev) return;

  try {
    prev.removeAllListeners();
  } catch (_) {}

  try {
    await prev.disconnect();
  } catch (_) {}
}

io.on('connection', (socket) => {
  console.log(`[Socket] Client terhubung: ${socket.id} (total: ${io.engine.clientsCount})`);

  // Sinkronkan status terakhir dan jumlah perangkat saat HP 1 / HP 2 baru masuk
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

    if (!TikTokConnectionClass) {
      broadcastStatus({
        connected: false,
        connecting: false,
        username,
        message: '',
        error: 'Library tiktok-live-connector belum tersedia atau versinya tidak cocok.'
      });
      return;
    }

    const attemptId = ++connectionAttemptId;
    await disconnectActiveConnection();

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
      connection = new TikTokConnectionClass(username, {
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
    connection.on(WebcastEvent.MEMBER || 'member', (data) => {
      if (attemptId !== connectionAttemptId) return;
      const { uniqueId, displayName } = extractUser(data);
      io.emit('member-join', {
        name: displayName,
        uniqueId,
        timestamp: Date.now()
      });
    });

    // Event Gabung Club / Subscribe / Super Fan / Follow / Share
    const registeredEvents = new Set();
    const listenClubEvent = (eventName, eventType) => {
      if (!eventName || registeredEvents.has(eventName)) return;
      registeredEvents.add(eventName);
      connection.on(eventName, (data) => {
        if (attemptId !== connectionAttemptId) return;
        emitClubJoin(data, eventType);
      });
    };

    listenClubEvent(WebcastEvent.SUB_NOTIFY || 'subNotify', 'subscribe');
    listenClubEvent('subscribe', 'subscribe');
    listenClubEvent(WebcastEvent.SUPER_FAN_JOIN || 'superFanJoin', 'super_fan');
    listenClubEvent(WebcastEvent.SUPER_FAN || 'superFan', 'super_fan');
    listenClubEvent(WebcastEvent.FOLLOW || 'follow', 'follow');
    listenClubEvent(WebcastEvent.SHARE || 'share', 'share');

    // Deteksi tambahan fan club join dari event barrage (badge / notifikasi klub)
    connection.on(WebcastEvent.BARRAGE || 'barrage', (data) => {
      if (attemptId !== connectionAttemptId) return;
      const content = String(
        data?.content?.defaultPattern ||
        data?.displayText?.defaultPattern ||
        data?.common?.displayText?.defaultPattern ||
        data?.msgText ||
        ''
      );
      if (/fan\s*club|gabung\s*club|join.*team|super\s*fan|joined.*club|bergabung.*klub/i.test(content)) {
        emitClubJoin(data, 'fan_club');
      }
    });

    // Event gift masuk (filter streak agar tidak bunyi ganda)
    connection.on(WebcastEvent.GIFT || 'gift', (data) => {
      if (attemptId !== connectionAttemptId) return;

      const giftType = data?.giftDetails?.giftType ?? data?.gift?.type ?? data?.giftType;
      const repeatEnd = Boolean(data?.repeatEnd);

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

    // Event siaran berakhir
    connection.on(ControlEvent.STREAM_END || 'streamEnd', () => {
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

    // Event terputus
    connection.on(ControlEvent.DISCONNECTED || 'disconnected', () => {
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

    // Event error internal connector
    connection.on(ControlEvent.ERROR || 'error', (err) => {
      if (attemptId !== connectionAttemptId) return;
      const detail = err?.info || err?.exception?.message || err?.message || 'Terjadi gangguan koneksi TikTok.';
      console.warn(`[TikTok] Warning/Error @${username}:`, detail);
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

    // Eksekusi koneksi ke TikTok Live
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
  socket.on('test-gift', (payload) => {
    const giftType = String(payload?.giftType || '').toLowerCase();
    const rawSender = typeof payload?.sender === 'string' ? payload.sender.trim() : '';
    const sender = (rawSender || 'Penonton Uji').slice(0, 40);

    const mapped = TEST_GIFT_MAP[giftType];
    if (!mapped) return;

    const giftName =
      typeof payload?.giftName === 'string' && payload.giftName.trim()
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

  // Tes sapaan penonton baru tersinkron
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

  // Tes gabung club VIP tersinkron antara HP 1 & HP 2
  socket.on('test-club-join', (payload) => {
    const rawName = typeof payload?.name === 'string' ? payload.name.trim() : '';
    const name = (rawName || 'Budi Santoso').slice(0, 40);
    console.log(`[Test Club Join] ${name} (dipicu oleh ${socket.id})`);
    io.emit('club_join', {
      name,
      uniqueId: name.toLowerCase().replace(/\s+/g, '_') || 'member_vip',
      eventType: 'test',
      isTest: true,
      timestamp: Date.now()
    });
  });

  socket.on('disconnect', () => {
    console.log(`[Socket] Client terputus: ${socket.id} (sisa: ${io.engine.clientsCount})`);
    broadcastClientCount();
  });
});

// Cegah proses crash karena error jaringan / WebSocket tak terduga
process.on('unhandledRejection', (reason) => {
  console.error('[Process] Unhandled Rejection:', reason);
});

process.on('uncaughtException', (err) => {
  console.error('[Process] Uncaught Exception:', err);
});

// Error binding port
server.on('error', (err) => {
  console.error('[Server] Gagal listen pada port ' + PORT + ':', err);
  process.exit(1);
});

// Graceful shutdown untuk Railway / Render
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
  console.log('Server running on port ' + PORT);
  if (!TikTokConnectionClass) {
    console.warn('[Warning] tiktok-live-connector class tidak terdeteksi — mode server & tes tetap aktif.');
  }
  if (!MsEdgeTTS) {
    console.warn('[Warning] msedge-tts tidak terdeteksi — frontend akan fallback ke Web Speech API.');
  }
});

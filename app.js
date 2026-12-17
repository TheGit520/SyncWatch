// ============================================================================
// SyncWatch — synchronized local MP4 playback
// ============================================================================
//
// SYNC MODEL (read this before changing anything)
// ----------------------------------------------------------------------------
// 1. Both sides first estimate the clock offset between devices with a small
//    NTP-style ping/pong exchange.  `state.peerOffset` is:
//
//        peerClock - localClock        (milliseconds)
//
// 2. PLAY is never sent as "play now".  It is sent as:
//
//        { type: "play", positionSeconds, startAtPeerMs }
//
//    where `startAtPeerMs` is the SENDER's local Date.now() value for a moment
//    ~3 seconds in the future.  The receiver converts it to its own clock:
//
//        localStart = startAtPeerMs - peerOffset
//
//    Both sides wait until their local start time and then seek+play.
//
// 3. PAUSE carries the exact position.  Both sides pause and seek to that
//    position, so they end on the same frame.  No clock conversion is needed.
//
// 4. SEEK is a scheduled seek+play (or seek while paused), using a short lead
//    time so both sides land on the target together.
//
// 5. There is NO per-second drift correction.  Heartbeats only measure drift
//    for the UI.  An optional "gentle correction" can nudge playbackRate for
//    2 seconds if drift exceeds 0.75 s, with an 8-second cooldown.
// ============================================================================

const APP_ID = 'syncwatch-v1-9f3c2a7e';

// CDN imports are done lazily so the page still loads if a CDN is blocked.
const MQTT_ESM_URL = 'https://cdn.jsdelivr.net/npm/mqtt@5/dist/mqtt.esm.js';
const TRYSTERO_URLS = {
  'trystero-nostr':   'https://cdn.jsdelivr.net/npm/trystero/+esm',
  'trystero-mqtt':    'https://cdn.jsdelivr.net/npm/@trystero-p2p/mqtt/+esm',
  'trystero-torrent': 'https://cdn.jsdelivr.net/npm/@trystero-p2p/torrent/+esm',
};

const MQTT_BROKERS = [
  'wss://broker.emqx.io:8084/mqtt',
  'wss://broker.hivemq.com:8001',
  'wss://test.mosquitto.org:8081/mqtt',
];

const LEAD_PLAY_MS = 3000;          // scheduled play lead time
const LEAD_SEEK_PLAYING_MS = 1500;  // scheduled seek while playing
const LEAD_SEEK_PAUSED_MS = 300;    // short lead when seeking while paused
const HEARTBEAT_MS = 2000;
const DRIFT_WARN_S = 0.75;
const CLOCK_PINGS = 5;
const CLOCK_PING_TIMEOUT_MS = 2000;

const DEFAULT_ICE = [
  { urls: 'stun:stun.cloudflare.com:3478' },
  { urls: 'stun:stun.l.google.com:19302' },
];

// ---------------------------------------------------------------------------
// Tiny helpers
// ---------------------------------------------------------------------------

const $ = id => document.getElementById(id);

function randomId() {
  if (globalThis.crypto?.randomUUID) {
    return crypto.randomUUID().replace(/-/g, '').slice(0, 10);
  }
  return Math.random().toString(36).slice(2, 12);
}

function now() {
  return Date.now();
}

function sleep(ms) {
  return new Promise(resolve => setTimeout(resolve, ms));
}

function fmt(seconds) {
  if (!isFinite(seconds) || seconds < 0) seconds = 0;
  const m = Math.floor(seconds / 60);
  const s = Math.floor(seconds % 60);
  return `${String(m).padStart(2, '0')}:${String(s).padStart(2, '0')}`;
}

function toast(message) {
  const el = $('toast');
  el.textContent = message;
  el.hidden = false;
  clearTimeout(toast._timer);
  toast._timer = setTimeout(() => { el.hidden = true; }, 3800);
}

function setStatus(kind, text) {
  const el = $('status');
  el.textContent = text;
  el.className = `status ${kind}`;
}

// ---------------------------------------------------------------------------
// State
// ---------------------------------------------------------------------------

const state = {
  myId: randomId(),
  session: 0,                 // increments on disconnect; old async work checks it

  transport: null,
  peerId: null,               // logical peer ID, used only for leader election
  peerCount: 0,
  lastPeerSeen: 0,

  peerOffset: 0,              // peerClock - localClock, ms
  offsetReady: false,
  clockBusy: false,
  clockRetry: null,

  suppress: false,            // suppress local event -> broadcast loops
  suppressTimer: null,
  pendingStart: null,         // setTimeout handle for a scheduled start
  pendingRemote: null,        // remote action received before video metadata

  drift: 0,
  autoCorrect: false,
  lastCorrection: 0,
  syncedRate: 1,

  seen: new Set(),            // message dedupe (MQTT multi-broker)
  seekDrag: false,
  fileLoaded: false,
  videoUrl: null,
  subUrl: null,

  helloTimer: null,
  peerTimer: null,

  manual: {
    pc: null,
    dc: null,
    closing: false,
  },
};

// ---------------------------------------------------------------------------
// DOM
// ---------------------------------------------------------------------------

const video = $('video');
const placeholder = $('placeholder');

// ---------------------------------------------------------------------------
// Clock conversion
// ---------------------------------------------------------------------------

function peerToLocal(peerMs) {
  // peerMs is a timestamp in the peer's clock.  Convert it to our clock.
  return peerMs - state.peerOffset;
}

// ---------------------------------------------------------------------------
// Generic send.  Every message is wrapped with senderId + msgId so MQTT
// multi-broker duplicates and self-echoes can be ignored.
// ---------------------------------------------------------------------------

function send(msg) {
  if (!state.transport) return;
  const envelope = { ...msg, senderId: state.myId, msgId: randomId() };
  try {
    state.transport.send(envelope);
  } catch (err) {
    console.warn('[send] failed', err);
  }
}

// ---------------------------------------------------------------------------
// Clock offset estimation (NTP-style)
// ---------------------------------------------------------------------------

const pongWaiters = new Map();
let pingSeq = 0;

function waitForPong(id, timeoutMs) {
  return new Promise(resolve => {
    const timer = setTimeout(() => {
      pongWaiters.delete(id);
      resolve(null);
    }, timeoutMs);
    pongWaiters.set(id, { resolve, timer });
  });
}

function resolvePong(msg) {
  const waiter = pongWaiters.get(msg.id);
  if (!waiter) return;
  clearTimeout(waiter.timer);
  pongWaiters.delete(msg.id);
  waiter.resolve(msg);
}

async function measureClockOffset() {
  if (state.clockBusy || !state.transport || state.peerCount === 0) return;

  state.clockBusy = true;
  const session = state.session;
  const samples = [];

  try {
    for (let i = 0; i < CLOCK_PINGS; i++) {
      if (session !== state.session || state.peerCount === 0) return;

      const t0 = now();
      const id = `${state.myId}:${++pingSeq}`;
      send({ type: 'ping', id, t0 });

      const pong = await waitForPong(id, CLOCK_PING_TIMEOUT_MS);
      if (session !== state.session) return;

      if (pong && typeof pong.t1 === 'number') {
        const t3 = now();
        // Standard NTP offset formula.  The peer answers immediately, so
        // server-send time == server-receive time == t1.
        samples.push(((pong.t1 - t0) + (pong.t1 - t3)) / 2);
      }

      await sleep(80);
    }
  } finally {
    state.clockBusy = false;
  }

  if (session !== state.session) return;

  if (!samples.length) {
    // Retry once shortly if the first exchange was lost.
    clearTimeout(state.clockRetry);
    state.clockRetry = setTimeout(() => {
      if (state.peerCount > 0 && !state.offsetReady) measureClockOffset();
    }, 1500);
    return;
  }

  samples.sort((a, b) => a - b);
  state.peerOffset = samples[Math.floor(samples.length / 2)];
  state.offsetReady = true;

  updatePeerUI();
  maybeRequestState();
}

// ---------------------------------------------------------------------------
// Peer / connection helpers
// ---------------------------------------------------------------------------

function markConnected() {
  if (state.peerCount === 0) {
    state.peerCount = 1;
    state.stateRequested = false;
    setStatus('connected', 'Connected — 1 peer');
    measureClockOffset();
  }
  state.lastPeerSeen = now();
  updatePeerUI();
}

function handleHello(msg) {
  if (!msg.id || msg.id === state.myId) return;

  const isNew = state.peerCount === 0;
  state.peerId = msg.id;
  state.lastPeerSeen = now();

  if (isNew) {
    markConnected();
    send({ type: 'hello-ack', id: state.myId });
  }

  maybeRequestState();
}

function maybeRequestState() {
  if (!state.peerCount || !state.offsetReady || !state.peerId || state.stateRequested) {
    return;
  }
  // Deterministic leader: the peer with the larger random ID asks for state.
  if (state.myId > state.peerId) {
    state.stateRequested = true;
    send({ type: 'request-state' });
  }
}

function resetPeerState() {
  state.session++;
  clearPendingStart();
  clearTimeout(state.clockRetry);
  state.clockRetry = null;

  state.peerId = null;
  state.peerCount = 0;
  state.offsetReady = false;
  state.peerOffset = 0;
  state.stateRequested = false;
  state.pendingRemote = null;
  state.seen.clear();
  state.drift = 0;
  state.lastPeerSeen = 0;
  state.clockBusy = false;
  state.lastCorrection = 0;

  updatePeerUI();
  updateDriftUI();
}

// ---------------------------------------------------------------------------
// Message handling
// ---------------------------------------------------------------------------

function handleMessage(msg) {
  if (!msg || typeof msg !== 'object') return;
  if (msg.senderId === state.myId) return; // MQTT self-echo

  if (msg.msgId) {
    if (state.seen.has(msg.msgId)) return;
    state.seen.add(msg.msgId);
    if (state.seen.size > 900) {
      state.seen.delete(state.seen.values().next().value);
    }
  }

  state.lastPeerSeen = now();

  switch (msg.type) {
    case 'hello':
      handleHello(msg);
      break;

    case 'hello-ack':
      // Nothing else needed; lastPeerSeen was updated above.
      break;

    case 'ping':
      send({
        type: 'pong',
        id: msg.id,
        t0: msg.t0,
        t1: now(),
      });
      break;

    case 'pong':
      resolvePong(msg);
      break;

    case 'play':
      onRemotePlay(msg);
      break;

    case 'pause':
      onRemotePause(msg);
      break;

    case 'seek':
      onRemoteSeek(msg);
      break;

    case 'rate':
      onRemoteRate(msg);
      break;

    case 'heartbeat':
      onHeartbeat(msg);
      break;

    case 'request-state':
      sendState();
      break;

    case 'state':
      onRemoteState(msg);
      break;

    default:
      console.debug('[msg] unknown type', msg.type);
  }
}

// ---------------------------------------------------------------------------
// Video readiness / pending remote actions
// ---------------------------------------------------------------------------

function ensureVideo() {
  return !!video.src && video.readyState >= 1; // HAVE_METADATA
}

function storePendingRemote(msg) {
  state.pendingRemote = msg;
}

function applyPendingRemote() {
  const msg = state.pendingRemote;
  if (!msg) return;
  state.pendingRemote = null;

  if (msg.type === 'play') onRemotePlay(msg);
  else if (msg.type === 'pause') onRemotePause(msg);
  else if (msg.type === 'seek') onRemoteSeek(msg);
  else if (msg.type === 'state') onRemoteState(msg);
}

// ---------------------------------------------------------------------------
// Scheduled start / seek
// ---------------------------------------------------------------------------

function clearPendingStart() {
  if (state.pendingStart) {
    clearTimeout(state.pendingStart);
    state.pendingStart = null;
  }
  updatePlayButton();
}

/**
 * Schedule a seek and optional play at a LOCAL start time.
 *
 * localStartMs      local clock timestamp
 * positionSeconds   target position
 * shouldPlay        play after seeking?
 * rate              playback rate to apply
 */
function scheduleAt(localStartMs, positionSeconds, shouldPlay, rate) {
  clearPendingStart();

  const delay = Math.max(0, localStartMs - now());

  // Pause immediately while waiting, so we don't keep playing past the target.
  if (!video.paused) {
    suppressFor(150, () => video.pause());
  }

  state.pendingStart = setTimeout(() => {
    state.pendingStart = null;
    if (!ensureVideo()) {
      updatePlayButton();
      return;
    }

    const safeRate = (
      typeof rate === 'number' && isFinite(rate) && rate > 0
    ) ? rate : video.playbackRate;

    suppressFor(shouldPlay ? 900 : 500, () => {
      try {
        if (Math.abs(video.currentTime - positionSeconds) > 0.04) {
          video.currentTime = positionSeconds;
        }
        if (Math.abs(video.playbackRate - safeRate) > 0.01) {
          video.playbackRate = safeRate;
        }
        if (shouldPlay) {
          video.play().catch(err => {
            console.warn('[play] rejected', err);
            if (err?.name === 'NotAllowedError') showGesturePrompt();
          });
        }
      } catch (err) {
        console.warn('[scheduleAt] failed', err);
      }
    });

    updatePlayButton();
  }, delay);

  updatePlayButton();
}

function applyPause(positionSeconds) {
  clearPendingStart();

  suppressFor(500, () => {
    if (!video.paused) video.pause();
    if (ensureVideo() && Math.abs(video.currentTime - positionSeconds) > 0.04) {
      try {
        video.currentTime = positionSeconds;
      } catch (err) {
        console.warn('[applyPause] seek failed', err);
      }
    }
  });

  updatePlayButton();
}

// ---------------------------------------------------------------------------
// Remote handlers
// ---------------------------------------------------------------------------

function onRemotePlay(msg) {
  if (!ensureVideo()) {
    storePendingRemote(msg);
    return;
  }

  const localStart = peerToLocal(msg.startAtPeerMs);
  scheduleAt(localStart, msg.positionSeconds, true, video.playbackRate);
}

function onRemotePause(msg) {
  if (!ensureVideo()) {
    storePendingRemote(msg);
    return;
  }
  applyPause(msg.positionSeconds);
}

function onRemoteSeek(msg) {
  if (!ensureVideo()) {
    storePendingRemote(msg);
    return;
  }

  const localStart = peerToLocal(msg.startAtPeerMs);
  scheduleAt(
    localStart,
    msg.positionSeconds,
    !!msg.wasPlaying,
    video.playbackRate,
  );
}

function onRemoteRate(msg) {
  if (typeof msg.rate !== 'number' || !isFinite(msg.rate) || msg.rate <= 0) return;

  state.syncedRate = msg.rate;
  setRateUI(msg.rate);

  suppressFor(300, () => {
    video.playbackRate = msg.rate;
  });
}

function onHeartbeat(msg) {
  if (!state.offsetReady || !state.fileLoaded) return;

  const localPeerTime = peerToLocal(msg.atPeerMs);
  const elapsed = Math.max(0, (now() - localPeerTime) / 1000);

  let expected = msg.positionSeconds;
  if (msg.playing) expected += elapsed * msg.rate;

  if (video.duration && isFinite(video.duration)) {
    expected = Math.min(expected, video.duration);
  }

  const drift = video.currentTime - expected;
  state.drift = drift;
  updateDriftUI();

  if (
    state.autoCorrect &&
    msg.playing &&
    !video.paused &&
    !state.pendingStart &&
    Math.abs(drift) > DRIFT_WARN_S &&
    now() - state.lastCorrection > 8000
  ) {
    gentleCorrect(drift);
  }
}

function onRemoteState(msg) {
  if (!msg.hasVideo) {
    // Peer has no file loaded.  If we do, push our state back so they can
    // snap once they load their file.
    if (state.fileLoaded) sendState();
    return;
  }

  if (!state.fileLoaded) {
    storePendingRemote(msg);
    return;
  }

  const localPeerTime = peerToLocal(msg.atPeerMs);
  const elapsed = Math.max(0, (now() - localPeerTime) / 1000);

  let target = msg.positionSeconds;
  if (msg.playing) target += elapsed * msg.rate;

  if (video.duration && isFinite(video.duration)) {
    target = Math.min(target, video.duration);
  }

  const localStart = now() + 500;
  scheduleAt(localStart, target, !!msg.playing, msg.rate);
  setRateUI(msg.rate);
}

function sendState() {
  send({
    type: 'state',
    positionSeconds: video.currentTime || 0,
    playing: !video.paused,
    rate: video.playbackRate || 1,
    hasVideo: state.fileLoaded,
    atPeerMs: now(),
  });
}

// ---------------------------------------------------------------------------
// Gentle one-time correction (optional, never per-second)
// ---------------------------------------------------------------------------

function gentleCorrect(drift) {
  if (state.pendingStart) return;

  state.lastCorrection = now();

  // Local ahead of peer -> slow down.  Local behind -> speed up.
  const correctionRate = drift > 0 ? 0.96 : 1.04;

  suppressFor(100, () => {
    video.playbackRate = correctionRate;
  });

  toast(`Gentle correction: ${correctionRate.toFixed(2)}× for 2 s`);

  setTimeout(() => {
    if (state.suppress) return;
    suppressFor(100, () => {
      video.playbackRate = state.syncedRate;
    });
  }, 2000);
}

// ---------------------------------------------------------------------------
// Suppression helper: prevents programmatic seeks/plays from being broadcast
// as if the user did them.
// ---------------------------------------------------------------------------

function suppressFor(ms, fn) {
  state.suppress = true;
  try {
    fn();
  } finally {
    clearTimeout(state.suppressTimer);
    state.suppressTimer = setTimeout(() => {
      state.suppress = false;
    }, ms);
  }
}

// ---------------------------------------------------------------------------
// Local user actions
// ---------------------------------------------------------------------------

function updatePlayButton() {
  const btn = $('toggleBtn');
  if (state.pendingStart) {
    btn.textContent = '⏳ Cancel start';
    return;
  }
  btn.textContent = video.paused ? '▶ Play' : '⏸ Pause';
}

function userPlay() {
  if (!state.fileLoaded) {
    toast('Load an MP4 first');
    return;
  }

  if (state.peerCount > 0 && !state.offsetReady) {
    toast('Still syncing clocks — try again in a second');
    return;
  }

  const positionSeconds = video.currentTime;

  if (state.peerCount === 0) {
    video.play().catch(err => {
      console.warn('[play] rejected', err);
      if (err?.name === 'NotAllowedError') showGesturePrompt();
    });
    return;
  }

  // IMPORTANT: send our LOCAL timestamp.  The receiver converts it with its
  // own peerOffset.  We do not convert before sending.
  const localStart = now() + LEAD_PLAY_MS;
  send({
    type: 'play',
    positionSeconds,
    startAtPeerMs: localStart,
  });

  scheduleAt(localStart, positionSeconds, true, video.playbackRate);
}

function userPause() {
  if (!state.fileLoaded) return;
  if (video.paused && !state.pendingStart) return;

  clearPendingStart();

  const positionSeconds = video.currentTime;
  if (state.peerCount > 0) {
    send({
      type: 'pause',
      positionSeconds,
      atPeerMs: now(),
    });
  }

  applyPause(positionSeconds);
}

function togglePlay() {
  if (state.pendingStart) {
    // Clicking "Cancel start" cancels the scheduled play on both sides.
    clearPendingStart();
    if (state.peerCount > 0) {
      send({
        type: 'pause',
        positionSeconds: video.currentTime,
        atPeerMs: now(),
      });
    }
    toast('Scheduled play cancelled');
    updatePlayButton();
    return;
  }

  if (video.paused) userPlay();
  else userPause();
}

function userSeek(seconds) {
  if (!state.fileLoaded) return;

  if (state.peerCount > 0 && !state.offsetReady) {
    toast('Still syncing clocks — try again in a second');
    return;
  }

  const wasPlaying = !video.paused && !state.pendingStart;
  const duration = isFinite(video.duration) ? video.duration : seconds;
  const positionSeconds = Math.max(0, Math.min(seconds, duration));

  if (state.peerCount === 0) {
    suppressFor(300, () => {
      video.currentTime = positionSeconds;
    });
    return;
  }

  // While paused, apply locally immediately and give the peer a short lead.
  // While playing, schedule both sides together so they land on the same frame.
  if (!wasPlaying) {
    suppressFor(300, () => {
      video.currentTime = positionSeconds;
    });

    const localStart = now() + LEAD_SEEK_PAUSED_MS;
    send({
      type: 'seek',
      positionSeconds,
      wasPlaying: false,
      startAtPeerMs: localStart,
    });
    return;
  }

  const localStart = now() + LEAD_SEEK_PLAYING_MS;
  send({
    type: 'seek',
    positionSeconds,
    wasPlaying: true,
    startAtPeerMs: localStart,
  });

  scheduleAt(localStart, positionSeconds, true, video.playbackRate);
}

function userRate(rate) {
  if (!isFinite(rate) || rate <= 0) return;

  state.syncedRate = rate;

  if (state.peerCount > 0 && state.offsetReady) {
    send({
      type: 'rate',
      rate,
      atPeerMs: now(),
    });
  }

  suppressFor(200, () => {
    video.playbackRate = rate;
  });

  setRateUI(rate);
}

// ---------------------------------------------------------------------------
// Heartbeat + drift UI
// ---------------------------------------------------------------------------

function sendHeartbeat() {
  if (!state.transport || state.peerCount === 0 || !state.offsetReady || !state.fileLoaded) {
    return;
  }

  send({
    type: 'heartbeat',
    positionSeconds: video.currentTime,
    playing: !video.paused,
    rate: video.playbackRate || 1,
    atPeerMs: now(),
  });
}

function updatePeerUI() {
  $('peerState').textContent = state.peerCount ? '1 peer' : 'none';
  $('offset').textContent = state.offsetReady
    ? `${state.peerOffset >= 0 ? '+' : ''}${Math.round(state.peerOffset)} ms`
    : '—';
}

function updateDriftUI() {
  const el = $('drift');

  if (!state.peerCount || !state.fileLoaded) {
    el.textContent = '—';
    el.className = '';
    return;
  }

  el.textContent = `${state.drift >= 0 ? '+' : ''}${state.drift.toFixed(2)} s`;

  const abs = Math.abs(state.drift);
  el.className = abs < 0.3 ? 'good' : abs < DRIFT_WARN_S ? 'warn' : 'bad';
}

function setRateUI(rate) {
  const sel = $('rate');
  if (![...sel.options].some(opt => Number(opt.value) === rate)) {
    const opt = document.createElement('option');
    opt.value = String(rate);
    opt.textContent = `${rate}×`;
    sel.appendChild(opt);
  }
  sel.value = String(rate);
}

// ---------------------------------------------------------------------------
// Video element wiring
// ---------------------------------------------------------------------------

function showGesturePrompt() {
  placeholder.hidden = false;
  placeholder.textContent = 'Browser blocked autoplay — click here to resume';
  placeholder.onclick = () => {
    placeholder.hidden = true;
    placeholder.onclick = null;
    video.play().catch(() => {});
  };
}

function updateTimeUI() {
  const duration = isFinite(video.duration) ? video.duration : 0;
  $('timeLabel').textContent = `${fmt(video.currentTime)} / ${fmt(duration)}`;

  if (!state.seekDrag && duration > 0) {
    $('seek').value = String(Math.round((video.currentTime / duration) * 1000));
  }
}

function onLoadedMetadata() {
  state.fileLoaded = true;
  placeholder.hidden = true;
  updateTimeUI();
  applyPendingRemote();
  maybeRequestState();
}

video.addEventListener('loadedmetadata', onLoadedMetadata);

video.addEventListener('timeupdate', updateTimeUI);

video.addEventListener('play', updatePlayButton);
video.addEventListener('pause', updatePlayButton);

video.addEventListener('ended', () => {
  updatePlayButton();
  if (state.peerCount > 0 && state.fileLoaded) {
    send({
      type: 'pause',
      positionSeconds: video.duration,
      atPeerMs: now(),
    });
  }
});

video.addEventListener('error', () => {
  toast('Video error: the browser may not support this MP4 codec');
});

// ---------------------------------------------------------------------------
// File pickers
// ---------------------------------------------------------------------------

$('file').addEventListener('change', event => {
  const file = event.target.files?.[0];
  if (!file) return;

  if (state.videoUrl) URL.revokeObjectURL(state.videoUrl);
  state.videoUrl = URL.createObjectURL(file);

  state.fileLoaded = false;
  state.pendingRemote = null;

  video.src = state.videoUrl;
  video.load();

  $('fileName').textContent = file.name;
  placeholder.hidden = false;
  placeholder.textContent = 'Loading video…';
  placeholder.onclick = null;

  toast('MP4 loaded locally. Nothing was uploaded.');
});

$('subFile').addEventListener('change', event => {
  const file = event.target.files?.[0];
  if (!file) return;

  if (state.subUrl) URL.revokeObjectURL(state.subUrl);
  state.subUrl = URL.createObjectURL(file);

  [...video.querySelectorAll('track')].forEach(track => track.remove());

  const track = document.createElement('track');
  track.kind = 'subtitles';
  track.label = 'Subtitle';
  track.srclang = 'en';
  track.src = state.subUrl;
  track.default = true;

  video.appendChild(track);

  const textTrack = video.textTracks[video.textTracks.length - 1];
  if (textTrack) textTrack.mode = 'showing';

  toast('Subtitles loaded locally (not synced)');
});

// ---------------------------------------------------------------------------
// Transport: MQTT direct (no WebRTC)
// ---------------------------------------------------------------------------

function getCustomRelays() {
  return $('customRelays').value
    .split('\n')
    .map(line => line.trim())
    .filter(line => /^wss:\/\//i.test(line));
}

function getIceServers() {
  const raw = $('iceServers').value.trim();
  if (!raw) return null;

  try {
    const parsed = JSON.parse(raw);
    if (!Array.isArray(parsed) || parsed.length === 0) return null;
    return parsed;
  } catch (err) {
    toast('ICE server JSON is invalid');
    return null;
  }
}

function connectMqttClient(connect, url) {
  return new Promise((resolve, reject) => {
    let client;

    try {
      client = connect(url, {
        clientId: `sw_${state.myId}_${Math.random().toString(36).slice(2, 6)}`,
        clean: true,
        reconnectPeriod: 3000,
        connectTimeout: 4000,
        protocolVersion: 4,
      });
    } catch (err) {
      reject(err);
      return;
    }

    let settled = false;

    const finish = (ok, value) => {
      if (settled) return;
      settled = true;
      clearTimeout(timer);

      if (ok) resolve(value);
      else reject(value);
    };

    const timer = setTimeout(() => {
      try { client.end(true); } catch (_) {}
      finish(false, new Error(`MQTT timeout: ${url}`));
    }, 5000);

    client.once('connect', () => finish(true, client));
    client.once('error', err => {
      try { client.end(true); } catch (_) {}
      finish(false, err);
    });

    // Prevent unhandled errors after connect/reconnect attempts.
    client.on('error', () => {});
  });
}

async function connectMqttDirect(roomId) {
  const mod = await import(MQTT_ESM_URL);
  const mqtt = mod.default || mod;
  const connect = mqtt.connect || mod.connect;

  if (typeof connect !== 'function') {
    throw new Error('mqtt.js did not export connect()');
  }

  const custom = getCustomRelays();
  const urls = custom.length ? custom : MQTT_BROKERS;

  setStatus('connecting', `MQTT: trying ${urls.length} broker(s)…`);

  const results = await Promise.allSettled(
    urls.map(url => connectMqttClient(connect, url)),
  );

  const clients = results
    .filter(result => result.status === 'fulfilled')
    .map(result => result.value);

  if (clients.length === 0) {
    throw new Error('No MQTT broker was reachable');
  }

  const topic = `syncwatch/v1/${roomId}`;

  const publishAll = msg => {
    const payload = JSON.stringify(msg);
    for (const client of clients) {
      try {
        client.publish(topic, payload, { qos: 0 });
      } catch (err) {
        console.warn('[mqtt] publish failed', err);
      }
    }
  };

  // Set transport before subscribing so any immediate incoming message can
  // trigger a reply (clock ping/pong, state, etc.).
  state.transport = {
    kind: 'mqtt-direct',
    send: publishAll,
    disconnect: () => {
      for (const client of clients) {
        try { client.end(true); } catch (_) {}
      }
    },
  };

  const onMessage = (receivedTopic, payload) => {
    if (receivedTopic !== topic) return;
    try {
      handleMessage(JSON.parse(payload.toString()));
    } catch (err) {
      console.warn('[mqtt] bad message', err);
    }
  };

  clients.forEach(client => client.on('message', onMessage));

  await Promise.all(
    clients.map(client => new Promise((resolve, reject) => {
      client.subscribe(topic, { qos: 0 }, err => err ? reject(err) : resolve());
    })),
  );

  const alive = new Set(clients);

  clients.forEach(client => {
    client.on('close', () => {
      alive.delete(client);
      if (alive.size === 0 && state.transport?.kind === 'mqtt-direct') {
        state.peerCount = 0;
        state.peerId = null;
        setStatus('disconnected', 'MQTT connection lost');
        updatePeerUI();
      }
    });
  });

  const sendHello = () => {
    if (state.transport?.kind !== 'mqtt-direct') return;
    send({ type: 'hello', id: state.myId });
  };

  clearInterval(state.helloTimer);
  state.helloTimer = setInterval(sendHello, 3000);
  sendHello();

  clearInterval(state.peerTimer);
  state.peerTimer = setInterval(() => {
    if (state.peerCount > 0 && now() - state.lastPeerSeen > 9000) {
      state.peerCount = 0;
      state.peerId = null;
      state.offsetReady = false;
      state.stateRequested = false;
      setStatus('waiting', 'Peer silent — waiting…');
      updatePeerUI();
    }
  }, 2000);

  setStatus(
    'waiting',
    `MQTT connected (${clients.length} broker${clients.length > 1 ? 's' : ''}); waiting for peer…`,
  );
}

// ---------------------------------------------------------------------------
// Transport: Trystero (WebRTC)
// ---------------------------------------------------------------------------

function buildTrysteroConfig(choice) {
  const config = { appId: APP_ID };
  const custom = getCustomRelays();

  let relayUrls = null;
  if (custom.length) {
    relayUrls = custom;
  } else if (choice === 'trystero-mqtt') {
    relayUrls = MQTT_BROKERS;
  }
  // For trystero-nostr and trystero-torrent with no custom URLs, leave
  // Trystero's built-in relay/tracker pool untouched.

  if (relayUrls?.length) {
    config.relayConfig = { urls: relayUrls };
    config.relayUrls = relayUrls; // older Trystero compatibility
  }

  const ice = getIceServers();
  if (ice) config.rtcConfig = { iceServers: ice };

  return config;
}

async function connectTrystero(choice, roomId) {
  const mod = await import(TRYSTERO_URLS[choice]);
  const joinRoom = mod.joinRoom || mod.default?.joinRoom;

  if (typeof joinRoom !== 'function') {
    throw new Error('Trystero joinRoom() not found');
  }

  const config = buildTrysteroConfig(choice);
  const room = joinRoom(config, roomId);
  const action = room.makeAction('sync');

  action.onMessage = data => {
    if (typeof data === 'string') {
      try { data = JSON.parse(data); } catch (_) { return; }
    }
    handleMessage(data);
  };

  state.transport = {
    kind: choice,
    send: msg => action.send(msg),
    disconnect: () => room.leave(),
  };

  room.onPeerJoin = () => {
    markConnected();
    send({ type: 'hello', id: state.myId });

    // Retry hello once if the first one raced with channel setup.
    setTimeout(() => {
      if (state.peerCount > 0 && !state.peerId) {
        send({ type: 'hello', id: state.myId });
      }
    }, 1200);
  };

  room.onPeerLeave = () => {
    resetPeerState();
    setStatus('waiting', 'Peer left — waiting…');
  };

  setStatus('waiting', 'Signalling ready; waiting for peer…');

  // Handle the case where a peer is already in the room.
  const peers = room.getPeers?.();
  const peerIds = peers instanceof Map
    ? [...peers.keys()]
    : Object.keys(peers || {});

  if (peerIds.length > 0) {
    markConnected();
    send({ type: 'hello', id: state.myId });
  }
}

// ---------------------------------------------------------------------------
// Transport: manual SDP (copy/paste, no signalling server)
// ---------------------------------------------------------------------------

function waitForIceGathering(pc) {
  return new Promise(resolve => {
    if (pc.iceGatheringState === 'complete') {
      resolve();
      return;
    }

    const done = () => {
      if (pc.iceGatheringState === 'complete') {
        pc.removeEventListener('icegatheringstatechange', done);
        resolve();
      }
    };

    pc.addEventListener('icegatheringstatechange', done);
    setTimeout(resolve, 5000); // don't hang forever
  });
}

function setupDataChannel(dc) {
  state.manual.dc = dc;

  dc.onopen = () => {
    if (state.manual.closing) return;

    state.transport = {
      kind: 'manual',
      send: msg => {
        try {
          dc.send(JSON.stringify(msg));
        } catch (err) {
          console.warn('[manual] send failed', err);
        }
      },
      disconnect: () => {
        try { dc.close(); } catch (_) {}
      },
    };

    markConnected();
    send({ type: 'hello', id: state.myId });
    setStatus('connected', 'Manual SDP connected');
  };

  dc.onmessage = event => {
    try {
      handleMessage(JSON.parse(event.data));
    } catch (err) {
      console.warn('[manual] bad message', err);
    }
  };

  dc.onclose = () => {
    if (state.manual.closing) return;
    state.transport = null;
    resetPeerState();
    setStatus('disconnected', 'Manual connection closed');
  };

  dc.onerror = err => console.warn('[manual] data channel error', err);
}

function closeManualPcOnly() {
  state.manual.closing = true;

  if (state.manual.dc) {
    try { state.manual.dc.close(); } catch (_) {}
    state.manual.dc = null;
  }

  if (state.manual.pc) {
    try { state.manual.pc.close(); } catch (_) {}
    state.manual.pc = null;
  }

  state.manual.closing = false;
  state.transport = null;
}

function closeManual() {
  closeManualPcOnly();
}

function newManualPeerConnection() {
  return new RTCPeerConnection({
    iceServers: getIceServers() || DEFAULT_ICE,
  });
}

function wireManualConnectionState(pc) {
  pc.onconnectionstatechange = () => {
    const s = pc.connectionState;
    if (s === 'connected') setStatus('connected', 'Manual SDP connected');
    else if (s === 'failed') setStatus('error', 'Manual SDP failed — try a TURN server');
    else if (s === 'disconnected') setStatus('reconnecting', 'Manual SDP disconnected…');
  };

  pc.oniceconnectionstatechange = () => {
    const s = pc.iceConnectionState;
    if (s === 'failed') setStatus('error', 'ICE failed — a TURN server is likely required');
  };
}

async function manualCreateOffer() {
  closeManualPcOnly();

  const pc = newManualPeerConnection();
  state.manual.pc = pc;
  wireManualConnectionState(pc);

  const dc = pc.createDataChannel('sync', { ordered: true });
  setupDataChannel(dc);

  const offer = await pc.createOffer();
  await pc.setLocalDescription(offer);
  await waitForIceGathering(pc);

  $('localSdp').value = pc.localDescription.sdp;
  setStatus('manual', 'Offer ready — copy it to your peer');
  toast('Offer ready. Send the “My SDP” text to your peer.');
}

async function manualCreateAnswer() {
  const remoteSdp = $('remoteSdp').value.trim();
  if (!remoteSdp) {
    toast('Paste the offer into “Remote SDP” first');
    return;
  }

  closeManualPcOnly();

  const pc = newManualPeerConnection();
  state.manual.pc = pc;
  wireManualConnectionState(pc);

  pc.ondatachannel = event => setupDataChannel(event.channel);

  try {
    await pc.setRemoteDescription({ type: 'offer', sdp: remoteSdp });
    const answer = await pc.createAnswer();
    await pc.setLocalDescription(answer);
    await waitForIceGathering(pc);

    $('localSdp').value = pc.localDescription.sdp;
    setStatus('manual', 'Answer ready — copy it back to Person A');
    toast('Answer ready. Send the “My SDP” text back.');
  } catch (err) {
    console.error(err);
    setStatus('error', `SDP error: ${err.message}`);
  }
}

async function manualAcceptAnswer() {
  const remoteSdp = $('remoteSdp').value.trim();
  if (!remoteSdp) {
    toast('Paste the answer into “Remote SDP” first');
    return;
  }

  if (!state.manual.pc) {
    toast('Create an offer first');
    return;
  }

  try {
    await state.manual.pc.setRemoteDescription({ type: 'answer', sdp: remoteSdp });
    setStatus('connecting', 'Manual SDP: connecting…');
  } catch (err) {
    console.error(err);
    setStatus('error', `SDP error: ${err.message}`);
  }
}

// ---------------------------------------------------------------------------
// Connect / disconnect
// ---------------------------------------------------------------------------

async function disconnect() {
  clearPendingStart();

  clearInterval(state.helloTimer);
  state.helloTimer = null;

  clearInterval(state.peerTimer);
  state.peerTimer = null;

  clearTimeout(state.clockRetry);
  state.clockRetry = null;

  if (state.transport) {
    const transport = state.transport;
    state.transport = null;
    try { await transport.disconnect(); } catch (_) {}
  }

  closeManual();
  resetPeerState();
  setStatus('disconnected', 'Disconnected');
  updatePlayButton();
}

async function connect() {
  await disconnect();

  const roomId = $('room').value.trim();
  if (!roomId) {
    toast('Enter a room code');
    return;
  }

  const choice = $('transport').value;
  if (choice === 'manual') {
    toast('Use the manual SDP panel below');
    return;
  }

  try {
    if (choice === 'mqtt-direct') {
      await connectMqttDirect(roomId);
    } else {
      await connectTrystero(choice, roomId);
    }
  } catch (err) {
    console.error(err);
    setStatus('error', `Connection failed: ${err.message || err}`);
    toast('Connection failed. Try another transport or manual SDP.');
  }
}

// ---------------------------------------------------------------------------
// UI wiring
// ---------------------------------------------------------------------------

function updateTransportUI() {
  const manual = $('transport').value === 'manual';
  $('manualPanel').hidden = !manual;

  const btn = $('connectBtn');
  btn.disabled = manual;
  btn.textContent = manual ? 'Use manual panel ↓' : 'Connect';
}

function genRoom() {
  const chars = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789';
  let room = '';
  const values = new Uint32Array(8);

  if (globalThis.crypto?.getRandomValues) {
    crypto.getRandomValues(values);
    for (let i = 0; i < 8; i++) room += chars[values[i] % chars.length];
  } else {
    for (let i = 0; i < 8; i++) {
      room += chars[Math.floor(Math.random() * chars.length)];
    }
  }

  $('room').value = room;
}

$('transport').addEventListener('change', () => {
  disconnect();
  updateTransportUI();
});

$('genRoom').addEventListener('click', genRoom);
$('connectBtn').addEventListener('click', connect);
$('disconnectBtn').addEventListener('click', disconnect);

$('toggleBtn').addEventListener('click', togglePlay);

$('seek').addEventListener('input', event => {
  state.seekDrag = true;
  const duration = isFinite(video.duration) ? video.duration : 0;
  const seconds = (Number(event.target.value) / 1000) * duration;
  $('timeLabel').textContent = `${fmt(seconds)} / ${fmt(duration)}`;
});

$('seek').addEventListener('change', event => {
  state.seekDrag = false;
  const duration = isFinite(video.duration) ? video.duration : 0;
  const seconds = (Number(event.target.value) / 1000) * duration;
  userSeek(seconds);
});

$('rate').addEventListener('change', event => {
  userRate(Number(event.target.value));
});

$('volume').addEventListener('input', event => {
  video.volume = Number(event.target.value);
});

$('fullscreenBtn').addEventListener('click', () => {
  if (video.requestFullscreen) video.requestFullscreen().catch(() => {});
});

$('pipBtn').addEventListener('click', async () => {
  if (!document.pictureInPictureEnabled || !video.requestPictureInPicture) {
    toast('Picture-in-Picture is not supported in this browser');
    return;
  }
  try {
    if (document.pictureInPictureElement) await document.exitPictureInPicture();
    else await video.requestPictureInPicture();
  } catch (err) {
    toast('PiP failed');
  }
});

$('resyncBtn').addEventListener('click', () => {
  if (!state.peerCount) {
    toast('No peer connected');
    return;
  }
  state.stateRequested = true;
  send({ type: 'request-state' });
  toast('Requested peer state');
});

$('pushBtn').addEventListener('click', () => {
  if (!state.peerCount) {
    toast('No peer connected');
    return;
  }
  sendState();
  toast('Pushed my current state');
});

$('createOfferBtn').addEventListener('click', manualCreateOffer);
$('createAnswerBtn').addEventListener('click', manualCreateAnswer);
$('acceptAnswerBtn').addEventListener('click', manualAcceptAnswer);

$('autoCorrect').addEventListener('change', event => {
  state.autoCorrect = event.target.checked;
  toast(state.autoCorrect
    ? 'Gentle auto-correction enabled (one nudge per 8 s max)'
    : 'Gentle auto-correction disabled');
});

// ---------------------------------------------------------------------------
// Init
// ---------------------------------------------------------------------------

$('iceServers').value = JSON.stringify(DEFAULT_ICE, null, 2);

genRoom();
updateTransportUI();
updatePeerUI();
updateDriftUI();
updatePlayButton();

// Heartbeat for drift display / peer liveness.  It never corrects by itself.
setInterval(sendHeartbeat, HEARTBEAT_MS);

// Clean up object URLs when leaving the page.
window.addEventListener('beforeunload', () => {
  if (state.videoUrl) URL.revokeObjectURL(state.videoUrl);
  if (state.subUrl) URL.revokeObjectURL(state.subUrl);
  disconnect();
});

// Debug handle: inspect clock/drift/state from DevTools.
window.SW = state;

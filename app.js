// ============================================================================
// SyncWatch — synchronized local MP4 playback
// ============================================================================
// Sync model (unchanged):
//   1. NTP-style clock offset
//   2. PLAY scheduled at future timestamp
//   3. PAUSE carries exact position
//   4. SEEK is a scheduled seek (+play if playing)
//   5. No continuous drift correction
//   6. request-state / state recovery
// ============================================================================

const MQTT_ESM_URL = 'https://cdn.jsdelivr.net/npm/mqtt@5/dist/mqtt.esm.js';

const MQTT_BROKERS = [
  'wss://broker.hivemq.com:8001',
  'wss://broker.emqx.io:8084/mqtt',
  'wss://test.mosquitto.org:8081/mqtt',
];

const LEAD_PLAY_MS = 3000;
const LEAD_SEEK_PLAYING_MS = 1500;
const LEAD_SEEK_PAUSED_MS = 300;
const HEARTBEAT_MS = 2000;
const CLOCK_PINGS = 5;
const CLOCK_PING_TIMEOUT_MS = 2000;

const CHROME_HIDE_MS = 2500;
const TOAST_MS = 2400;
const PEER_TOAST_THROTTLE_MS = 1500;
const BROADCAST_DEDUPE_MS = 150;

const REACTIONS = [
  '😀', '😁', '😊', '😍', '😘', '🤭', '🤣', '🥹', '🥲', '🥺',
  '😈', '🤤', '🫣', '😑', '😵‍💫', '😱', '🤯', '😫', '😭', '😡',
  '❤️‍🔥', '💖', '🫀', '🦋', '💋', '🫦', '💤', '🍽', '👍', '❓',
];
const REACTION_RATE_MS = 250;
const REACTION_MAX_CONCURRENT = 15;

const DEBUG = new URLSearchParams(location.search).has('debug');

// ---------------------------------------------------------------------------
// State
// ---------------------------------------------------------------------------

const state = {
  myId: randomId(),
  session: 0,
  fileSession: 0,           // increments on new file load; used to cancel stale subtitle extraction

  transport: null,
  peerId: null,
  peerCount: 0,
  peerHasFile: false,
  peerHasSubtitles: false,
  peerFileName: '',
  lastPeerSeen: 0,
  connectionState: 'offline',
  lastConnectedTransport: null,

  peerOffset: 0,
  offsetReady: false,
  clockBusy: false,
  clockRetry: null,

  suppress: false,
  suppressTimer: null,
  pendingStart: null,
  pendingRemote: null,

  drift: 0,
  seen: new Set(),
  seekDrag: false,

  fileLoaded: false,
  fileName: '',
  videoUrl: null,
  srtText: null,
  subtitleCues: [],
  subtitleOffset: 0,
  subtitleVisible: true,
  // 'none' | 'srt' | 'embedded' (custom overlay) | 'embedded-native' (browser fallback)
  subtitleSource: 'none',
  embeddedTracks: [],
  activeEmbeddedTrack: -1,

  rate: 1,
  volume: 1,
  muted: false,
  lastBroadcast: {},

  helloTimer: null,
  peerTimer: null,
  connectInFlight: false,

  lastReactionTime: 0,
  reactionNodes: [],
  overflowOpen: false,

  // Tap-to-reveal state (mobile only)
  lastPointerType: 'mouse',
  chromeWasHiddenOnTouchDown: false,
};

// ---------------------------------------------------------------------------
// Utilities
// ---------------------------------------------------------------------------

function $ (id) { return document.getElementById(id); }
function randomId () {
  if (globalThis.crypto?.randomUUID) return crypto.randomUUID().replace(/-/g, '').slice(0, 10);
  return Math.random().toString(36).slice(2, 12);
}
function now () { return Date.now(); }
function sleep (ms) { return new Promise(r => setTimeout(r, ms)); }

function fmt (sec) {
  if (!isFinite(sec) || sec < 0) sec = 0;
  const h = Math.floor(sec / 3600);
  const m = Math.floor((sec % 3600) / 60);
  const s = Math.floor(sec % 60);
  if (h > 0) return `${h}:${String(m).padStart(2, '0')}:${String(s).padStart(2, '0')}`;
  return `${m}:${String(s).padStart(2, '0')}`;
}

const toastEl = $('toast');
let toastTimer = null;
function toast (msg, ms = TOAST_MS) {
  toastEl.textContent = msg;
  toastEl.hidden = false;
  clearTimeout(toastTimer);
  toastTimer = setTimeout(() => { toastEl.hidden = true; }, ms);
}

let lastPeerToast = 0;
function peerToast (msg) {
  const t = performance.now();
  if (t - lastPeerToast < PEER_TOAST_THROTTLE_MS) return;
  lastPeerToast = t;
  toast(msg);
}

function setConnectionState (s, transportLabel) {
  state.connectionState = s;
  const labels = {
    offline: 'Offline',
    connecting: 'Connecting…',
    waiting: 'Waiting for peer',
    connected: 'Connected',
    reconnecting: 'Reconnecting…',
    error: 'Connection error',
  };
  let label = labels[s] || 'Offline';
  const tLabel = transportLabel || state.lastConnectedTransport;
  if (s === 'connected' && tLabel) {
    label = `Connected · ${tLabel}`;
    if (state.peerHasFile && state.fileLoaded) label += ' · Ready';
  }
  $('connectionLabel').textContent = label;
  $('connectionPill').dataset.state = s;
  const cs = $('connectionStatus');
  if (cs) { cs.textContent = label; cs.dataset.kind = s; }
  if (DEBUG) $('dbgState').textContent = s;
}

function setFileInfo (name, duration) {
  $('fileName').textContent = name || 'No file';
  $('fileDuration').textContent = duration && isFinite(duration) ? fmt(duration) : '';
}

// ---------------------------------------------------------------------------
// Clock sync (unchanged)
// ---------------------------------------------------------------------------

function peerToLocal (peerMs) { return peerMs - state.peerOffset; }

const pongWaiters = new Map();
let pingSeq = 0;

function waitForPong (id, timeoutMs) {
  return new Promise(resolve => {
    const timer = setTimeout(() => { pongWaiters.delete(id); resolve(null); }, timeoutMs);
    pongWaiters.set(id, { resolve, timer });
  });
}
function resolvePong (msg) {
  const w = pongWaiters.get(msg.id);
  if (!w) return;
  clearTimeout(w.timer);
  pongWaiters.delete(msg.id);
  w.resolve(msg);
}

async function measureClockOffset () {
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
        samples.push(((pong.t1 - t0) + (pong.t1 - t3)) / 2);
      }
      await sleep(80);
    }
  } finally {
    state.clockBusy = false;
  }
  if (session !== state.session) return;
  if (!samples.length) {
    clearTimeout(state.clockRetry);
    state.clockRetry = setTimeout(() => {
      if (state.peerCount > 0 && !state.offsetReady) measureClockOffset();
    }, 1500);
    return;
  }
  samples.sort((a, b) => a - b);
  state.peerOffset = samples[Math.floor(samples.length / 2)];
  state.offsetReady = true;
  updateDebugPanel();
  maybeRequestState();
}

// ---------------------------------------------------------------------------
// Send / receive (unchanged)
// ---------------------------------------------------------------------------

function send (msg) {
  if (!state.transport) return;
  const envelope = { ...msg, senderId: state.myId, msgId: randomId() };
  try { state.transport.send(envelope); }
  catch (err) { console.warn('[send] failed', err); }
}

function broadcast (msg) {
  const t = performance.now();
  const key = msg.type;
  if (state.lastBroadcast[key] && t - state.lastBroadcast[key] < BROADCAST_DEDUPE_MS) return;
  state.lastBroadcast[key] = t;
  send(msg);
}

function handleMessage (msg) {
  if (!msg || typeof msg !== 'object') return;
  if (msg.senderId === state.myId) return;
  if (msg.msgId) {
    if (state.seen.has(msg.msgId)) return;
    state.seen.add(msg.msgId);
    if (state.seen.size > 900) state.seen.delete(state.seen.values().next().value);
  }
  state.lastPeerSeen = now();

  switch (msg.type) {
    case 'hello':            handleHello(msg); break;
    case 'hello-ack':        break;
    case 'ping':             send({ type: 'pong', id: msg.id, t0: msg.t0, t1: now() }); break;
    case 'pong':             resolvePong(msg); break;
    case 'play':             onRemotePlay(msg); break;
    case 'pause':            onRemotePause(msg); break;
    case 'seek':             onRemoteSeek(msg); break;
    case 'rate':             onRemoteRate(msg); break;
    case 'heartbeat':        onHeartbeat(msg); break;
    case 'request-state':    sendState(); break;
    case 'state':            onRemoteState(msg); break;
    case 'file-info':        onPeerFileInfo(msg); break;
    case 'subtitle':         onRemoteSubtitle(msg); break;
    case 'subtitle-request': sendLocalSubtitle(); break;
    case 'reaction':         onRemoteReaction(msg); break;
    default:                 console.debug('[msg] unknown', msg.type);
  }
}

function handleHello (msg) {
  if (!msg.id || msg.id === state.myId) return;
  const isNew = state.peerCount === 0;
  state.peerId = msg.id;
  state.lastPeerSeen = now();
  state.peerHasFile = !!msg.fileInfo;
  state.peerFileName = msg.fileInfo?.name || '';
  state.peerHasSubtitles = !!msg.hasSubtitles;
  if (isNew) {
    markConnected();
    send({ type: 'hello-ack', id: state.myId });
    if (msg.hasSubtitles && !state.srtText) send({ type: 'subtitle-request' });
  }
  setConnectionState('connected');
  maybeRequestState();
}

function markConnected () {
  if (state.peerCount === 0) {
    state.peerCount = 1;
    state.stateRequested = false;
    setConnectionState('connected');
    measureClockOffset();
  }
  state.lastPeerSeen = now();
  updateDebugPanel();
}

function maybeRequestState () {
  if (!state.peerCount || !state.offsetReady || !state.peerId || state.stateRequested) return;
  if (state.myId > state.peerId) {
    state.stateRequested = true;
    send({ type: 'request-state' });
  }
}

function sendState () {
  send({
    type: 'state',
    positionSeconds: video.currentTime || 0,
    playing: !video.paused,
    rate: video.playbackRate || 1,
    hasVideo: state.fileLoaded,
    atPeerMs: now(),
  });
}

function sendLocalSubtitle () {
  if (state.srtText) send({ type: 'subtitle', text: state.srtText });
}

function onPeerFileInfo (msg) {
  state.peerHasFile = !!msg.info;
  state.peerFileName = msg.info?.name || '';
  setConnectionState(state.connectionState);
}

function onRemoteSubtitle (msg) {
  if (typeof msg.text !== 'string' || !msg.text.length) return;
  state.srtText = msg.text;
  state.subtitleCues = parseSrt(msg.text);
  state.subtitleSource = 'srt';
  state.subtitleVisible = true;
  state.activeEmbeddedTrack = -1;
  applySubtitleState();
  updateSubtitleStatus();
  renderSubtitleAt(video.currentTime);
  toast('Subtitles synced from peer');
}

// ---------------------------------------------------------------------------
// Video handling (unchanged)
// ---------------------------------------------------------------------------

function ensureVideo () { return !!video.src && video.readyState >= 1; }
function storePendingRemote (msg) { state.pendingRemote = msg; }

function applyPendingRemote () {
  const m = state.pendingRemote;
  if (!m) return;
  state.pendingRemote = null;
  switch (m.type) {
    case 'play':  onRemotePlay(m); break;
    case 'pause': onRemotePause(m); break;
    case 'seek':  onRemoteSeek(m); break;
    case 'state': onRemoteState(m); break;
  }
}

function clearPendingStart () {
  if (state.pendingStart) {
    clearTimeout(state.pendingStart);
    state.pendingStart = null;
  }
  updatePlayUI();
}

function scheduleAt (localStartMs, positionSeconds, shouldPlay, rate) {
  clearPendingStart();
  const delay = Math.max(0, localStartMs - now());
  if (!video.paused) suppressFor(150, () => video.pause());
  state.pendingStart = setTimeout(() => {
    state.pendingStart = null;
    if (!ensureVideo()) { updatePlayUI(); return; }
    const safeRate = (typeof rate === 'number' && isFinite(rate) && rate > 0) ? rate : video.playbackRate;
    suppressFor(shouldPlay ? 900 : 500, () => {
      try {
        if (Math.abs(video.currentTime - positionSeconds) > 0.04) video.currentTime = positionSeconds;
        if (Math.abs(video.playbackRate - safeRate) > 0.01) video.playbackRate = safeRate;
        if (shouldPlay) {
          video.play().catch(err => {
            if (err?.name === 'NotAllowedError') showGesturePrompt();
          });
        }
      } catch (err) { console.warn('[scheduleAt]', err); }
    });
    updatePlayUI();
  }, delay);
  updatePlayUI();
}

function applyPause (positionSeconds) {
  clearPendingStart();
  suppressFor(500, () => {
    if (!video.paused) video.pause();
    if (ensureVideo() && Math.abs(video.currentTime - positionSeconds) > 0.04) {
      try { video.currentTime = positionSeconds; } catch (err) { console.warn(err); }
    }
  });
  updatePlayUI();
}

function onRemotePlay (msg) {
  if (!ensureVideo()) { storePendingRemote(msg); return; }
  const localStart = peerToLocal(msg.startAtPeerMs);
  scheduleAt(localStart, msg.positionSeconds, true, video.playbackRate);
  peerToast('Peer started playback');
}

function onRemotePause (msg) {
  if (!ensureVideo()) { storePendingRemote(msg); return; }
  applyPause(msg.positionSeconds);
  peerToast('Peer paused');
}

function onRemoteSeek (msg) {
  if (!ensureVideo()) { storePendingRemote(msg); return; }
  const localStart = peerToLocal(msg.startAtPeerMs);
  scheduleAt(localStart, msg.positionSeconds, !!msg.wasPlaying, video.playbackRate);
  if (msg.wasPlaying) peerToast('Peer seeked');
}

function onRemoteRate (msg) {
  if (typeof msg.rate !== 'number' || !isFinite(msg.rate) || msg.rate <= 0) return;
  state.rate = msg.rate;
  setRateUI(msg.rate);
  suppressFor(300, () => {
    video.playbackRate = msg.rate;
    if (Math.abs(video.playbackRate - msg.rate) > 0.01) {
      video.playbackRate = 1;
      state.rate = 1;
      setRateUI(1);
      send({ type: 'rate', rate: 1, atPeerMs: now() });
      toast('Rate not supported — reset to 1×');
    }
  });
  peerToast(`Peer rate: ${msg.rate}×`);
}

function onHeartbeat (msg) {
  if (!DEBUG || !state.offsetReady || !state.fileLoaded) return;
  const localPeerTime = peerToLocal(msg.atPeerMs);
  const elapsed = Math.max(0, (now() - localPeerTime) / 1000);
  let expected = msg.positionSeconds;
  if (msg.playing) expected += elapsed * msg.rate;
  if (video.duration && isFinite(video.duration)) expected = Math.min(expected, video.duration);
  state.drift = video.currentTime - expected;
  updateDebugPanel();
}

function onRemoteState (msg) {
  if (!msg.hasVideo) {
    if (state.fileLoaded) sendState();
    return;
  }
  if (!state.fileLoaded) { storePendingRemote(msg); return; }
  const localPeerTime = peerToLocal(msg.atPeerMs);
  const elapsed = Math.max(0, (now() - localPeerTime) / 1000);
  let target = msg.positionSeconds;
  if (msg.playing) target += elapsed * msg.rate;
  if (video.duration && isFinite(video.duration)) target = Math.min(target, video.duration);
  const localStart = now() + 500;
  scheduleAt(localStart, target, !!msg.playing, msg.rate);
  setRateUI(msg.rate);
  state.rate = msg.rate;
}

function suppressFor (ms, fn) {
  state.suppress = true;
  try { fn(); }
  finally {
    clearTimeout(state.suppressTimer);
    state.suppressTimer = setTimeout(() => { state.suppress = false; }, ms);
  }
}

// ---------------------------------------------------------------------------
// Local actions (unchanged)
// ---------------------------------------------------------------------------

function userPlay () {
  if (!state.fileLoaded) { toast('Load an MP4 first'); return; }
  if (state.peerCount > 0 && !state.offsetReady) { toast('Syncing clocks — try again'); return; }
  if (!video.paused) return;

  const positionSeconds = video.currentTime;
  if (state.peerCount === 0) {
    video.play().catch(err => { if (err?.name === 'NotAllowedError') showGesturePrompt(); });
    return;
  }
  const localStart = now() + LEAD_PLAY_MS;
  broadcast({ type: 'play', positionSeconds, startAtPeerMs: localStart });
  scheduleAt(localStart, positionSeconds, true, video.playbackRate);
}

function userPause () {
  if (!state.fileLoaded) return;
  if (video.paused && !state.pendingStart) return;
  clearPendingStart();
  const positionSeconds = video.currentTime;
  if (state.peerCount > 0) {
    broadcast({ type: 'pause', positionSeconds, atPeerMs: now() });
  }
  applyPause(positionSeconds);
}

function togglePlay () {
  if (!state.fileLoaded) return;
  if (state.pendingStart) {
    clearPendingStart();
    if (state.peerCount > 0) broadcast({ type: 'pause', positionSeconds: video.currentTime, atPeerMs: now() });
    updatePlayUI();
    return;
  }
  if (video.paused) userPlay(); else userPause();
}

function userSeek (seconds) {
  if (!state.fileLoaded) return;
  if (state.peerCount > 0 && !state.offsetReady) { toast('Syncing clocks — try again'); return; }
  const wasPlaying = !video.paused && !state.pendingStart;
  const duration = isFinite(video.duration) ? video.duration : seconds;
  const positionSeconds = Math.max(0, Math.min(seconds, duration));
  if (state.peerCount === 0) {
    suppressFor(300, () => { video.currentTime = positionSeconds; });
    return;
  }
  if (!wasPlaying) {
    suppressFor(300, () => { video.currentTime = positionSeconds; });
    const localStart = now() + LEAD_SEEK_PAUSED_MS;
    broadcast({ type: 'seek', positionSeconds, wasPlaying: false, startAtPeerMs: localStart });
    return;
  }
  const localStart = now() + LEAD_SEEK_PLAYING_MS;
  broadcast({ type: 'seek', positionSeconds, wasPlaying: true, startAtPeerMs: localStart });
  scheduleAt(localStart, positionSeconds, true, video.playbackRate);
}

function userRate (rate) {
  if (!isFinite(rate) || rate <= 0) return;
  if (Math.abs(rate - state.rate) < 0.001 && Math.abs(video.playbackRate - rate) < 0.01) return;
  state.rate = rate;
  if (state.peerCount > 0 && state.offsetReady) {
    broadcast({ type: 'rate', rate, atPeerMs: now() });
  }
  suppressFor(200, () => {
    video.playbackRate = rate;
    if (Math.abs(video.playbackRate - rate) > 0.01) {
      video.playbackRate = 1;
      state.rate = 1;
      setRateUI(1);
      toast('Rate not supported — reset to 1×');
      if (state.peerCount > 0) send({ type: 'rate', rate: 1, atPeerMs: now() });
    }
  });
}

function skipRelative (delta) {
  if (!state.fileLoaded) return;
  const target = video.currentTime + delta;
  const duration = isFinite(video.duration) ? video.duration : target;
  userSeek(Math.max(0, Math.min(target, duration)));
}

function resyncToPeer () {
  if (!state.peerCount) { toast('No peer connected'); return; }
  state.stateRequested = true;
  send({ type: 'request-state' });
  toast('Resynced to peer');
}

function sendHeartbeat () {
  if (!state.transport || state.peerCount === 0 || !state.offsetReady || !state.fileLoaded) return;
  send({
    type: 'heartbeat',
    positionSeconds: video.currentTime,
    playing: !video.paused,
    rate: video.playbackRate || 1,
    atPeerMs: now(),
  });
}

// ============================================================================
// CONNECTION LAYER — MQTT direct only (manual SDP removed)
// ============================================================================

function getBrokerList () {
  const custom = ($('customRelays').value || '')
    .split('\n').map(s => s.trim()).filter(s => /^wss:\/\//i.test(s));
  if (custom.length) return custom;
  const persisted = localStorage.getItem('sw.mqttBroker');
  if (persisted && /^wss:\/\//i.test(persisted)) {
    return [persisted, ...MQTT_BROKERS.filter(b => b !== persisted)];
  }
  return [...MQTT_BROKERS];
}

function connectOneBroker (connect, url) {
  return new Promise((resolve, reject) => {
    let client;
    try {
      client = connect(url, {
        clientId: `sw_${state.myId}_${Math.random().toString(36).slice(2, 6)}`,
        clean: true,
        reconnectPeriod: 3000,
        connectTimeout: 4500,
        protocolVersion: 4,
      });
    } catch (err) { reject(err); return; }
    let settled = false;
    const finish = (ok, val) => {
      if (settled) return;
      settled = true;
      clearTimeout(timer);
      if (ok) resolve(val); else reject(val);
    };
    const timer = setTimeout(() => {
      try { client.end(true); } catch {}
      finish(false, new Error('timeout'));
    }, 5000);
    client.once('connect', () => finish(true, client));
    client.once('error', err => {
      try { client.end(true); } catch {}
      finish(false, err);
    });
    client.on('error', () => {});
  });
}

async function connectMqttDirect (roomId) {
  const mod = await import(MQTT_ESM_URL);
  const mqtt = mod.default || mod;
  const connect = mqtt.connect || mod.connect;
  if (typeof connect !== 'function') throw new Error('mqtt.js load failed');

  const brokers = getBrokerList();
  const topic = `syncwatch/v1/${roomId}`;

  for (const url of brokers) {
    setConnectionState('connecting', `MQTT · ${new URL(url).hostname}`);
    try {
      const client = await connectOneBroker(connect, url);
      await new Promise((res, rej) => client.subscribe(topic, { qos: 0 }, err => err ? rej(err) : res()));

      const host = new URL(url).hostname;
      const label = `MQTT · ${host}`;
      const transport = {
        kind: 'mqtt-direct',
        label,
        send: msg => { try { client.publish(topic, JSON.stringify(msg), { qos: 0 }); } catch {} },
        disconnect: async () => { try { client.end(true); } catch {} },
      };

      client.on('message', (t, payload) => {
        if (t !== topic) return;
        try { handleMessage(JSON.parse(payload.toString())); } catch (e) { console.warn('[mqtt] bad msg', e); }
      });

      state.transport = transport;
      state.lastConnectedTransport = label;
      localStorage.setItem('sw.mqttBroker', url);

      client.on('connect', () => {
        if (state.transport !== transport) return;
        sendHello();
        if (state.peerCount > 0) { state.stateRequested = true; send({ type: 'request-state' }); }
        setConnectionState(state.peerCount > 0 ? 'connected' : 'waiting', label);
      });
      client.on('offline', () => {
        if (state.transport !== transport) return;
        setConnectionState('reconnecting', label);
      });
      client.on('close', () => {
        if (state.transport !== transport) return;
        setTimeout(() => {
          if (state.transport !== transport) return;
          if (!client.connected) {
            state.peerCount = 0; state.peerId = null;
            setConnectionState('reconnecting', label);
          }
        }, 5000);
      });

      clearInterval(state.helloTimer);
      state.helloTimer = setInterval(sendHello, 3000);
      clearInterval(state.peerTimer);
      state.peerTimer = setInterval(() => {
        if (state.peerCount > 0 && now() - state.lastPeerSeen > 9000) {
          state.peerCount = 0; state.peerId = null;
          state.offsetReady = false; state.stateRequested = false;
          setConnectionState('waiting', label);
        }
      }, 2000);

      sendHello();
      setConnectionState('waiting', label);
      return;
    } catch (err) {
      console.warn(`[mqtt] ${url} failed:`, err?.message || err);
    }
  }
  throw new Error('All MQTT brokers failed');
}

function sendHello () {
  if (!state.transport) return;
  send({
    type: 'hello',
    id: state.myId,
    fileInfo: state.fileLoaded ? { name: state.fileName } : null,
    hasSubtitles: !!state.srtText,
  });
}

function resetPeerState () {
  state.session++;
  clearPendingStart();
  clearTimeout(state.clockRetry); state.clockRetry = null;
  state.peerId = null;
  state.peerCount = 0;
  state.peerHasFile = false;
  state.peerFileName = '';
  state.peerHasSubtitles = false;
  state.offsetReady = false;
  state.peerOffset = 0;
  state.stateRequested = false;
  state.pendingRemote = null;
  state.seen.clear();
  state.drift = 0;
  state.lastPeerSeen = 0;
  state.clockBusy = false;
  setConnectionState('offline');
  updateDebugPanel();
}

async function disconnect () {
  clearPendingStart();
  clearInterval(state.helloTimer); state.helloTimer = null;
  clearInterval(state.peerTimer); state.peerTimer = null;
  clearTimeout(state.clockRetry); state.clockRetry = null;
  if (state.transport) {
    const t = state.transport;
    state.transport = null;
    try { await t.disconnect(); } catch {}
  }
  resetPeerState();
  setConnectionState('offline');
  updatePlayUI();
}

async function connect () {
  if (state.connectInFlight) return;
  state.connectInFlight = true;
  try {
    await disconnect();
    const roomId = ($('roomInput').value || '').trim();
    if (!roomId) { toast('Enter a room code'); return; }
    localStorage.setItem('sw.room', roomId);
    try {
      await connectMqttDirect(roomId);
    } catch (err) {
      console.error(err);
      setConnectionState('error');
      toast('Could not reach any MQTT broker. Try a custom broker URL.');
    }
  } finally {
    state.connectInFlight = false;
  }
}

// ============================================================================
// SUBTITLES — external SRT + embedded tracks (both rendered via overlay)
// ============================================================================

// Cue text may contain HTML-ish tags. Keep i/b/u (safe), strip everything else,
// escape the rest, preserve newlines.
function sanitizeCueHtml (text) {
  // Remove any tag that isn't i, b, or u
  const stripped = text.replace(/<\/?([a-z][a-z0-9]*)\b[^>]*>/gi, (m, tag) => {
    return /^(i|b|u)$/i.test(tag) ? m : '';
  });
  // Escape everything
  const escaped = stripped
    .replace(/&/g, '&amp;')
    .replace(/</g, '&lt;')
    .replace(/>/g, '&gt;')
    .replace(/"/g, '&quot;');
  // Restore i/b/u tags (escaped form)
  return escaped
    .replace(/&lt;(\/?)(i|b|u)([\s\S]*?)&gt;/gi, '<$1$2$3>')
    .replace(/\n/g, '<br>');
}

function parseSrt (raw) {
  if (!raw || typeof raw !== 'string') return [];
  const text = raw.replace(/^\uFEFF/, '').replace(/\r\n?/g, '\n').trim();
  if (!text) return [];
  const blocks = text.split(/\n{2,}/);
  const cues = [];
  for (const block of blocks) {
    const lines = block.split('\n');
    let timingIdx = -1;
    for (let i = 0; i < lines.length; i++) {
      if (lines[i].includes('-->')) { timingIdx = i; break; }
    }
    if (timingIdx < 0) continue;
    const timing = lines[timingIdx];
    const m = timing.match(/(\d{1,2}):(\d{2}):(\d{2})[,.](\d{1,3})\s*-->\s*(\d{1,2}):(\d{2}):(\d{2})[,.](\d{1,3})/);
    if (!m) continue;
    const start = (+m[1]) * 3600 + (+m[2]) * 60 + (+m[3]) + (+m[4].padEnd(3, '0')) / 1000;
    const end   = (+m[5]) * 3600 + (+m[6]) * 60 + (+m[7]) + (+m[8].padEnd(3, '0')) / 1000;
    const cueText = lines.slice(timingIdx + 1).join('\n').trim();
    if (!cueText) continue;
    cues.push({ start, end, text: cueText });
  }
  cues.sort((a, b) => a.start - b.start);
  return cues;
}

const subtitleOverlay = $('subtitleOverlay');

function findActiveCue (cues, time) {
  for (const c of cues) if (time >= c.start && time <= c.end) return c;
  return null;
}

function renderSubtitleAt (currentTime) {
  if (!state.subtitleVisible || state.subtitleSource === 'none' || state.subtitleSource === 'embedded-native') {
    if (subtitleOverlay.innerHTML !== '') subtitleOverlay.innerHTML = '';
    return;
  }
  const t = currentTime + state.subtitleOffset;
  const cue = findActiveCue(state.subtitleCues, t);
  if (!cue) {
    if (subtitleOverlay.innerHTML !== '') subtitleOverlay.innerHTML = '';
    return;
  }
  const html = `<span class="cue">${sanitizeCueHtml(cue.text)}</span>`;
  if (subtitleOverlay.innerHTML !== html) subtitleOverlay.innerHTML = html;
}

function applySubtitleState () {
  const tracks = video.textTracks;
  // Native rendering is only used in the 'embedded-native' fallback.
  if (state.subtitleSource === 'embedded-native' && state.activeEmbeddedTrack >= 0 && state.activeEmbeddedTrack < tracks.length) {
    for (let i = 0; i < tracks.length; i++) {
      tracks[i].mode = (i === state.activeEmbeddedTrack && state.subtitleVisible) ? 'showing' : 'disabled';
    }
  } else {
    // Ensure nothing renders natively — we own the overlay.
    for (let i = 0; i < tracks.length; i++) {
      if (tracks[i].mode === 'showing') tracks[i].mode = 'hidden';
    }
  }
  if (!state.subtitleVisible) subtitleOverlay.innerHTML = '';
}

function updateSubtitleStatus () {
  const el = $('subStatus');
  if (!el) return;
  if (state.subtitleSource === 'none') el.textContent = 'No subtitles loaded.';
  else if (state.subtitleSource === 'srt') el.textContent = `External SRT — ${state.subtitleCues.length} cues${state.subtitleVisible ? '' : ' (hidden)'}`;
  else if (state.subtitleSource === 'embedded' || state.subtitleSource === 'embedded-native') {
    const name = state.embeddedTracks[state.activeEmbeddedTrack]?.label || 'Embedded';
    const count = state.subtitleSource === 'embedded' ? ` — ${state.subtitleCues.length} cues` : '';
    el.textContent = `Embedded: ${name}${count}${state.subtitleVisible ? '' : ' (hidden)'}`;
  }
  $('ccBtn').classList.toggle('active', state.subtitleVisible && state.subtitleSource !== 'none');
}

function waitForCues (track, timeoutMs) {
  return new Promise(resolve => {
    const check = () => (track.cues && track.cues.length) ? track.cues : null;
    let result = check();
    if (result) { resolve(result); return; }

    const timer = setTimeout(() => {
      clearInterval(poll);
      resolve(track.cues || []);
    }, timeoutMs);

    const poll = setInterval(() => {
      result = check();
      if (result) { clearTimeout(timer); clearInterval(poll); resolve(result); }
    }, 100);
  });
}

async function activateEmbeddedTrack (index) {
  const tracks = video.textTracks;
  if (!tracks || index < 0 || index >= tracks.length) return;
  const fs = state.fileSession;

  for (let i = 0; i < tracks.length; i++) {
    tracks[i].mode = (i === index) ? 'hidden' : 'disabled';
  }

  const track = tracks[index];
  const cues = await waitForCues(track, 4000);
  if (fs !== state.fileSession) return; // stale — a new file was loaded

  if (!cues || !cues.length) {
    // Native fallback
    track.mode = 'showing';
    state.subtitleSource = 'embedded-native';
    state.activeEmbeddedTrack = index;
    state.subtitleVisible = true;
    state.subtitleCues = [];
    state.srtText = null;
    updateSubtitleStatus();
    return;
  }

  const parsed = [];
  for (let i = 0; i < cues.length; i++) {
    const c = cues[i];
    parsed.push({ start: c.startTime, end: c.endTime, text: c.text || '' });
  }
  parsed.sort((a, b) => a.start - b.start);

  state.subtitleCues = parsed;
  state.subtitleSource = 'embedded';
  state.activeEmbeddedTrack = index;
  state.subtitleVisible = true;
  state.srtText = null;
  applySubtitleState();
  updateSubtitleStatus();
  renderSubtitleAt(video.currentTime);
}

function extractEmbeddedSubtitles () {
  const tracks = video.textTracks;
  const list = [];
  if (tracks) {
    for (let i = 0; i < tracks.length; i++) {
      const t = tracks[i];
      list.push({
        index: i,
        label: t.label || `Track ${i + 1}`,
        language: t.language || '',
        kind: t.kind || 'subtitles',
      });
    }
  }
  state.embeddedTracks = list;

  // Update the dialog's embedded-track list
  const section = $('embeddedTracksSection');
  const container = $('embeddedTracksList');
  if (list.length) {
    section.hidden = false;
    container.innerHTML = '';
    list.forEach(t => {
      const btn = document.createElement('button');
      btn.textContent = `${t.label}${t.language ? ` (${t.language})` : ''}`;
      btn.addEventListener('click', () => { activateEmbeddedTrack(t.index); });
      container.appendChild(btn);
    });
  } else {
    section.hidden = true;
  }

  // Auto-activate first track unless an external SRT is loaded (external takes precedence)
  if (!list.length) return;
  if (state.subtitleSource === 'srt' && state.srtText) return;

  const first = list.find(t => t.kind === 'subtitles' || t.kind === 'captions') || list[0];
  if (first) activateEmbeddedTrack(first.index);
}

function setSubtitleOffset (val) {
  state.subtitleOffset = Math.round(val * 10) / 10;
  $('offsetValue').textContent = `${state.subtitleOffset >= 0 ? '+' : ''}${state.subtitleOffset.toFixed(1)}s`;
  renderSubtitleAt(video.currentTime);
}

function updateOffsetUI () {
  const el = $('offsetValue');
  if (el) el.textContent = `${state.subtitleOffset >= 0 ? '+' : ''}${state.subtitleOffset.toFixed(1)}s`;
}

// ============================================================================
// REACTIONS (unchanged — recent row removed)
// ============================================================================

function hashToUnit (str) {
  let h = 2166136261;
  for (let i = 0; i < str.length; i++) { h ^= str.charCodeAt(i); h = Math.imul(h, 16777619); }
  return (h >>> 0) / 4294967295;
}

function reactionParams (id) {
  const seed = hashToUnit(id);
  return {
    dur: 2500 + seed * 600,
    rise: -(180 + seed * 80),
    sway: (hashToUnit(id + 's') - 0.5) * 50,
    rot: (hashToUnit(id + 'r') - 0.5) * 24,
    startX: 30 + hashToUnit(id + 'x') * 40,
  };
}

function syncReactionOverlayZ () {
  const overlay = $('reactionOverlay');
  const emptyVisible = !$('emptyState').classList.contains('hidden');
  overlay.classList.toggle('elevated', emptyVisible);
}

function renderReaction ({ emoji, id }) {
  const overlay = $('reactionOverlay');
  syncReactionOverlayZ();
  while (state.reactionNodes.length >= REACTION_MAX_CONCURRENT) {
    const old = state.reactionNodes.shift();
    old.el.remove();
  }
  const el = document.createElement('div');
  el.className = 'reaction';
  el.textContent = emoji;
  el.setAttribute('aria-hidden', 'true');
  const p = reactionParams(id);
  el.style.setProperty('--x', `${p.startX}%`);
  el.style.setProperty('--rise', `${p.rise}px`);
  el.style.setProperty('--sway', `${p.sway}px`);
  el.style.setProperty('--rot', `${p.rot}deg`);
  el.style.setProperty('--dur', `${p.dur}ms`);
  overlay.appendChild(el);
  const entry = { el, id };
  state.reactionNodes.push(entry);
  const cleanup = () => {
    el.remove();
    const idx = state.reactionNodes.indexOf(entry);
    if (idx >= 0) state.reactionNodes.splice(idx, 1);
  };
  el.addEventListener('animationend', cleanup, { once: true });
  setTimeout(cleanup, p.dur + 500);
}

function userReact (emoji) {
  if (!REACTIONS.includes(emoji)) return;
  const t = performance.now();
  if (t - state.lastReactionTime < REACTION_RATE_MS) return;
  state.lastReactionTime = t;
  const id = randomId();
  state.seen.add(id);
  renderReaction({ emoji, id });
  if (state.transport) send({ type: 'reaction', emoji, sentAtUtc: now(), id });
}

function onRemoteReaction (msg) {
  if (!msg || typeof msg.emoji !== 'string' || typeof msg.id !== 'string') return;
  if (!REACTIONS.includes(msg.emoji)) return;
  if (state.seen.has(msg.id)) return;
  state.seen.add(msg.id);
  renderReaction({ emoji: msg.emoji, id: msg.id });
}

function buildReactionGrid () {
  const grid = $('reactionGrid');
  grid.innerHTML = '';
  REACTIONS.forEach((emoji, idx) => {
    const cell = document.createElement('button');
    cell.type = 'button';
    cell.className = 'reaction-cell';
    cell.textContent = emoji;
    cell.dataset.idx = String(idx);
    cell.setAttribute('aria-label', `Send ${emoji}`);
    cell.addEventListener('click', () => { userReact(emoji); closeReactionPanel(); });
    grid.appendChild(cell);
  });
}

function positionReactionPanel () {
  const panel = $('reactionPanel');
  const btn = $('reactionBtn');
  if (!panel || !btn) return;
  const btnRect = btn.getBoundingClientRect();
  const appRect = $('app').getBoundingClientRect();
  const bottom = Math.max(8, appRect.bottom - btnRect.top + 8);
  panel.style.setProperty('--panel-bottom', `${bottom}px`);
  const right = Math.max(8, appRect.right - btnRect.right);
  panel.style.setProperty('--panel-right', `${right}px`);
}

function outsideReactionPanelClick (e) {
  const panel = $('reactionPanel');
  const btn = $('reactionBtn');
  if (panel.contains(e.target) || btn.contains(e.target)) return;
  closeReactionPanel();
}

function openReactionPanel (opts = {}) {
  const panel = $('reactionPanel');
  if (!panel.hidden) return;
  positionReactionPanel();
  panel.hidden = false;
  $('reactionBtn').setAttribute('aria-expanded', 'true');
  document.addEventListener('pointerdown', outsideReactionPanelClick, true);
  if (opts.focusFirst) {
    const first = panel.querySelector('.reaction-cell');
    if (first) first.focus();
  }
}

function closeReactionPanel () {
  const panel = $('reactionPanel');
  if (!panel || panel.hidden) return;
  panel.hidden = true;
  $('reactionBtn').setAttribute('aria-expanded', 'false');
  document.removeEventListener('pointerdown', outsideReactionPanelClick, true);
}

function toggleReactionPanel (opts = {}) {
  if ($('reactionPanel').hidden) openReactionPanel(opts);
  else closeReactionPanel();
}

function setupReactionPanelKeyboard () {
  const panel = $('reactionPanel');
  panel.addEventListener('keydown', e => {
    const grid = $('reactionGrid');
    const cells = [...grid.querySelectorAll('.reaction-cell')];
    if (!cells.length) return;
    const currentIdx = cells.indexOf(document.activeElement);
    if (currentIdx < 0) {
      if (e.key === 'Escape') { e.preventDefault(); e.stopPropagation(); closeReactionPanel(); }
      return;
    }
    const cols = getComputedStyle(grid).gridTemplateColumns.split(' ').filter(Boolean).length || 10;
    let next = currentIdx;
    switch (e.key) {
      case 'ArrowLeft':  next = currentIdx - 1; break;
      case 'ArrowRight': next = currentIdx + 1; break;
      case 'ArrowUp':    next = currentIdx - cols; break;
      case 'ArrowDown':  next = currentIdx + cols; break;
      case 'Home':       next = 0; break;
      case 'End':        next = cells.length - 1; break;
      case ' ':
      case 'Enter':
        e.preventDefault(); e.stopPropagation();
        cells[currentIdx].click();
        return;
      case 'Escape':
        e.preventDefault(); e.stopPropagation();
        closeReactionPanel();
        return;
      default:
        return;
    }
    if (next >= 0 && next < cells.length) {
      e.preventDefault(); e.stopPropagation();
      cells[next].focus();
    }
  });
}

// ---------------------------------------------------------------------------
// Overflow menu (mobile only — skip buttons)
// ---------------------------------------------------------------------------

function positionOverflowMenu () {
  const menu = $('overflowMenu');
  const btn = $('overflowBtn');
  if (!menu || !btn) return;
  const btnRect = btn.getBoundingClientRect();
  const appRect = $('app').getBoundingClientRect();
  const bottom = Math.max(8, appRect.bottom - btnRect.top + 8);
  menu.style.bottom = `${bottom}px`;
  const right = Math.max(8, appRect.right - btnRect.right);
  menu.style.right = `${right}px`;
}

function openOverflowMenu () {
  const menu = $('overflowMenu');
  if (!menu.hidden) return;
  positionOverflowMenu();
  menu.hidden = false;
  state.overflowOpen = true;
  $('overflowBtn').setAttribute('aria-expanded', 'true');
  document.addEventListener('pointerdown', outsideOverflowClick, true);
}

function closeOverflowMenu () {
  const menu = $('overflowMenu');
  if (!menu || menu.hidden) return;
  menu.hidden = true;
  state.overflowOpen = false;
  $('overflowBtn').setAttribute('aria-expanded', 'false');
  document.removeEventListener('pointerdown', outsideOverflowClick, true);
}

function outsideOverflowClick (e) {
  const menu = $('overflowMenu');
  const btn = $('overflowBtn');
  if (menu.contains(e.target) || btn.contains(e.target)) return;
  closeOverflowMenu();
}

// ============================================================================
// UI
// ============================================================================

const video = $('video');

function updatePlayUI () {
  const btn = $('playBtn');
  const center = $('centerPlay');
  const isPaused = video.paused;
  const hasFile = state.fileLoaded;
  btn.querySelector('.icon-play').hidden = !isPaused;
  btn.querySelector('.icon-pause').hidden = isPaused;
  btn.disabled = !hasFile;
  btn.setAttribute('aria-label', isPaused ? 'Play' : 'Pause');
  center.hidden = !(isPaused && hasFile && !state.pendingStart);
  if (state.pendingStart) {
    btn.querySelector('.icon-play').hidden = false;
    btn.querySelector('.icon-pause').hidden = true;
  }
}

function updateTimeUI () {
  const dur = isFinite(video.duration) ? video.duration : 0;
  $('currentTime').textContent = fmt(video.currentTime);
  $('totalTime').textContent = fmt(dur);
  if (!state.seekDrag && dur > 0) {
    $('seekProgress').style.width = `${(video.currentTime / dur) * 100}%`;
    $('seekHandle').style.left = `${(video.currentTime / dur) * 100}%`;
    $('seekBar').setAttribute('aria-valuenow', String(Math.round((video.currentTime / dur) * 1000)));
  }
}

function updateBufferedUI () {
  const dur = isFinite(video.duration) ? video.duration : 0;
  if (!dur || !video.buffered.length) { $('seekBuffered').style.width = '0%'; return; }
  let end = 0;
  for (let i = 0; i < video.buffered.length; i++) {
    if (video.buffered.start(i) <= video.currentTime + 0.5) end = video.buffered.end(i);
  }
  $('seekBuffered').style.width = `${Math.min(100, (end / dur) * 100)}%`;
}

function positionFromPointer (e) {
  const bar = $('seekBar');
  const rect = bar.getBoundingClientRect();
  return Math.max(0, Math.min(1, (e.clientX - rect.left) / rect.width));
}

function updateSeekPreview (ratio, e) {
  const preview = $('seekPreview');
  const dur = isFinite(video.duration) ? video.duration : 0;
  if (!dur) { preview.hidden = true; return; }
  preview.textContent = fmt(ratio * dur);
  preview.hidden = false;
  const bar = $('seekBar');
  const rect = bar.getBoundingClientRect();
  const x = Math.max(40, Math.min(rect.width - 40, e.clientX - rect.left));
  preview.style.left = `${x}px`;
}

function setRateUI (rate) {
  const sel = $('rateSelect');
  if (![...sel.options].some(o => Number(o.value) === rate)) {
    const opt = document.createElement('option');
    opt.value = String(rate);
    opt.textContent = `${rate}×`;
    sel.appendChild(opt);
  }
  sel.value = String(rate);
}

// Volume slider only — mute button was removed, but M key still works via toggleMute.
function updateVolumeUI () {
  const slider = $('volumeSlider');
  if (slider) slider.value = String(state.volume);
}

function toggleFullscreen () {
  if (document.fullscreenElement) { document.exitFullscreen().catch(() => {}); return; }
  const el = $('app');
  if (el.requestFullscreen) {
    el.requestFullscreen().catch(() => {
      if (video.webkitEnterFullscreen) video.webkitEnterFullscreen();
    });
  } else if (video.webkitEnterFullscreen) {
    video.webkitEnterFullscreen();
  }
}

function toggleSubtitles () {
  if (state.subtitleSource === 'none') { openSubtitleDialog(); return; }
  state.subtitleVisible = !state.subtitleVisible;
  applySubtitleState();
  updateSubtitleStatus();
  renderSubtitleAt(video.currentTime);
}

function adjustVolume (delta) {
  state.volume = Math.max(0, Math.min(1, state.volume + delta));
  state.muted = false;
  video.volume = state.volume;
  video.muted = false;
  try { localStorage.setItem('sw.volume', String(state.volume)); } catch {}
  updateVolumeUI();
}

function toggleMute () {
  state.muted = !state.muted;
  video.muted = state.muted;
}

// ---------------------------------------------------------------------------
// Auto-hide chrome
// ---------------------------------------------------------------------------

let chromeTimer = null;
let pointerInside = false;

function showChrome () {
  document.body.classList.remove('chrome-hidden');
  clearTimeout(chromeTimer);
  if (!video.paused && !video.ended) {
    chromeTimer = setTimeout(() => {
      if (video.paused || video.ended) return;
      if (pointerInside) return;
      document.body.classList.add('chrome-hidden');
    }, CHROME_HIDE_MS);
  }
}

function bindAutoHide () {
  const controls = $('controls');
  controls.addEventListener('pointerenter', () => { pointerInside = true; showChrome(); });
  controls.addEventListener('pointerleave', () => { pointerInside = false; showChrome(); });

  // Capture phase flag: run BEFORE showChrome removes chrome-hidden.
  document.addEventListener('pointerdown', (e) => {
    state.lastPointerType = e.pointerType || 'mouse';
    if (e.pointerType === 'touch') {
      state.chromeWasHiddenOnTouchDown = document.body.classList.contains('chrome-hidden');
    }
  }, true);

  document.addEventListener('pointermove', showChrome, { passive: true });
  document.addEventListener('pointerdown', showChrome, { passive: true });
  document.addEventListener('keydown', showChrome);

  video.addEventListener('play', showChrome);
  video.addEventListener('pause', () => {
    clearTimeout(chromeTimer);
    document.body.classList.remove('chrome-hidden');
  });
}

// ---------------------------------------------------------------------------
// Dialogs
// ---------------------------------------------------------------------------

function openDialog (id) {
  const d = $(id);
  if (!d) return;
  if (typeof d.showModal === 'function') d.showModal();
  else d.setAttribute('open', '');
}

function bindDialogs () {
  document.querySelectorAll('.modal').forEach(dialog => {
    dialog.addEventListener('click', e => { if (e.target === dialog) dialog.close(); });
    dialog.querySelectorAll('[data-close]').forEach(btn => btn.addEventListener('click', () => dialog.close()));
  });
}

function openSubtitleDialog () { updateSubtitleStatus(); updateOffsetUI(); openDialog('subtitleDialog'); }

// ---------------------------------------------------------------------------
// Keyboard shortcuts
// ---------------------------------------------------------------------------

function isTypingTarget (el) {
  return el && (el.tagName === 'INPUT' || el.tagName === 'TEXTAREA' || el.tagName === 'SELECT' || el.isContentEditable);
}

function bindKeyboard () {
  document.addEventListener('keydown', e => {
    if (isTypingTarget(e.target)) return;
    if (e.ctrlKey || e.metaKey || e.altKey) return;
    const anyDialogOpen = document.querySelector('dialog[open]');
    if (anyDialogOpen) {
      if (e.key === 'Escape') anyDialogOpen.close();
      return;
    }
    if (!$('reactionPanel').hidden && $('reactionPanel').contains(e.target)) return;

    switch (e.key) {
      case ' ': e.preventDefault(); togglePlay(); break;
      case 'ArrowLeft': e.preventDefault(); skipRelative(e.shiftKey ? -10 : -5); break;
      case 'ArrowRight': e.preventDefault(); skipRelative(e.shiftKey ? 10 : 5); break;
      case 'ArrowUp': e.preventDefault(); adjustVolume(0.1); break;
      case 'ArrowDown': e.preventDefault(); adjustVolume(-0.1); break;
      case 'm': case 'M': e.preventDefault(); toggleMute(); break;
      case 'f': case 'F': e.preventDefault(); toggleFullscreen(); break;
      case 'c': case 'C': e.preventDefault(); toggleSubtitles(); break;
      case 'r': case 'R': e.preventDefault(); toggleReactionPanel({ focusFirst: true }); break;
      case 's': case 'S': e.preventDefault(); resyncToPeer(); break;
      case '?': e.preventDefault(); openDialog('shortcutsDialog'); break;
      case 'Escape':
        if (!$('reactionPanel').hidden) { e.preventDefault(); closeReactionPanel(); }
        else if (!$('overflowMenu').hidden) { e.preventDefault(); closeOverflowMenu(); }
        break;
    }
  });
}

// ---------------------------------------------------------------------------
// Debug
// ---------------------------------------------------------------------------

function updateDebugPanel () {
  if (!DEBUG) return;
  $('dbgOffset').textContent = state.offsetReady
    ? `${state.peerOffset >= 0 ? '+' : ''}${Math.round(state.peerOffset)} ms` : '—';
  $('dbgDrift').textContent = state.fileLoaded
    ? `${state.drift >= 0 ? '+' : ''}${state.drift.toFixed(2)} s` : '—';
  $('dbgPeer').textContent = state.peerCount
    ? `1 (${state.peerHasFile ? 'has file' : 'no file'})` : 'none';
  $('dbgTransport').textContent = state.transport?.label || '—';
  $('dbgState').textContent = state.connectionState;
}

// ---------------------------------------------------------------------------
// Video events
// ---------------------------------------------------------------------------

function bindVideoEvents () {
  video.addEventListener('loadedmetadata', onLoadedMetadata);
  video.addEventListener('durationchange', () => {
    if (state.fileLoaded) setFileInfo(state.fileName, video.duration);
  });
  video.addEventListener('timeupdate', () => { updateTimeUI(); renderSubtitleAt(video.currentTime); });
  video.addEventListener('progress', updateBufferedUI);
  video.addEventListener('play', updatePlayUI);
  video.addEventListener('pause', updatePlayUI);
  video.addEventListener('ended', () => {
    updatePlayUI();
    if (state.peerCount > 0 && state.fileLoaded) {
      broadcast({ type: 'pause', positionSeconds: video.duration, atPeerMs: now() });
    }
  });
  video.addEventListener('error', () => { toast('Video error — this MP4 may use an unsupported codec'); });

  // Tap-to-reveal on touch: first tap when chrome is hidden just reveals; second tap toggles.
  // On desktop (mouse), togglePlay always runs — unchanged.
  video.addEventListener('click', () => {
    if (state.lastPointerType === 'touch' && state.chromeWasHiddenOnTouchDown) {
      state.chromeWasHiddenOnTouchDown = false;
      showChrome(); // restart auto-hide timer
      return;
    }
    togglePlay();
  });
}

function onLoadedMetadata () {
  state.fileLoaded = true;
  setFileInfo(state.fileName, video.duration);
  updatePlayUI();
  applyPendingRemote();
  updateSubtitleStatus();

  // Extract and auto-activate embedded subtitles.
  extractEmbeddedSubtitles();

  if (state.transport) {
    sendHello();
    if (state.peerCount > 0 && state.offsetReady) {
      state.stateRequested = true;
      send({ type: 'request-state' });
    }
  }
}

function showGesturePrompt () {
  $('emptyState').classList.remove('hidden');
  $('emptyState').querySelector('.empty-content').innerHTML = `
    <svg class="empty-icon" viewBox="0 0 64 64" fill="none" stroke="currentColor" stroke-width="2">
      <circle cx="32" cy="32" r="20"/>
      <path d="M27 24l14 8-14 8z" fill="currentColor" stroke="none"/>
    </svg>
    <h1>Click to resume</h1>
    <p class="empty-sub">Your browser blocked autoplay.</p>
    <button id="resumeBtn" class="btn-primary">Resume</button>
  `;
  const btn = $('resumeBtn');
  if (btn) btn.onclick = () => { $('emptyState').classList.add('hidden'); video.play().catch(() => {}); };
}

// ---------------------------------------------------------------------------
// File loading
// ---------------------------------------------------------------------------

function loadVideoFile (file) {
  if (state.videoUrl) URL.revokeObjectURL(state.videoUrl);
  state.videoUrl = URL.createObjectURL(file);
  state.fileSession++;
  state.fileLoaded = false;
  state.fileName = file.name;
  state.pendingRemote = null;
  state.srtText = null;
  state.subtitleCues = [];
  state.subtitleSource = 'none';
  state.subtitleVisible = true;
  state.subtitleOffset = 0;
  state.activeEmbeddedTrack = -1;
  state.embeddedTracks = [];
  state.seen.clear();
  video.src = state.videoUrl;
  video.load();
  setFileInfo(file.name, null);
  $('emptyState').classList.add('hidden');
  updateSubtitleStatus();
  updateOffsetUI();
  syncReactionOverlayZ();
}

// ---------------------------------------------------------------------------
// Bind controls
// ---------------------------------------------------------------------------

function bindControls () {
  $('pickVideoBtn').addEventListener('click', () => $('fileInput').click());
  $('fileInput').addEventListener('change', e => {
    const f = e.target.files?.[0];
    if (f) loadVideoFile(f);
  });

  $('playBtn').addEventListener('click', togglePlay);
  $('centerPlay').addEventListener('click', togglePlay);
  $('skipBackBtn').addEventListener('click', () => skipRelative(-10));
  $('skipForwardBtn').addEventListener('click', () => skipRelative(10));

  $('volumeSlider').addEventListener('input', e => {
    state.volume = Number(e.target.value);
    state.muted = false;
    video.volume = state.volume;
    video.muted = false;
    try { localStorage.setItem('sw.volume', String(state.volume)); } catch {}
    updateVolumeUI();
  });

  $('rateSelect').addEventListener('change', e => userRate(Number(e.target.value)));
  $('ccBtn').addEventListener('click', openSubtitleDialog);
  $('fsBtn').addEventListener('click', toggleFullscreen);
  $('reactionBtn').addEventListener('click', () => toggleReactionPanel());
  $('overflowBtn').addEventListener('click', () => {
    if ($('overflowMenu').hidden) openOverflowMenu();
    else closeOverflowMenu();
  });
  $('overflowMenu').addEventListener('click', e => {
    const btn = e.target.closest('button[data-action]');
    if (!btn) return;
    const action = btn.dataset.action;
    closeOverflowMenu();
    if (action === 'skipBack') skipRelative(-10);
    else if (action === 'skipForward') skipRelative(10);
  });

  document.addEventListener('fullscreenchange', () => {
    const isFs = !!document.fullscreenElement;
    $('fsBtn').querySelector('.icon-fs').hidden = isFs;
    $('fsBtn').querySelector('.icon-fs-exit').hidden = !isFs;
    if (!$('reactionPanel').hidden) positionReactionPanel();
    if (!$('overflowMenu').hidden) positionOverflowMenu();
  });

  $('loadSrtBtn').addEventListener('click', () => $('srtInput').click());
  $('srtInput').addEventListener('change', e => {
    const file = e.target.files?.[0];
    if (!file) return;
    const reader = new FileReader();
    reader.onload = () => {
      const text = String(reader.result || '');
      state.srtText = text;
      state.subtitleCues = parseSrt(text);
      state.subtitleSource = 'srt';
      state.subtitleVisible = true;
      state.subtitleOffset = 0;
      state.activeEmbeddedTrack = -1;
      applySubtitleState();
      updateSubtitleStatus();
      renderSubtitleAt(video.currentTime);
      if (state.peerCount > 0) send({ type: 'subtitle', text });
      toast(`SRT loaded (${state.subtitleCues.length} cues)`);
    };
    reader.onerror = () => toast('Could not read SRT');
    reader.readAsText(file);
  });

  $('offsetMinus').addEventListener('click', () => setSubtitleOffset(state.subtitleOffset - 0.5));
  $('offsetPlus').addEventListener('click', () => setSubtitleOffset(state.subtitleOffset + 0.5));

  document.querySelectorAll('[data-size]').forEach(btn => {
    btn.addEventListener('click', () => {
      document.querySelectorAll('[data-size]').forEach(b => b.classList.remove('active'));
      btn.classList.add('active');
      document.body.dataset.subSize = btn.dataset.size;
      try { localStorage.setItem('sw.subSize', btn.dataset.size); } catch {}
    });
  });
  document.querySelectorAll('[data-pos]').forEach(btn => {
    btn.addEventListener('click', () => {
      document.querySelectorAll('[data-pos]').forEach(b => b.classList.remove('active'));
      btn.classList.add('active');
      subtitleOverlay.classList.toggle('top', btn.dataset.pos === 'top');
      try { localStorage.setItem('sw.subPos', btn.dataset.pos); } catch {}
    });
  });

  // Connection dialog
  $('connectionPill').addEventListener('click', () => openDialog('connectionDialog'));
  $('connectBtn').addEventListener('click', connect);
  $('disconnectBtn').addEventListener('click', disconnect);
  $('genRoomBtn').addEventListener('click', genRoom);

  // Seek bar
  const bar = $('seekBar');
  let dragging = false;
  bar.addEventListener('pointerdown', e => {
    if (!state.fileLoaded) return;
    dragging = true;
    state.seekDrag = true;
    bar.classList.add('seeking');
    try { bar.setPointerCapture(e.pointerId); } catch {}
    updateSeekPreview(positionFromPointer(e), e);
  });
  bar.addEventListener('pointermove', e => {
    if (!state.fileLoaded) return;
    const ratio = positionFromPointer(e);
    updateSeekPreview(ratio, e);
    if (dragging) {
      $('seekProgress').style.width = `${ratio * 100}%`;
      $('seekHandle').style.left = `${ratio * 100}%`;
      const dur = isFinite(video.duration) ? video.duration : 0;
      $('currentTime').textContent = fmt(ratio * dur);
    }
  });
  const onUp = e => {
    if (!dragging) { $('seekPreview').hidden = true; return; }
    dragging = false;
    state.seekDrag = false;
    bar.classList.remove('seeking');
    $('seekPreview').hidden = true;
    const dur = isFinite(video.duration) ? video.duration : 0;
    if (dur > 0) userSeek(positionFromPointer(e) * dur);
  };
  bar.addEventListener('pointerup', onUp);
  bar.addEventListener('pointercancel', onUp);
  bar.addEventListener('pointerleave', () => { if (!dragging) $('seekPreview').hidden = true; });
  bar.addEventListener('keydown', e => {
    if (!state.fileLoaded) return;
    const dur = isFinite(video.duration) ? video.duration : 0;
    if (e.key === 'ArrowLeft') { skipRelative(e.shiftKey ? -10 : -5); e.preventDefault(); }
    else if (e.key === 'ArrowRight') { skipRelative(e.shiftKey ? 10 : 5); e.preventDefault(); }
    else if (e.key === 'Home') { userSeek(0); e.preventDefault(); }
    else if (e.key === 'End') { userSeek(dur); e.preventDefault(); }
  });
}

// ---------------------------------------------------------------------------
// Room, drag/drop
// ---------------------------------------------------------------------------

function genRoom () {
  const chars = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789';
  let room = '';
  const vals = new Uint32Array(8);
  if (globalThis.crypto?.getRandomValues) {
    crypto.getRandomValues(vals);
    for (let i = 0; i < 8; i++) room += chars[vals[i] % chars.length];
  } else {
    for (let i = 0; i < 8; i++) room += chars[Math.floor(Math.random() * chars.length)];
  }
  $('roomInput').value = room;
}

function bindDragAndDrop () {
  const overlay = $('dragOverlay');
  let dragDepth = 0;
  window.addEventListener('dragenter', e => {
    if (!e.dataTransfer?.types?.includes('Files')) return;
    e.preventDefault();
    dragDepth++;
    overlay.hidden = false;
  });
  window.addEventListener('dragover', e => {
    if (!e.dataTransfer?.types?.includes('Files')) return;
    e.preventDefault();
  });
  window.addEventListener('dragleave', () => {
    if (dragDepth <= 0) return;
    dragDepth--;
    if (dragDepth === 0) overlay.hidden = true;
  });
  window.addEventListener('drop', e => {
    e.preventDefault();
    dragDepth = 0;
    overlay.hidden = true;
    const files = [...(e.dataTransfer?.files || [])];
    if (!files.length) return;
    const videoFile = files.find(f => f.type.startsWith('video/') || /\.(mp4|m4v|webm|mov)$/i.test(f.name));
    if (videoFile) { loadVideoFile(videoFile); return; }
    const srtFile = files.find(f => /\.srt$/i.test(f.name) || f.type === 'text/plain');
    if (srtFile) {
      const reader = new FileReader();
      reader.onload = () => {
        const text = String(reader.result || '');
        state.srtText = text;
        state.subtitleCues = parseSrt(text);
        state.subtitleSource = 'srt';
        state.subtitleVisible = true;
        state.subtitleOffset = 0;
        state.activeEmbeddedTrack = -1;
        applySubtitleState();
        updateSubtitleStatus();
        renderSubtitleAt(video.currentTime);
        if (state.peerCount > 0) send({ type: 'subtitle', text });
        toast('SRT loaded');
      };
      reader.readAsText(srtFile);
      return;
    }
    toast('Unsupported file — drop an MP4 or SRT');
  });
}

// ---------------------------------------------------------------------------
// Init
// ---------------------------------------------------------------------------

function init () {
  const savedVolume = localStorage.getItem('sw.volume');
  if (savedVolume !== null) {
    state.volume = Math.max(0, Math.min(1, Number(savedVolume)));
    video.volume = state.volume;
  }
  const savedRoom = localStorage.getItem('sw.room');
  if (savedRoom) $('roomInput').value = savedRoom;

  const savedSubSize = localStorage.getItem('sw.subSize');
  if (savedSubSize) {
    document.body.dataset.subSize = savedSubSize;
    document.querySelectorAll('[data-size]').forEach(b => b.classList.toggle('active', b.dataset.size === savedSubSize));
  } else {
    document.body.dataset.subSize = 'medium';
  }
  const savedSubPos = localStorage.getItem('sw.subPos');
  if (savedSubPos === 'top') {
    subtitleOverlay.classList.add('top');
    document.querySelectorAll('[data-pos]').forEach(b => b.classList.toggle('active', b.dataset.pos === 'top'));
  }

  if (!savedRoom) genRoom();

  bindVideoEvents();
  bindControls();
  bindDialogs();
  bindKeyboard();
  bindAutoHide();
  bindDragAndDrop();
  buildReactionGrid();
  setupReactionPanelKeyboard();

  updatePlayUI();
  updateTimeUI();
  updateBufferedUI();
  updateVolumeUI();
  updateSubtitleStatus();
  updateOffsetUI();
  setConnectionState('offline');
  syncReactionOverlayZ();

  if (DEBUG) { $('debugPanel').hidden = false; updateDebugPanel(); }

  setInterval(sendHeartbeat, HEARTBEAT_MS);

  window.addEventListener('beforeunload', () => {
    if (state.videoUrl) URL.revokeObjectURL(state.videoUrl);
    disconnect();
  });

  window.addEventListener('resize', () => {
    if (!$('reactionPanel').hidden) positionReactionPanel();
    if (!$('overflowMenu').hidden) positionOverflowMenu();
  });
}

init();
window.SW = state;

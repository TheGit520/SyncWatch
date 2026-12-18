// ============================================================================
// SyncWatch — synchronized local MP4 playback
// ============================================================================
//
// SYNC MODEL (preserved exactly from the original):
//   1. NTP-style clock offset estimation via ping/pong.
//   2. PLAY is scheduled: sender broadcasts a future timestamp; both sides
//      wait, seek, then play at that instant.
//   3. PAUSE carries the exact position; both sides pause and seek there.
//   4. SEEK is a scheduled seek (+play if playing).
//   5. No continuous correction. Heartbeats only measure drift for the UI.
//   6. request-state / state recovery for missed events.
// ============================================================================

const APP_ID = 'syncwatch-v1-9f3c2a7e';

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

const DEFAULT_ICE = [
  { urls: 'stun:stun.cloudflare.com:3478' },
  { urls: 'stun:stun.l.google.com:19302' },
];

// Sync constants — DO NOT CHANGE these without updating both sides.
const LEAD_PLAY_MS = 3000;
const LEAD_SEEK_PLAYING_MS = 1500;
const LEAD_SEEK_PAUSED_MS = 300;
const HEARTBEAT_MS = 2000;
const CLOCK_PINGS = 5;
const CLOCK_PING_TIMEOUT_MS = 2000;

// UI constants
const CHROME_HIDE_MS = 2500;
const TOAST_MS = 2400;
const PEER_TOAST_THROTTLE_MS = 1500;
const BROADCAST_DEDUPE_MS = 150;

const DEBUG = new URLSearchParams(location.search).has('debug');

// Reactions — exact 3×10 grid, do not reorder.
const REACTIONS = [
  '😀', '😁', '😊', '😍', '😘', '🤭', '🤣', '🥹', '🥲', '🥺',
  '😈', '🤤', '🫣', '😑', '😵‍💫', '😱', '🤯', '😫', '😭', '😡',
  '❤️‍🔥', '💖', '🫀', '🦋', '💋', '🫦', '💤', '🍽', '👍', '❓',
];

const REACTION_RATE_MS = 250;
const REACTION_MAX_CONCURRENT = 15;

// ---------------------------------------------------------------------------
// State
// ---------------------------------------------------------------------------

const state = {
  myId: randomId(),
  session: 0,

  transport: null,
  transportKind: null,
  peerId: null,
  peerCount: 0,
  peerHasFile: false,
  peerHasSubtitles: false,
  peerFileName: '',
  lastPeerSeen: 0,
  connectionState: 'offline', // 'offline' | 'connecting' | 'waiting' | 'connected' | 'reconnecting' | 'error'
  lastReactionTime: 0,
  reactionPanelOpen: false,
  reactionNodes: [],   // { el, id } — active reactions on screen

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
  subtitleSource: 'none', // 'none' | 'srt' | 'embedded'
  embeddedTracks: [],
  activeEmbeddedTrack: -1,
  audioBuffer: null,

  rate: 1,
  volume: 1,
  muted: false,

  lastBroadcast: {},

  helloTimer: null,
  peerTimer: null,
  manual: { pc: null, dc: null, closing: false },
};

// ---------------------------------------------------------------------------
// Small utilities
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

function setConnectionState (s) {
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
  if (s === 'connected') {
    const kind = state.transportKind === 'mqtt-direct' ? 'MQTT'
              : state.transportKind?.startsWith('trystero') ? 'WebRTC'
              : state.transportKind === 'manual' ? 'Manual'
              : '';
    if (kind) label += ` · ${kind}`;
    if (state.peerHasFile && state.fileLoaded) label += ' · Ready';
    else if (state.peerCount > 0 && !state.peerHasFile) label += ' · Waiting for file';
  }
  $('connectionLabel').textContent = label;
  $('connectionPill').dataset.state = s;
  const connStatus = $('connectionStatus');
  if (connStatus) {
    connStatus.textContent = label;
    connStatus.dataset.kind = s;
  }
  if (DEBUG) $('dbgState').textContent = s;
}

function setFileInfo (name, duration) {
  $('fileName').textContent = name || 'No file';
  $('fileDuration').textContent = duration && isFinite(duration) ? fmt(duration) : '';
}

// ---------------------------------------------------------------------------
// Clock sync (preserved exactly)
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
// Message send / receive
// ---------------------------------------------------------------------------

function send (msg) {
  if (!state.transport) return;
  const envelope = { ...msg, senderId: state.myId, msgId: randomId() };
  try { state.transport.send(envelope); }
  catch (err) { console.warn('[send] failed', err); }
}

/**
 * Deduped broadcast — skip if the same message type was sent <150ms ago.
 * Prevents double-fires from rapid clicks.
 */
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
    case 'hello':           handleHello(msg); break;
    case 'hello-ack':       break;
    case 'ping':            send({ type: 'pong', id: msg.id, t0: msg.t0, t1: now() }); break;
    case 'pong':            resolvePong(msg); break;
    case 'play':            onRemotePlay(msg); break;
    case 'pause':           onRemotePause(msg); break;
    case 'seek':            onRemoteSeek(msg); break;
    case 'rate':            onRemoteRate(msg); break;
    case 'heartbeat':       onHeartbeat(msg); break;
    case 'request-state':   sendState(); break;
    case 'state':           onRemoteState(msg); break;
    case 'file-info':       onPeerFileInfo(msg); break;
    case 'subtitle':        onRemoteSubtitle(msg); break;
    case 'reaction':        onRemoteReaction(msg); break;
    case 'subtitle-request': sendLocalSubtitle(); break;
    default:                console.debug('[msg] unknown', msg.type);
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
    if (msg.hasSubtitles && !state.srtText && state.subtitleSource !== 'embedded') {
      send({ type: 'subtitle-request' });
    }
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
  if (state.fileLoaded && state.peerHasFile && state.offsetReady) {
    // Both have files — sync up so we're aligned.
    state.stateRequested = true;
    send({ type: 'request-state' });
  }
}

function onRemoteSubtitle (msg) {
  if (typeof msg.text !== 'string' || !msg.text.length) return;
  state.srtText = msg.text;
  state.subtitleCues = parseSrt(msg.text);
  state.subtitleSource = 'srt';
  state.subtitleVisible = true;
  applySubtitleState();
  updateSubtitleStatus();
  toast('Subtitles synced from peer');
}

// ---------------------------------------------------------------------------
// Video event handlers (preserved from original)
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

// ---------------------------------------------------------------------------
// Suppression (unchanged)
// ---------------------------------------------------------------------------

function suppressFor (ms, fn) {
  state.suppress = true;
  try { fn(); }
  finally {
    clearTimeout(state.suppressTimer);
    state.suppressTimer = setTimeout(() => { state.suppress = false; }, ms);
  }
}

// ---------------------------------------------------------------------------
// Local user actions
// ---------------------------------------------------------------------------

function userPlay () {
  if (!state.fileLoaded) { toast('Load an MP4 first'); return; }
  if (state.peerCount > 0 && !state.offsetReady) { toast('Syncing clocks — try again'); return; }
  if (!video.paused) return; // guard against double-fire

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

function userSeek (seconds, opts = {}) {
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

// ---------------------------------------------------------------------------
// Heartbeat / peer liveness
// ---------------------------------------------------------------------------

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

// ---------------------------------------------------------------------------
// SRT parser (robust)
// ---------------------------------------------------------------------------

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
    const m = timing.match(
      /(\d{1,2}):(\d{2}):(\d{2})[,.](\d{1,3})\s*-->\s*(\d{1,2}):(\d{2}):(\d{2})[,.](\d{1,3})/
    );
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

function sanitizeCueHtml (text) {
  const escaped = text
    .replace(/&/g, '&amp;').replace(/</g, '&lt;')
    .replace(/>/g, '&gt;').replace(/"/g, '&quot;');
  return escaped
    .replace(/&lt;(\/?)(i|b|u)&gt;/gi, '<$1$2>')
    .replace(/\n/g, '<br>');
}

// ---------------------------------------------------------------------------
// Subtitle rendering (custom overlay)
// ---------------------------------------------------------------------------

const subtitleOverlay = $('subtitleOverlay');

function findActiveCue (cues, time) {
  for (const c of cues) {
    if (time >= c.start && time <= c.end) return c;
  }
  return null;
}

function renderSubtitleAt (currentTime) {
  if (!state.subtitleVisible || state.subtitleSource === 'none') {
    subtitleOverlay.innerHTML = '';
    return;
  }
  if (state.subtitleSource === 'embedded') {
    // Embedded tracks are rendered by the browser's text track system.
    subtitleOverlay.innerHTML = '';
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
  // Applied to overlay and to embedded tracks.
  if (state.subtitleSource === 'embedded' && state.activeEmbeddedTrack >= 0) {
    const tracks = video.textTracks;
    for (let i = 0; i < tracks.length; i++) {
      tracks[i].mode = (i === state.activeEmbeddedTrack && state.subtitleVisible) ? 'showing' : 'disabled';
    }
  } else {
    for (let i = 0; i < video.textTracks.length; i++) {
      video.textTracks[i].mode = 'disabled';
    }
  }
  if (!state.subtitleVisible) subtitleOverlay.innerHTML = '';
}

function updateSubtitleStatus () {
  const el = $('subStatus');
  if (!el) return;
  if (state.subtitleSource === 'none') {
    el.textContent = 'No subtitles loaded.';
  } else if (state.subtitleSource === 'srt') {
    el.textContent = `SRT loaded — ${state.subtitleCues.length} cues${state.subtitleVisible ? '' : ' (hidden)'}`;
  } else if (state.subtitleSource === 'embedded') {
    const name = state.embeddedTracks[state.activeEmbeddedTrack]?.label || 'Embedded';
    el.textContent = `Embedded: ${name}${state.subtitleVisible ? '' : ' (hidden)'}`;
  }
  const ccBtn = $('ccBtn');
  ccBtn.classList.toggle('active', state.subtitleVisible && state.subtitleSource !== 'none');
}

function scanEmbeddedTracks () {
  const tracks = video.textTracks;
  const list = [];
  for (let i = 0; i < tracks.length; i++) {
    const t = tracks[i];
    list.push({ index: i, label: t.label || `Track ${i + 1}`, language: t.language || '' });
  }
  state.embeddedTracks = list;
  const section = $('embeddedTracksSection');
  const container = $('embeddedTracksList');
  if (!list.length) { section.hidden = true; return; }
  section.hidden = false;
  container.innerHTML = '';
  list.forEach(t => {
    const btn = document.createElement('button');
    btn.textContent = `${t.label}${t.language ? ` (${t.language})` : ''}`;
    btn.addEventListener('click', () => {
      state.subtitleSource = 'embedded';
      state.activeEmbeddedTrack = t.index;
      state.subtitleVisible = true;
      state.srtText = null;
      state.subtitleCues = [];
      applySubtitleState();
      updateSubtitleStatus();
      toast(`Using embedded track: ${t.label}`);
    });
    container.appendChild(btn);
  });
}

// ---------------------------------------------------------------------------
// Subtitle offset (local)
// ---------------------------------------------------------------------------

function setSubtitleOffset (val) {
  state.subtitleOffset = Math.round(val * 10) / 10;
  $('offsetValue').textContent = `${state.subtitleOffset >= 0 ? '+' : ''}${state.subtitleOffset.toFixed(1)}s`;
  renderSubtitleAt(video.currentTime);
}

// ---------------------------------------------------------------------------
// File loading
// ---------------------------------------------------------------------------

function loadVideoFile (file) {
  if (state.videoUrl) URL.revokeObjectURL(state.videoUrl);
  state.videoUrl = URL.createObjectURL(file);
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
}

function onLoadedMetadata () {
  state.fileLoaded = true;
  setFileInfo(state.fileName, video.duration);
  updatePlayUI();
  applyPendingRemote();
  scanEmbeddedTracks();
  updateSubtitleStatus();
  // If connected, announce and sync up.
  if (state.transport) {
    send({
      type: 'hello',
      id: state.myId,
      fileInfo: { name: state.fileName },
      hasSubtitles: !!state.srtText,
    });
    if (state.peerCount > 0 && state.offsetReady) {
      state.stateRequested = true;
      send({ type: 'request-state' });
    }
  }
}

function showGesturePrompt () {
  // Autoplay blocked — show the empty-style overlay with a click prompt.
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
  if (btn) {
    btn.onclick = () => {
      $('emptyState').classList.add('hidden');
      video.play().catch(() => {});
    };
  }
}

// ---------------------------------------------------------------------------
// Transport: MQTT direct (unchanged behaviour, added reconnect handling)
// ---------------------------------------------------------------------------

function getCustomRelays () {
  return ($('customRelays').value || '').split('\n').map(s => s.trim())
    .filter(s => /^wss:\/\//i.test(s));
}

function getIceServers () {
  const raw = ($('iceServers').value || '').trim();
  if (!raw) return null;
  try {
    const parsed = JSON.parse(raw);
    if (!Array.isArray(parsed) || !parsed.length) return null;
    return parsed;
  } catch { toast('ICE server JSON is invalid'); return null; }
}

function connectMqttClient (connect, url) {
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
    } catch (err) { reject(err); return; }
    let settled = false;
    const finish = (ok, value) => {
      if (settled) return;
      settled = true;
      clearTimeout(timer);
      if (ok) resolve(value); else reject(value);
    };
    const timer = setTimeout(() => {
      try { client.end(true); } catch {}
      finish(false, new Error(`MQTT timeout: ${url}`));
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
  if (typeof connect !== 'function') throw new Error('mqtt.js did not export connect()');

  const custom = getCustomRelays();
  const urls = custom.length ? custom : MQTT_BROKERS;

  setConnectionState('connecting');

  const results = await Promise.allSettled(urls.map(url => connectMqttClient(connect, url)));
  const clients = results.filter(r => r.status === 'fulfilled').map(r => r.value);
  if (!clients.length) throw new Error('No MQTT broker reachable');

  const topic = `syncwatch/v1/${roomId}`;
  const publishAll = msg => {
    const payload = JSON.stringify(msg);
    for (const client of clients) {
      try { client.publish(topic, payload, { qos: 0 }); } catch {}
    }
  };

  state.transport = {
    kind: 'mqtt-direct',
    send: publishAll,
    disconnect: () => { for (const c of clients) { try { c.end(true); } catch {} } },
  };
  state.transportKind = 'mqtt-direct';

  const onMessage = (receivedTopic, payload) => {
    if (receivedTopic !== topic) return;
    try { handleMessage(JSON.parse(payload.toString())); }
    catch (err) { console.warn('[mqtt] bad msg', err); }
  };
  clients.forEach(c => c.on('message', onMessage));

  await Promise.all(clients.map(c => new Promise((res, rej) => {
    c.subscribe(topic, { qos: 0 }, err => err ? rej(err) : res());
  })));

  // Reconnect handling — re-announce and request state on connect.
  clients.forEach(c => {
    c.on('connect', () => {
      if (state.transportKind !== 'mqtt-direct') return;
      send({ type: 'hello', id: state.myId, fileInfo: state.fileLoaded ? { name: state.fileName } : null, hasSubtitles: !!state.srtText });
      if (state.peerCount > 0) { state.stateRequested = true; send({ type: 'request-state' }); }
      setConnectionState(state.peerCount > 0 ? 'connected' : 'waiting');
    });
    c.on('offline', () => {
      if (state.transportKind === 'mqtt-direct') {
        setConnectionState(state.peerCount > 0 ? 'reconnecting' : 'connecting');
      }
    });
    c.on('reconnect', () => {
      if (state.transportKind === 'mqtt-direct') setConnectionState('reconnecting');
    });
    c.on('close', () => {
      if (state.transportKind !== 'mqtt-direct') return;
      const anyConnected = clients.some(cc => cc.connected);
      if (!anyConnected) {
        state.peerCount = 0; state.peerId = null;
        setConnectionState('reconnecting');
      }
    });
  });

  const sendHello = () => {
    if (state.transportKind !== 'mqtt-direct') return;
    send({ type: 'hello', id: state.myId, fileInfo: state.fileLoaded ? { name: state.fileName } : null, hasSubtitles: !!state.srtText });
  };
  clearInterval(state.helloTimer);
  state.helloTimer = setInterval(sendHello, 3000);
  sendHello();

  clearInterval(state.peerTimer);
  state.peerTimer = setInterval(() => {
    if (state.peerCount > 0 && now() - state.lastPeerSeen > 9000) {
      state.peerCount = 0; state.peerId = null;
      state.offsetReady = false; state.stateRequested = false;
      setConnectionState('waiting');
    }
  }, 2000);

  setConnectionState('waiting');
}

// ---------------------------------------------------------------------------
// Transport: Trystero (unchanged behaviour, preserves reconnect semantics)
// ---------------------------------------------------------------------------

function buildTrysteroConfig (choice) {
  const config = { appId: APP_ID };
  const custom = getCustomRelays();
  let relayUrls = null;
  if (custom.length) relayUrls = custom;
  else if (choice === 'trystero-mqtt') relayUrls = MQTT_BROKERS;
  if (relayUrls?.length) {
    config.relayConfig = { urls: relayUrls };
    config.relayUrls = relayUrls;
  }
  const ice = getIceServers();
  if (ice) config.rtcConfig = { iceServers: ice };
  return config;
}

async function connectTrystero (choice, roomId) {
  const mod = await import(TRYSTERO_URLS[choice]);
  const joinRoom = mod.joinRoom || mod.default?.joinRoom;
  if (typeof joinRoom !== 'function') throw new Error('Trystero joinRoom() not found');

  const room = joinRoom(buildTrysteroConfig(choice), roomId);
  const action = room.makeAction('sync');

  action.onMessage = data => {
    if (typeof data === 'string') { try { data = JSON.parse(data); } catch { return; } }
    handleMessage(data);
  };

  state.transport = { kind: choice, send: msg => action.send(msg), disconnect: () => room.leave() };
  state.transportKind = choice;

  room.onPeerJoin = () => {
    markConnected();
    setConnectionState('connected');
    send({
      type: 'hello', id: state.myId,
      fileInfo: state.fileLoaded ? { name: state.fileName } : null,
      hasSubtitles: !!state.srtText,
    });
  };
  room.onPeerLeave = () => {
    resetPeerState();
    setConnectionState('waiting');
  };

  setConnectionState('waiting');

  const peers = room.getPeers?.();
  const ids = peers instanceof Map ? [...peers.keys()] : Object.keys(peers || {});
  if (ids.length) {
    markConnected();
    setConnectionState('connected');
    send({
      type: 'hello', id: state.myId,
      fileInfo: state.fileLoaded ? { name: state.fileName } : null,
      hasSubtitles: !!state.srtText,
    });
  }
}

// ---------------------------------------------------------------------------
// Manual SDP
// ---------------------------------------------------------------------------

function waitForIceGathering (pc) {
  return new Promise(resolve => {
    if (pc.iceGatheringState === 'complete') return resolve();
    const done = () => { if (pc.iceGatheringState === 'complete') { pc.removeEventListener('icegatheringstatechange', done); resolve(); } };
    pc.addEventListener('icegatheringstatechange', done);
    setTimeout(resolve, 5000);
  });
}

function setupDataChannel (dc) {
  state.manual.dc = dc;
  dc.onopen = () => {
    if (state.manual.closing) return;
    state.transport = {
      kind: 'manual',
      send: msg => { try { dc.send(JSON.stringify(msg)); } catch {} },
      disconnect: () => { try { dc.close(); } catch {} },
    };
    state.transportKind = 'manual';
    markConnected();
    setConnectionState('connected');
    send({ type: 'hello', id: state.myId, fileInfo: state.fileLoaded ? { name: state.fileName } : null, hasSubtitles: !!state.srtText });
  };
  dc.onmessage = e => { try { handleMessage(JSON.parse(e.data)); } catch {} };
  dc.onclose = () => {
    if (state.manual.closing) return;
    state.transport = null; state.transportKind = null;
    resetPeerState();
    setConnectionState('offline');
  };
}

function closeManualPcOnly () {
  state.manual.closing = true;
  if (state.manual.dc) { try { state.manual.dc.close(); } catch {} state.manual.dc = null; }
  if (state.manual.pc) { try { state.manual.pc.close(); } catch {} state.manual.pc = null; }
  state.manual.closing = false;
  state.transport = null; state.transportKind = null;
}

function newManualPc () {
  return new RTCPeerConnection({ iceServers: getIceServers() || DEFAULT_ICE });
}

function wireManualPc (pc) {
  pc.onconnectionstatechange = () => {
    const s = pc.connectionState;
    if (s === 'connected') setConnectionState('connected');
    else if (s === 'failed') setConnectionState('error');
    else if (s === 'disconnected') setConnectionState('reconnecting');
  };
}

async function manualCreateOffer () {
  closeManualPcOnly();
  const pc = newManualPc();
  state.manual.pc = pc;
  wireManualPc(pc);
  setupDataChannel(pc.createDataChannel('sync', { ordered: true }));
  const offer = await pc.createOffer();
  await pc.setLocalDescription(offer);
  await waitForIceGathering(pc);
  $('manualLocalSdp').value = pc.localDescription.sdp;
  toast('Offer ready — copy it to your peer');
}

async function manualCreateAnswer () {
  const remote = $('manualRemoteSdp').value.trim();
  if (!remote) { toast('Paste the offer first'); return; }
  closeManualPcOnly();
  const pc = newManualPc();
  state.manual.pc = pc;
  wireManualPc(pc);
  pc.ondatachannel = e => setupDataChannel(e.channel);
  try {
    await pc.setRemoteDescription({ type: 'offer', sdp: remote });
    const answer = await pc.createAnswer();
    await pc.setLocalDescription(answer);
    await waitForIceGathering(pc);
    $('manualLocalSdp').value = pc.localDescription.sdp;
    toast('Answer ready — copy it back');
  } catch (err) {
    toast(`SDP error: ${err.message}`);
  }
}

async function manualAcceptAnswer () {
  const remote = $('manualRemoteSdp').value.trim();
  if (!remote) { toast('Paste the answer first'); return; }
  if (!state.manual.pc) { toast('Create an offer first'); return; }
  try {
    await state.manual.pc.setRemoteDescription({ type: 'answer', sdp: remote });
    setConnectionState('connecting');
  } catch (err) { toast(`SDP error: ${err.message}`); }
}

// ---------------------------------------------------------------------------
// Connect / disconnect
// ---------------------------------------------------------------------------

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
    state.transportKind = null;
    try { await t.disconnect(); } catch {}
  }
  closeManualPcOnly();
  resetPeerState();
  setConnectionState('offline');
  updatePlayUI();
}

async function connect () {
  await disconnect();
  const roomId = ($('roomInput').value || '').trim();
  if (!roomId) { toast('Enter a room code'); return; }
  const choice = $('transportSelect').value;
  if (choice === 'manual') { toast('Use the manual SDP panel below'); return; }

  localStorage.setItem('sw.transport', choice);
  localStorage.setItem('sw.room', roomId);

  try {
    if (choice === 'mqtt-direct') await connectMqttDirect(roomId);
    else await connectTrystero(choice, roomId);
  } catch (err) {
    console.error(err);
    setConnectionState('error');
    toast('Connection failed — try another transport or manual SDP');
  }
}

// ---------------------------------------------------------------------------
// UI: play button, time, seek bar
// ---------------------------------------------------------------------------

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
  const x = Math.max(0, Math.min(rect.width, e.clientX - rect.left));
  const ratio = x / rect.width;
  return ratio;
}

function updateSeekPreview (ratio, e) {
  const preview = $('seekPreview');
  const dur = isFinite(video.duration) ? video.duration : 0;
  if (!dur) { preview.hidden = true; return; }
  const t = ratio * dur;
  preview.textContent = fmt(t);
  preview.hidden = false;
  const bar = $('seekBar');
  const rect = bar.getBoundingClientRect();
  const x = Math.max(40, Math.min(rect.width - 40, e.clientX - rect.left));
  preview.style.left = `${x}px`;
}

// Seek bar interactions
{
  const bar = $('seekBar');
  let dragging = false;

  const onDown = e => {
    if (!state.fileLoaded) return;
    dragging = true;
    state.seekDrag = true;
    bar.classList.add('seeking');
    bar.setPointerCapture(e.pointerId);
    const ratio = positionFromPointer(e);
    updateSeekPreview(ratio, e);
  };
  const onMove = e => {
    if (!state.fileLoaded) return;
    const ratio = positionFromPointer(e);
    updateSeekPreview(ratio, e);
    if (dragging) {
      // Update visual handle during drag (no local seek yet)
      $('seekProgress').style.width = `${ratio * 100}%`;
      $('seekHandle').style.left = `${ratio * 100}%`;
      const dur = isFinite(video.duration) ? video.duration : 0;
      $('currentTime').textContent = fmt(ratio * dur);
    }
  };
  const onUp = e => {
    if (!dragging) { $('seekPreview').hidden = true; return; }
    dragging = false;
    state.seekDrag = false;
    bar.classList.remove('seeking');
    $('seekPreview').hidden = true;
    const ratio = positionFromPointer(e);
    const dur = isFinite(video.duration) ? video.duration : 0;
    if (dur > 0) userSeek(ratio * dur);
  };
  const onLeave = () => { if (!dragging) $('seekPreview').hidden = true; };

  bar.addEventListener('pointerdown', onDown);
  bar.addEventListener('pointermove', onMove);
  bar.addEventListener('pointerup', onUp);
  bar.addEventListener('pointercancel', onUp);
  bar.addEventListener('pointerleave', onLeave);

  // Keyboard support for seek bar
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
// UI: rate, volume, subtitles, fullscreen, mute
// ---------------------------------------------------------------------------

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

function updateVolumeUI () {
  $('volumeSlider').value = String(state.volume);
  $('muteBtn').querySelector('.icon-vol').hidden = state.muted || state.volume === 0;
  $('muteBtn').querySelector('.icon-mute').hidden = !(state.muted || state.volume === 0);
}

function updateOffsetUI () {
  const el = $('offsetValue');
  if (el) el.textContent = `${state.subtitleOffset >= 0 ? '+' : ''}${state.subtitleOffset.toFixed(1)}s`;
}

function toggleFullscreen () {
  if (document.fullscreenElement) {
    document.exitFullscreen().catch(() => {});
    return;
  }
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
  if (state.subtitleSource === 'none') {
    openSubtitleDialog();
    return;
  }
  state.subtitleVisible = !state.subtitleVisible;
  applySubtitleState();
  updateSubtitleStatus();
  renderSubtitleAt(video.currentTime);
}

// ---------------------------------------------------------------------------
// UI: auto-hide chrome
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
  document.addEventListener('pointermove', showChrome, { passive: true });
  document.addEventListener('pointerdown', showChrome, { passive: true });
  document.addEventListener('keydown', showChrome);
  video.addEventListener('play', showChrome);
  video.addEventListener('pause', () => { clearTimeout(chromeTimer); document.body.classList.remove('chrome-hidden'); });
}

// ---------------------------------------------------------------------------
// UI: dialogs
// ---------------------------------------------------------------------------

function openDialog (id) {
  const d = $(id);
  if (!d) return;
  if (typeof d.showModal === 'function') d.showModal();
  else d.setAttribute('open', '');
}

function bindDialogs () {
  document.querySelectorAll('.modal').forEach(dialog => {
    dialog.addEventListener('click', e => {
      if (e.target === dialog) dialog.close();
    });
    dialog.querySelectorAll('[data-close]').forEach(btn => {
      btn.addEventListener('click', () => dialog.close());
    });
  });
}

function openSubtitleDialog () {
  updateSubtitleStatus();
  updateOffsetUI();
  openDialog('subtitleDialog');
}

// ---------------------------------------------------------------------------
// Keyboard shortcuts
// ---------------------------------------------------------------------------

function isTypingTarget (el) {
  return el && (
    el.tagName === 'INPUT' ||
    el.tagName === 'TEXTAREA' ||
    el.tagName === 'SELECT' ||
    el.isContentEditable
  );
}

function bindKeyboard () {
  document.addEventListener('keydown', e => {
    if (isTypingTarget(e.target)) return;
    if (e.ctrlKey || e.metaKey || e.altKey) return;

    // Don't intercept when a dialog is open (except Escape).
    const anyDialogOpen = document.querySelector('dialog[open]');
    if (anyDialogOpen) {
      if (e.key === 'Escape') anyDialogOpen.close();
      return;
    }

    switch (e.key) {
      case ' ':
        e.preventDefault();
        togglePlay();
        break;
      case 'ArrowLeft':
        e.preventDefault();
        skipRelative(e.shiftKey ? -10 : -5);
        break;
      case 'ArrowRight':
        e.preventDefault();
        skipRelative(e.shiftKey ? 10 : 5);
        break;
      case 'ArrowUp':
        e.preventDefault();
        adjustVolume(0.1);
        break;
      case 'ArrowDown':
        e.preventDefault();
        adjustVolume(-0.1);
        break;
      case 'm': case 'M':
        e.preventDefault();
        toggleMute();
        break;
      case 'f': case 'F':
        e.preventDefault();
        toggleFullscreen();
        break;
      case 'c': case 'C':
        e.preventDefault();
        toggleSubtitles();
        break;
      case 's': case 'S':
        e.preventDefault();
        resyncToPeer();
        break;
      case '?':
        e.preventDefault();
        openDialog('shortcutsDialog');
        break;
      case 'r': case 'R':
        e.preventDefault();
        toggleReactionPanel();
        break;
      case 'Escape':
        if (!$('reactionPanel').hidden) {
          e.preventDefault();
          closeReactionPanel();
        }
        break;
    }
  });
}

function adjustVolume (delta) {
  state.volume = Math.max(0, Math.min(1, state.volume + delta));
  state.muted = false;
  video.volume = state.volume;
  video.muted = false;
  localStorage.setItem('sw.volume', String(state.volume));
  updateVolumeUI();
}

function toggleMute () {
  state.muted = !state.muted;
  video.muted = state.muted;
  updateVolumeUI();
}

// ---------------------------------------------------------------------------
// Debug panel
// ---------------------------------------------------------------------------

function updateDebugPanel () {
  if (!DEBUG) return;
  $('dbgOffset').textContent = state.offsetReady
    ? `${state.peerOffset >= 0 ? '+' : ''}${Math.round(state.peerOffset)} ms`
    : '—';
  $('dbgDrift').textContent = state.fileLoaded
    ? `${state.drift >= 0 ? '+' : ''}${state.drift.toFixed(2)} s`
    : '—';
  $('dbgPeer').textContent = state.peerCount ? `1 (${state.peerHasFile ? 'has file' : 'no file'})` : 'none';
  $('dbgTransport').textContent = state.transportKind || '—';
  $('dbgState').textContent = state.connectionState;
}

// ---------------------------------------------------------------------------
// Video event wiring
// ---------------------------------------------------------------------------

function bindVideoEvents () {
  video.addEventListener('loadedmetadata', onLoadedMetadata);
  video.addEventListener('durationchange', () => {
    if (state.fileLoaded) setFileInfo(state.fileName, video.duration);
  });
  video.addEventListener('timeupdate', () => {
    updateTimeUI();
    renderSubtitleAt(video.currentTime);
  });
  video.addEventListener('progress', updateBufferedUI);
  video.addEventListener('play', updatePlayUI);
  video.addEventListener('pause', updatePlayUI);
  video.addEventListener('ended', () => {
    updatePlayUI();
    if (state.peerCount > 0 && state.fileLoaded) {
      broadcast({ type: 'pause', positionSeconds: video.duration, atPeerMs: now() });
    }
  });
  video.addEventListener('error', () => {
    toast('Video error — this MP4 may use an unsupported codec');
  });
  video.addEventListener('click', togglePlay);
}

// ---------------------------------------------------------------------------
// Bind UI controls
// ---------------------------------------------------------------------------

function bindControls () {
  $('pickVideoBtn').addEventListener('click', () => $('fileInput').click());
  $('fileInput').addEventListener('change', e => {
    const f = e.target.files?.[0];
    if (f) loadVideoFile(f);
  });

  $('playBtn').addEventListener('click', togglePlay);
  $('centerPlay').addEventListener('click', togglePlay);

  $('reactionBtn').addEventListener('click', toggleReactionPanel);

  $('skipBackBtn').addEventListener('click', () => skipRelative(-10));
  $('skipForwardBtn').addEventListener('click', () => skipRelative(10));

  $('muteBtn').addEventListener('click', toggleMute);
  $('volumeSlider').addEventListener('input', e => {
    state.volume = Number(e.target.value);
    state.muted = false;
    video.volume = state.volume;
    video.muted = false;
    localStorage.setItem('sw.volume', String(state.volume));
    updateVolumeUI();
  });

  $('rateSelect').addEventListener('change', e => userRate(Number(e.target.value)));

  $('ccBtn').addEventListener('click', openSubtitleDialog);
  $('shortcutsBtn').addEventListener('click', () => openDialog('shortcutsDialog'));
  $('fsBtn').addEventListener('click', toggleFullscreen);

  document.addEventListener('fullscreenchange', () => {
    const isFs = !!document.fullscreenElement;
    $('fsBtn').querySelector('.icon-fs').hidden = isFs;
    $('fsBtn').querySelector('.icon-fs-exit').hidden = !isFs;
  });

  // Subtitles dialog controls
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
      localStorage.setItem('sw.subSize', btn.dataset.size);
    });
  });
  document.querySelectorAll('[data-pos]').forEach(btn => {
    btn.addEventListener('click', () => {
      document.querySelectorAll('[data-pos]').forEach(b => b.classList.remove('active'));
      btn.classList.add('active');
      subtitleOverlay.classList.toggle('top', btn.dataset.pos === 'top');
      localStorage.setItem('sw.subPos', btn.dataset.pos);
    });
  });

  // Connection dialog
  $('connectionPill').addEventListener('click', () => openDialog('connectionDialog'));
  $('connectBtn').addEventListener('click', connect);
  $('disconnectBtn').addEventListener('click', disconnect);
  $('genRoomBtn').addEventListener('click', genRoom);
  $('transportSelect').addEventListener('change', () => {
    const choice = $('transportSelect').value;
    $('manualPanel').hidden = choice !== 'manual';
  });

  $('manualOfferBtn').addEventListener('click', manualCreateOffer);
  $('manualAnswerBtn').addEventListener('click', manualCreateAnswer);
  $('manualAcceptBtn').addEventListener('click', manualAcceptAnswer);
}

// ---------------------------------------------------------------------------
// Room code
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

// ---------------------------------------------------------------------------
// Drag and drop
// ---------------------------------------------------------------------------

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
  window.addEventListener('dragleave', e => {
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
    if (videoFile) {
      loadVideoFile(videoFile);
    } else {
      const srtFile = files.find(f => /\.srt$/i.test(f.name) || f.type === 'text/plain');
      if (srtFile) {
        // Load SRT
        const reader = new FileReader();
        reader.onload = () => {
          const text = String(reader.result || '');
          state.srtText = text;
          state.subtitleCues = parseSrt(text);
          state.subtitleSource = 'srt';
          state.subtitleVisible = true;
          state.subtitleOffset = 0;
          applySubtitleState();
          updateSubtitleStatus();
          renderSubtitleAt(video.currentTime);
          if (state.peerCount > 0) send({ type: 'subtitle', text });
          toast('SRT loaded');
        };
        reader.readAsText(srtFile);
      } else {
        toast('Unsupported file — drop an MP4 or SRT');
      }
    }
  });
}

// ---------------------------------------------------------------------------
// Init
// ---------------------------------------------------------------------------

function init () {
  // Load persisted prefs
  const savedVolume = localStorage.getItem('sw.volume');
  if (savedVolume !== null) {
    state.volume = Math.max(0, Math.min(1, Number(savedVolume)));
    video.volume = state.volume;
  }
  const savedTransport = localStorage.getItem('sw.transport');
  if (savedTransport) {
    const sel = $('transportSelect');
    if ([...sel.options].some(o => o.value === savedTransport)) {
      sel.value = savedTransport;
      sel.dispatchEvent(new Event('change'));
    }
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

  $('iceServers').value = JSON.stringify(DEFAULT_ICE, null, 2);

  if (!savedRoom) genRoom();

  bindVideoEvents();
  bindControls();
  bindDialogs();
  bindKeyboard();
  bindAutoHide();
  bindDragAndDrop();

  updatePlayUI();
  updateTimeUI();
  updateBufferedUI();
  updateVolumeUI();
  updateSubtitleStatus();
  updateOffsetUI();
  setConnectionState('offline');

  if (DEBUG) {
    $('debugPanel').hidden = false;
    updateDebugPanel();
  }

  initReactions();
  setInterval(sendHeartbeat, HEARTBEAT_MS);

  window.addEventListener('beforeunload', () => {
    if (state.videoUrl) URL.revokeObjectURL(state.videoUrl);
    disconnect();
  });
}

init();

// ============================================================================
// Reactions — live emoji overlay
// ============================================================================
//
// Message format on the existing channel:
//   { type: "reaction", emoji, sentAtUtc, id }
//
// - id is generated per userReact() call; used for dedupe on both sides.
// - sentAtUtc is informational (sender's local Date.now()); not needed to
//   render. Clock-offset machinery is not required for rendering since the
//   render is purely local on receipt. The message is still timestamped so
//   it matches the other event shapes and could be interpreted via
//   peerToLocal() if ever needed.
// - No queueing on disconnect. If the channel is not ready, reactions are
//   dropped. Never replayed.
// - Animations are deterministic per id so both screens look identical.

// ---------------------------------------------------------------------------
// Deterministic per-id parameters
// ---------------------------------------------------------------------------

function hashToUnit (str) {
  // FNV-1a -> 0..1
  let h = 2166136261;
  for (let i = 0; i < str.length; i++) {
    h ^= str.charCodeAt(i);
    h = Math.imul(h, 16777619);
  }
  return (h >>> 0) / 4294967295;
}

function reactionParams (id) {
  const seed = hashToUnit(id);
  return {
    dur:    2500 + seed * 600,                       // 2.5 – 3.1 s
    rise:   -(180 + seed * 80),                      // -180 – -260 px
    sway:   (hashToUnit(id + 's') - 0.5) * 50,       // ±25 px
    rot:    (hashToUnit(id + 'r') - 0.5) * 24,       // ±12 deg
    startX: 30 + hashToUnit(id + 'x') * 40,          // 30 – 70 %
  };
}

// ---------------------------------------------------------------------------
// Rendering
// ---------------------------------------------------------------------------

function syncReactionOverlayZ () {
  // Reactions are normally below subtitles/controls (z=4). When the empty
  // state is visible (file not yet loaded) we raise them above it so a
  // peer's reaction is still visible.
  const overlay = $('reactionOverlay');
  const emptyVisible = !$('emptyState').classList.contains('hidden');
  overlay.classList.toggle('elevated', emptyVisible);
}

function renderReaction ({ emoji, id }) {
  const overlay = $('reactionOverlay');
  syncReactionOverlayZ();

  // Cap concurrent reactions. Oldest fades early.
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
  // Safety net if animationend is missed (reduced motion, tab throttling).
  setTimeout(cleanup, p.dur + 500);
}

// ---------------------------------------------------------------------------
// Send / receive
// ---------------------------------------------------------------------------

function userReact (emoji) {
  if (!REACTIONS.includes(emoji)) return;

  // Per-user rate limit.
  const t = performance.now();
  if (t - state.lastReactionTime < REACTION_RATE_MS) return;
  state.lastReactionTime = t;

  const id = randomId();
  // Prevent any theoretical self-redelivery from double-rendering.
  state.seen.add(id);

  // Optimistic render — sender sees it immediately.
  renderReaction({ emoji, id });

  // Broadcast on the existing channel. Silently dropped if offline —
  // never queued.
  if (state.transport) {
    send({ type: 'reaction', emoji, sentAtUtc: now(), id });
  }

  // Update local recent list (not synced).
  addRecentReaction(emoji);
}

function onRemoteReaction (msg) {
  if (!msg || typeof msg.emoji !== 'string' || typeof msg.id !== 'string') return;
  if (!REACTIONS.includes(msg.emoji)) return; // ignore anything outside the palette
  if (state.seen.has(msg.id)) return;
  state.seen.add(msg.id);
  renderReaction({ emoji: msg.emoji, id: msg.id });
}

// ---------------------------------------------------------------------------
// Recent reactions (per-device, localStorage)
// ---------------------------------------------------------------------------

function getRecentReactions () {
  try {
    const raw = localStorage.getItem('sw.recentReactions');
    if (!raw) return [];
    const arr = JSON.parse(raw);
    return Array.isArray(arr) ? arr.filter(e => REACTIONS.includes(e)).slice(0, 4) : [];
  } catch {
    return [];
  }
}

function addRecentReaction (emoji) {
  const list = getRecentReactions().filter(e => e !== emoji);
  list.unshift(emoji);
  if (list.length > 4) list.length = 4;
  try { localStorage.setItem('sw.recentReactions', JSON.stringify(list)); } catch {}
  renderRecentReactions(list);
}

function renderRecentReactions (list) {
  const container = $('reactionRecent');
  if (!list.length) {
    container.hidden = true;
    container.innerHTML = '';
    return;
  }
  container.hidden = false;
  container.innerHTML = '';
  for (const emoji of list) {
    const btn = document.createElement('button');
    btn.type = 'button';
    btn.className = 'reaction-recent-cell';
    btn.textContent = emoji;
    btn.setAttribute('aria-label', `Send ${emoji}`);
    btn.addEventListener('click', () => {
      userReact(emoji);
      closeReactionPanel();
    });
    container.appendChild(btn);
  }
}

// ---------------------------------------------------------------------------
// Picker panel
// ---------------------------------------------------------------------------

function buildReactionGrid () {
  const grid = $('reactionGrid');
  grid.innerHTML = '';
  REACTIONS.forEach((emoji, idx) => {
    const cell = document.createElement('button');
    cell.type = 'button';
    cell.className = 'reaction-cell';
    cell.textContent = emoji;
    cell.dataset.idx = String(idx);
    cell.dataset.emoji = emoji;
    cell.setAttribute('aria-label', `Send ${emoji}`);
    cell.addEventListener('click', () => {
      userReact(emoji);
      closeReactionPanel();
    });
    grid.appendChild(cell);
  });
}

function positionReactionPanel () {
  const panel = $('reactionPanel');
  const btn = $('reactionBtn');
  if (!panel || !btn) return;

  const btnRect = btn.getBoundingClientRect();
  const appRect = $('app').getBoundingClientRect();

  // Anchor panel above the button, right-aligned with it.
  const right = Math.max(8, appRect.right - btnRect.right);
  const bottom = Math.max(8, appRect.bottom - btnRect.top + 8);

  panel.style.right = `${right}px`;
  panel.style.bottom = `${bottom}px`;
  // Clear the CSS defaults that get overridden by inline styles.
  panel.style.left = 'auto';
}

function outsideReactionPanelClick (e) {
  const panel = $('reactionPanel');
  const btn = $('reactionBtn');
  if (panel.contains(e.target) || btn.contains(e.target)) return;
  closeReactionPanel();
}

function openReactionPanel () {
  const panel = $('reactionPanel');
  if (!panel.hidden) return;

  renderRecentReactions(getRecentReactions());
  positionReactionPanel();

  panel.hidden = false;
  state.reactionPanelOpen = true;
  $('reactionBtn').setAttribute('aria-expanded', 'true');

  // Focus first cell for keyboard users.
  const first = panel.querySelector('.reaction-cell');
  if (first) first.focus();

  document.addEventListener('pointerdown', outsideReactionPanelClick, true);

  // Auto-close if focus leaves the panel entirely (Tab out).
  panel.addEventListener('focusout', onPanelFocusOut);
}

function onPanelFocusOut () {
  requestAnimationFrame(() => {
    const panel = $('reactionPanel');
    if (panel.hidden) return;
    if (!panel.contains(document.activeElement)) {
      closeReactionPanel();
    }
  });
}

function closeReactionPanel () {
  const panel = $('reactionPanel');
  if (!panel || panel.hidden) return;
  panel.hidden = true;
  state.reactionPanelOpen = false;
  $('reactionBtn').setAttribute('aria-expanded', 'false');
  document.removeEventListener('pointerdown', outsideReactionPanelClick, true);
  panel.removeEventListener('focusout', onPanelFocusOut);

  // Return focus to the button if it was inside the panel.
  if (panel.contains(document.activeElement)) {
    $('reactionBtn').focus();
  }
}

function toggleReactionPanel () {
  if ($('reactionPanel').hidden) openReactionPanel();
  else closeReactionPanel();
}

// ---------------------------------------------------------------------------
// Grid keyboard navigation
// ---------------------------------------------------------------------------

function setupReactionPanelKeyboard () {
  const panel = $('reactionPanel');
  panel.addEventListener('keydown', e => {
    const grid = $('reactionGrid');
    const cells = [...grid.querySelectorAll('.reaction-cell')];
    if (!cells.length) return;

    const currentIdx = cells.indexOf(document.activeElement);
    if (currentIdx < 0) {
      // Focus is on a recent cell or the panel container — let Enter/Space
      // and arrows fall through to the browser / main handler.
      if (e.key === 'Escape') {
        e.preventDefault();
        e.stopPropagation();
        closeReactionPanel();
      }
      return;
    }

    const cols = getComputedStyle(grid).gridTemplateColumns
      .split(' ').filter(Boolean).length || 10;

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
        // Trigger the button click ourselves and stop the event so the
        // document-level Space handler (play/pause) doesn't also fire.
        e.preventDefault();
        e.stopPropagation();
        cells[currentIdx].click();
        return;
      case 'Escape':
        e.preventDefault();
        e.stopPropagation();
        closeReactionPanel();
        return;
      default:
        return;
    }

    if (next >= 0 && next < cells.length) {
      e.preventDefault();
      e.stopPropagation();
      cells[next].focus();
    }
  });
}

// ---------------------------------------------------------------------------
// Init
// ---------------------------------------------------------------------------

function initReactions () {
  buildReactionGrid();
  renderRecentReactions(getRecentReactions());
  setupReactionPanelKeyboard();
  syncReactionOverlayZ();
}

// Debug handle
window.SW = state;

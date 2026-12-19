#!/usr/bin/env node
// Build step: download each palette emoji's Telegram .tgs from Telemoji's
// /tgs/ folder, gunzip it, validate it as Lottie JSON, and write plain JSON
// to assets/emoji/lottie/.
//
// IMPORTANT: Telemoji's /lottie/*.json files are NOT plain JSON — they are
// gzip payloads served with a .json extension (no Content-Encoding header),
// so JSON.parse() fails in the browser and every emoji silently falls back
// to a system glyph. The /tgs/ folder holds the real files. We gunzip here
// so the runtime gets valid JSON and never needs pako/DecompressionStream.
//
//   node scripts/build-emoji-assets.mjs [--force]

import { mkdir, writeFile, readFile } from 'node:fs/promises';
import { existsSync } from 'node:fs';
import { gunzipSync } from 'node:zlib';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

const ROOT = path.resolve(fileURLToPath(new URL('..', import.meta.url)));
const LOTTIE_DIR = path.join(ROOT, 'assets/emoji/lottie');
const WEBP_DIR = path.join(ROOT, 'assets/emoji/webp');
const MAP_PATH = path.join(ROOT, 'assets/emoji/emoji-map.json');
const VENDOR_DIR = path.join(ROOT, 'vendor');
const VENDOR_PATH = path.join(VENDOR_DIR, 'lottie.min.js');

const TELEMOJI_TGS  = 'https://saeedtahmtan.github.io/telemoji/tgs/animated/';
const TELEMOJI_WEBP = 'https://saeedtahmtan.github.io/telemoji/webp/animated/';
const LOTTIE_WEB_URL =
  'https://cdn.jsdelivr.net/npm/lottie-web@5.12.2/build/player/lottie.min.js';

const FORCE = process.argv.includes('--force');

// Exact palette, exact order. Candidate Telemoji basenames per emoji
// (first that resolves wins). Convention: U+XXXX per code point,
// ZWJ sequences joined with "_U+200D_", no FE0F in the filename.
const PALETTE = [
  ['😀', ['U+1F600_1']],
  ['😁', ['U+1F601_1']],
  ['😊', ['U+1F60A_1']],
  ['😍', ['U+1F60D_1']],
  ['😘', ['U+1F618_1']],
  ['🤭', ['U+1F92D_1']],
  ['🤣', ['U+1F923_1']],
  ['🥹', ['U+1F979_1']],
  ['🥲', ['U+1F972_1']],
  ['🥺', ['U+1F97A_1']],
  ['😈', ['U+1F608_1']],
  ['🤤', ['U+1F924_1']],
  ['🫣', ['U+1FAE3_1']],
  ['😑', ['U+1F611_1']],
  ['😵‍💫', ['U+1F635_U+200D_U+1F4AB_1']],
  ['😱', ['U+1F631_1']],
  ['🤯', ['U+1F92F_1']],
  ['😫', ['U+1F62B_1']],
  ['😭', ['U+1F62D_1']],
  ['😡', ['U+1F621_1']],
  ['❤️‍🔥', ['U+2764_U+200D_U+1F525_1', 'U+2764_U+FE0F_U+200D_U+1F525_1']],
  ['💖', ['U+1F496_1']],
  ['🦋', ['U+1F98B_1']],
  ['💋', ['U+1F48B_1']],
  ['🫦', ['U+1FAE6_1']],
  ['💤', ['U+1F4A4_1']],
  ['🍽', ['U+1F37D_1', 'U+1F37D_U+FE0F_1']],
  ['🧻', ['U+1F9FB_1']],
  ['👍', ['U+1F44D_1']],
  ['❓', ['U+2753_1']],
];

function canonicalCode(emoji) {
  return [...emoji]
    .map(c => c.codePointAt(0).toString(16))
    .filter(h => h !== 'fe0f')          // presentation selector, not identity
    .join('-');
}

function isValidLottie(obj) {
  return obj && typeof obj === 'object'
    && Array.isArray(obj.layers) && obj.layers.length > 0
    && typeof obj.fr === 'number' && obj.fr > 0
    && typeof obj.ip === 'number'
    && typeof obj.op === 'number' && obj.op > obj.ip
    && typeof obj.w === 'number' && typeof obj.h === 'number';
}

async function fetchBuffer(url) {
  try {
    const res = await fetch(url);
    if (!res.ok) return null;
    return Buffer.from(await res.arrayBuffer());
  } catch { return null; }
}

// Download a .tgs (gzip), inflate it, validate as Lottie. Returns text or null.
async function fetchTgsAsLottie(candidates) {
  for (const base of candidates) {
    const buf = await fetchBuffer(TELEMOJI_TGS + base + '.tgs');
    if (!buf || buf.length < 2) continue;
    if (buf[0] !== 0x1f || buf[1] !== 0x8b) continue;   // gzip magic
    let text;
    try { text = gunzipSync(buf).toString('utf8'); } catch { continue; }
    let parsed;
    try { parsed = JSON.parse(text); } catch { continue; }
    if (!isValidLottie(parsed)) continue;
    return text;
  }
  return null;
}

async function fetchWebp(candidates) {
  for (const base of candidates) {
    const buf = await fetchBuffer(TELEMOJI_WEBP + base + '.webp');
    if (!buf || buf.length < 12) continue;
    if (buf.toString('ascii', 0, 4) !== 'RIFF' ||
        buf.toString('ascii', 8, 12) !== 'WEBP') continue;
    return buf;
  }
  return null;
}

async function main() {
  await mkdir(LOTTIE_DIR, { recursive: true });
  await mkdir(WEBP_DIR, { recursive: true });
  await mkdir(VENDOR_DIR, { recursive: true });

  // 1. Vendor lottie-web (build-time download only).
  if (!existsSync(VENDOR_PATH) || FORCE) {
    process.stdout.write('lottie-web … ');
    const res = await fetch(LOTTIE_WEB_URL);
    if (!res.ok) throw new Error(`lottie-web download failed: ${res.status}`);
    await writeFile(VENDOR_PATH, await res.text());
    console.log('ok');
  }

  // 2. Per-emoji: TGS → gunzip → validated Lottie JSON; WebP only if no TGS.
  const map = {
    version: 2,
    generated: new Date().toISOString(),
    source: {
      name: 'Telemoji (mirror of Telegram AnimatedEmojies pack)',
      repo: 'https://github.com/saeedtahmtan/telemoji',
      upstream: 'https://saeedtahmtan.github.io/telemoji/',
      note: 'Assets derived from the /tgs/ folder (gunzipped at build time). ' +
            'The /lottie/ folder is not used: its *.json files are gzip bytes, ' +
            'not JSON. Artwork © Telegram; distributed for personal use. ' +
            'Repo code MIT.',
    },
    emojis: {},
  };
  const missingLottie = [];
  const missingAll = [];

  for (const [emoji, candidates] of PALETTE) {
    const code = canonicalCode(emoji);
    const jsonFile = `${code}.json`;
    const jsonDest = path.join(LOTTIE_DIR, jsonFile);
    let text = null;

    if (!FORCE && existsSync(jsonDest)) {
      const existing = await readFile(jsonDest, 'utf8');
      try {
        if (isValidLottie(JSON.parse(existing))) text = existing;
      } catch { /* rebuild below */ }
    }
    if (!text) text = await fetchTgsAsLottie(candidates);
    if (text) await writeFile(jsonDest, text);

    let webpPath = null;
    if (!text) {
      const webpDest = path.join(WEBP_DIR, `${code}.webp`);
      if (!FORCE && existsSync(webpDest)) {
        webpPath = `assets/emoji/webp/${code}.webp`;
      } else {
        const buf = await fetchWebp(candidates);
        if (buf) {
          await writeFile(webpDest, buf);
          webpPath = `assets/emoji/webp/${code}.webp`;
        }
      }
    }

    map.emojis[emoji] = {
      code,
      file: text ? jsonFile : null,
      hasLottie: !!text,
      webp: webpPath,
      thumbFrameRatio: text ? 0.9 : null,
    };

    if (text) console.log(`  ✓ ${emoji}  ${jsonFile}`);
    else if (webpPath) { console.log(`  ◐ ${emoji}  no TGS — static WebP`); missingLottie.push(emoji); }
    else { console.log(`  ✗ ${emoji}  no asset — system glyph`); missingLottie.push(emoji); missingAll.push(emoji); }
  }

  for (const [emoji] of PALETTE) {
    if (!map.emojis[emoji]) throw new Error(`palette entry missing from map: ${emoji}`);
  }

  await writeFile(MAP_PATH, JSON.stringify(map, null, 2) + '\n');

  const ok = PALETTE.length - missingLottie.length;
  console.log(`\n${ok}/${PALETTE.length} with Telegram Lottie.`);
  if (missingLottie.length) console.log(`No Lottie (WebP or glyph fallback): ${missingLottie.join(' ')}`);
  if (missingAll.length) console.log(`No asset at all: ${missingAll.join(' ')}`);
  console.log('\nNext:  git add assets vendor && git commit -m "Rebuild Telegram emoji assets from TGS"');
}

main().catch(err => { console.error(err); process.exit(1); });
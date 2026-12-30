// VLESS over WebSocket relay entry (TCP only), pure Node + ws.
// Fetches line config (uuid/path/upstream https proxy) from CONFIG_URL
// (a JSON document) at boot and every 5 minutes, so upstream rotation
// needs no redeploy. Dial: TLS to upstream proxy + HTTP CONNECT.
//
// 2026-12-11 self-heal revision. Twice today the Render instance wedged
// (root page 200, every WS dial timing out) and only a redeploy
// recovered it. Fixes, mechanism first:
//  - dial socket now handles 'close' before the CONNECT response
//    completes; previously the callback was dropped and the client
//    connection hung forever.
//  - config fetch has a request timeout and a body cap; previously one
//    hung fetch stopped all future refreshes (the retry timer is only
//    re-armed inside callbacks), pinning stale lines forever.
//  - backpressure both directions; previously a slow consumer buffered
//    unboundedly in memory.
//  - VLESS header buffer is capped.
// Self-heal backstop: consecutive dial failures (timeout / network
// error / premature close) with no success between them exit the
// process so the platform restarts it. A proxy refusal proves the
// upstream edge is reachable (exit-side problem), so it resets the
// counter instead of counting toward a restart. A minimum-uptime gate
// prevents restart storms; a fresh process re-arms the gate, so the
// worst case is one self-heal restart per gate window. Idle time
// never counts: only dial outcomes move the counter.
//
// 2026-12-11 race revision. The UR edge CONNECT latency tail
// (5.0-5.6s episodes, four waves today) exceeds the phone client's
// ~5s dial tolerance while the exit itself stays healthy, so a
// single-shot dial loses on tail draws. Two hedges, both env-gated:
//  - hedged dialing: parallel dial attempts staggered by
//    DIAL_HEDGE_MS (Happy-Eyeballs / hedged-requests pattern); the
//    first CONNECT success wins and the losers are cancelled. The
//    logical dial fails only when every attempt fails, and the
//    self-heal counter moves once per logical dial, so watchdog
//    semantics are unchanged.
//  - warm pool: a small pool of pre-established TLS connections to
//    each line's UR edge, so a dial starts at CONNECT instead of
//    paying TCP+TLS handshake RTT first. Warm sockets are age-capped
//    and evicted on close/error; a dead warm socket just fails its
//    attempt and the race falls back to fresh dials.
//
// 2026-12-12 degrade revision. Twice tonight the Hostly instance
// degraded without wedging outright: dials took 5-6s and succeeded
// ~1 in 3, so every success reset the consecutive-failure counter
// and the process sat degraded for ~50 minutes until a manual
// restart. The consecutive counter cannot see "slow but sometimes
// works". Added a sliding-window degrade trigger beside it:
//  - severe: 8-min window, >=10 dials, success rate <=10%.
//  - degraded: 20-min window, >=15 dials spanning >=15 min,
//    success rate <=30%, and >=75% of dials slow (>=3s) or failed.
// Refusals never enter the window (edge reachable = relay healthy,
// exit-side problem; restarting cannot help). Thresholds are
// deliberately conservative: an exit-side latency wave (40-50%
// success at 4-6s) stays above the rate gate, so a wave does not
// restart the fleet; only a sustained near-dead dial path does.
// SELFHEAL_DEGRADE=0 restores the pre-revision watchdog exactly.
const http = require('http');
const https = require('https');
const tls = require('tls');
const net = require('net');
const crypto = require('crypto');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 3000;
const CONFIG_URL = process.env.CONFIG_URL || '';
// Mirror token gate (2026-12-12): sent as x-config-token when fetching
// the line config. Unset = no header (transition-compatible with the
// mirror's tolerant mode). The header is only sent to the CONFIG_URL
// host, never across a redirect to a different host.
const CONFIG_TOKEN = process.env.CONFIG_TOKEN || '';
let CONFIG_HOST = '';
try { CONFIG_HOST = new URL(CONFIG_URL).host; } catch {}
const envNum = (v, d) => { const n = Number(v); return v !== undefined && Number.isFinite(n) && n >= 0 ? n : d; };
// Idle self-probe (2026-12-12): synthetic dials keep the self-heal
// watchdog fed when subscription routing starves this relay of real
// traffic (Hostly sat at 0/3 for rounds with too few dials to reach
// the window thresholds). SELFPROBE_MS=0 disables.
const SELFPROBE_MS = envNum(process.env.SELFPROBE_MS, 60 * 1000);
const SELFPROBE_TARGET = process.env.SELFPROBE_TARGET || 'www.gstatic.com:443';
const DIAL_TIMEOUT_MS = envNum(process.env.DIAL_TIMEOUT_MS, 45000);
const SELFHEAL_FAIL_THRESHOLD = envNum(process.env.SELFHEAL_FAIL_THRESHOLD, 5);
const SELFHEAL_MIN_UPTIME_MS = envNum(process.env.SELFHEAL_MIN_UPTIME_MS, 5 * 60 * 1000);
const SELFHEAL_DEGRADE = envNum(process.env.SELFHEAL_DEGRADE, 1) !== 0;
const DEGRADE_W1_MS = envNum(process.env.DEGRADE_W1_MS, 8 * 60 * 1000);
const DEGRADE_W1_MIN = envNum(process.env.DEGRADE_W1_MIN, 10);
const DEGRADE_W1_RATE = envNum(process.env.DEGRADE_W1_RATE, 0.10);
const DEGRADE_W2_MS = envNum(process.env.DEGRADE_W2_MS, 20 * 60 * 1000);
const DEGRADE_W2_MIN = envNum(process.env.DEGRADE_W2_MIN, 15);
const DEGRADE_W2_RATE = envNum(process.env.DEGRADE_W2_RATE, 0.30);
const DEGRADE_W2_SPAN_MS = envNum(process.env.DEGRADE_W2_SPAN_MS, 15 * 60 * 1000);
const DEGRADE_SLOW_MS = envNum(process.env.DEGRADE_SLOW_MS, 3000);
const DEGRADE_SLOW_SHARE = envNum(process.env.DEGRADE_SLOW_SHARE, 0.75);
const DIAL_RACE = envNum(process.env.DIAL_RACE, 1) !== 0;
const DIAL_RACE_MAX = Math.max(1, envNum(process.env.DIAL_RACE_MAX, 3));
const DIAL_HEDGE_MS = envNum(process.env.DIAL_HEDGE_MS, 500);
const WARM_POOL = envNum(process.env.WARM_POOL, 0) !== 0; // 2026-12-23: warm sockets suspected data blackhole
const WARM_POOL_SIZE = Math.max(0, envNum(process.env.WARM_POOL_SIZE, 2));
const WARM_MAX_AGE_MS = envNum(process.env.WARM_MAX_AGE_MS, 60 * 1000);
const STARTED_AT = Date.now();

let LINES = {}; // path -> {uuidBuf, ur_host, ur_port}
let SHARE_SUBS = {}; // token -> {url, expires} share subscription endpoint (2026-12-30)

// --- share-link stats (2026-12-30, user-requested) ----------------------
// Per share link (label guest/test): subscription pull count + recent
// pull times (Beijing) and forwarded payload bytes up/down through its
// share slots. No IPs, no user agents, no tokens are recorded.
// Persistence: a dedicated secret gist (share-stats.json), written by
// this relay throttled/coalesced (<=1 PATCH per 60s) so gist write
// limits are not hit; a flush is also attempted on SIGTERM/self-heal.
// The GitHub token needed for that write arrives in lines.json
// share_stats.enc, encrypted to a public key derived from this
// relay's CONFIG_TOKEN env secret (X25519 ECIES); the plaintext token
// never sits in the gist config or this repo. Without CONFIG_TOKEN
// an ephemeral per-boot keypair is used and the owner re-encrypts
// on next sync (see statsPrivKey).
let SHARE_PREFIX_LABEL = {}; // slot prefix (shareA) -> label (guest)
let SHARE_LABEL_TOTAL = {};  // label -> traffic quota bytes (100GB default)
let SHARE_LABEL_FIRST = {};  // label -> first-import epoch sec (from config)
let SHARE_LABEL_VALIDITY = {}; // label -> validity days from first import
// Validity runs from first import (2026-12-30, user decision,
// default): a share link's clock starts at its first successful
// subscription pull; expiry = first import + validity days
// (default 7 days when the user does not specify a duration).
// Refreshes never extend it. Before first import the userinfo
// expire shows generation+7d as a placeholder estimate only and
// the link is NOT killed at that placeholder time.
// Full basic monitoring per share link (2026-12-30, user-approved
// default): online state + last active time, second-device reject
// count/times (no plaintext IPs), daily up/down (Beijing days),
// remaining quota/days (computed at query time), per-slot
// connection/traffic distribution and dial failure counts. When a
// link's cumulative up+down reaches its quota, new node connections
// are refused (and live ones cut); subscription pulls still work so
// the card shows the exhausted usage. Original/home slots are
// never monitored or limited.
let shareStats = { links: {} };
let statsCfg = null;       // {gist_id, enc} from lines.json
let statsToken = null;
let statsLoaded = false;   // base totals merged from the stats gist
let statsLoading = false;
let statsDirty = false;
let statsFlushTimer = null;
let lastStatsFlushAt = 0;
const STATS_FLUSH_MIN_MS = 60 * 1000;
const STATS_EVENTS_CAP = 200;

function beijingIso(ts) {
  return new Date(ts + 8 * 3600 * 1000).toISOString()
    .replace(/\.\d{3}Z$/, '+08:00');
}
function statsEntry(label) {
  if (!shareStats.links[label]) {
    shareStats.links[label] = { pulls: 0, last_pull: null, events: [],
      up: 0, down: 0, last_active: null, online_conns: 0,
      first_pull: null,
      reject_count: 0, last_reject: null, reject_events: [],
      quota_reject_count: 0, conn_fails: 0, daily: {}, slots: {} };
  }
  const e = shareStats.links[label];
  // Tolerate entries persisted by older relay versions.
  if (!e.daily) e.daily = {};
  if (!e.slots) e.slots = {};
  if (!e.reject_events) e.reject_events = [];
  return e;
}
let beijingDayCache = { day: '', until: 0 };
function beijingDay(ts) {
  if (ts < beijingDayCache.until) return beijingDayCache.day;
  const d = new Date(ts + 8 * 3600 * 1000);
  const day = d.toISOString().slice(0, 10);
  beijingDayCache = { day, until: ts + (86400000 -
    ((ts + 8 * 3600 * 1000) % 86400000)) };
  return day;
}
function touchActive(e) {
  const now = Date.now();
  if (now - (e._activeMs || 0) < 5000) return;
  e._activeMs = now;
  e.last_active = beijingIso(now);
}
function slotEntry(e, lineId) {
  if (!e.slots[lineId]) {
    e.slots[lineId] = { conns: 0, fails: 0, up: 0, down: 0,
                        last_used: null };
  }
  return e.slots[lineId];
}
let statsEphemeralPriv = null;
function statsPrivKey() {
  if (CONFIG_TOKEN && CONFIG_TOKEN.length >= 8) {
    const seed = crypto.createHash('sha256')
      .update('share-stats-v1:' + CONFIG_TOKEN).digest();
    const der = Buffer.concat(
      [Buffer.from('302e020100300506032b656e04220420', 'hex'), seed]);
    return crypto.createPrivateKey(
      { key: der, format: 'der', type: 'pkcs8' });
  }
  // No CONFIG_TOKEN on this deployment (verified 2026-12-30): use a
  // per-boot ephemeral keypair. The owner side re-encrypts the token
  // to the new public key on its next register/sync (share_links.py
  // detects the pubkey change), and counters accumulated meanwhile
  // stay in memory and flush once the fresh ciphertext arrives via
  // the config fetch. Only a second restart before that sync could
  // lose the in-memory window.
  if (!statsEphemeralPriv) {
    statsEphemeralPriv = crypto.generateKeyPairSync('x25519').privateKey;
  }
  return statsEphemeralPriv;
}
function statsPubB64() {
  const priv = statsPrivKey();
  if (!priv) return null;
  return crypto.createPublicKey(priv)
    .export({ format: 'der', type: 'spki' }).subarray(-32).toString('base64');
}
function statsDecrypt(enc) {
  const priv = statsPrivKey();
  if (!priv || !enc) return null;
  const spki = Buffer.concat(
    [Buffer.from('302a300506032b656e032100', 'hex'),
     Buffer.from(enc.eph, 'base64')]);
  const ephPub = crypto.createPublicKey(
    { key: spki, format: 'der', type: 'spki' });
  const secret = crypto.diffieHellman(
    { privateKey: priv, publicKey: ephPub });
  const key = Buffer.from(crypto.hkdfSync(
    'sha256', secret, Buffer.alloc(0), 'share-stats-v1', 32));
  const d = crypto.createDecipheriv(
    'aes-256-gcm', key, Buffer.from(enc.iv, 'base64'));
  d.setAuthTag(Buffer.from(enc.tag, 'base64'));
  return Buffer.concat(
    [d.update(Buffer.from(enc.ct, 'base64')), d.final()]).toString('utf8');
}
function ghApi(method, path, body, cb) {
  const data = body ? JSON.stringify(body) : null;
  const req = https.request({
    host: 'api.github.com', path, method,
    headers: { 'User-Agent': 'relay-entry',
               'Authorization': 'Bearer ' + statsToken,
               'Accept': 'application/vnd.github+json',
               ...(data ? { 'Content-Type': 'application/json',
                            'Content-Length': Buffer.byteLength(data) }
                         : {}) },
  }, (res) => {
    const chunks = [];
    res.on('data', (d) => chunks.push(d));
    res.on('end', () => cb(null, res.statusCode,
                           Buffer.concat(chunks).toString('utf8')));
  });
  req.setTimeout(15000, () => req.destroy(new Error('timeout')));
  req.on('error', (e) => cb(e));
  if (data) req.write(data);
  req.end();
}
// Load persisted totals once, merging anything recorded meanwhile on
// top, so restarts/redeploys continue the same counters. Flushes are
// held until the base is loaded, never overwriting it with zeroes.
function statsEnsureLoaded() {
  if (statsLoaded || statsLoading || !statsCfg || !statsToken) return;
  statsLoading = true;
  ghApi('GET', '/gists/' + statsCfg.gist_id, null, (err, status, body) => {
    statsLoading = false;
    if (err || status !== 200) {
      console.error('share stats load failed', err ? err.message : status);
      return; // retried on next config fetch
    }
    try {
      const f = JSON.parse(body).files['share-stats.json'];
      const base = JSON.parse(f.content);
      for (const [label, b] of Object.entries(base.links || {})) {
        const e = statsEntry(label);
        e.pulls += Number(b.pulls) || 0;
        e.up += Number(b.up) || 0;
        e.down += Number(b.down) || 0;
        e.events = [...(Array.isArray(b.events) ? b.events : []),
                    ...e.events].slice(-STATS_EVENTS_CAP);
        if (b.last_pull && (!e.last_pull || b.last_pull > e.last_pull)) {
          e.last_pull = b.last_pull;
        }
        e.reject_count += Number(b.reject_count) || 0;
        e.quota_reject_count += Number(b.quota_reject_count) || 0;
        e.conn_fails += Number(b.conn_fails) || 0;
        e.reject_events = [...(Array.isArray(b.reject_events)
          ? b.reject_events : []), ...e.reject_events].slice(-50);
        if (b.last_reject && (!e.last_reject ||
            b.last_reject > e.last_reject)) e.last_reject = b.last_reject;
        if (b.last_active && (!e.last_active ||
            b.last_active > e.last_active)) e.last_active = b.last_active;
        if (b.first_pull && (!e.first_pull ||
            b.first_pull < e.first_pull)) e.first_pull = b.first_pull;
        for (const [day, v] of Object.entries(b.daily || {})) {
          const d = e.daily[day] || (e.daily[day] = { up: 0, down: 0 });
          d.up += Number(v.up) || 0; d.down += Number(v.down) || 0;
        }
        for (const [slot, v] of Object.entries(b.slots || {})) {
          const sl = slotEntry(e, slot);
          sl.conns += Number(v.conns) || 0;
          sl.fails += Number(v.fails) || 0;
          sl.up += Number(v.up) || 0; sl.down += Number(v.down) || 0;
          if (v.last_used && (!sl.last_used ||
              v.last_used > sl.last_used)) sl.last_used = v.last_used;
        }
      }
    } catch (e) {
      console.error('share stats parse failed', e.message);
      return;
    }
    statsLoaded = true;
    console.log('share stats loaded');
    if (statsDirty) statsScheduleFlush(5000);
  });
}
function statsFlush(cb) {
  if (!statsLoaded || !statsCfg || !statsToken || !statsDirty) {
    if (cb) cb();
    return;
  }
  statsDirty = false;
  lastStatsFlushAt = Date.now();
  const cutoff = beijingDay(Date.now() - 40 * 86400000);
  const links = {};
  for (const [label, e] of Object.entries(shareStats.links)) {
    for (const day of Object.keys(e.daily || {})) {
      if (day < cutoff) delete e.daily[day];
    }
    const { _activeMs, ...rest } = e;
    links[label] = rest;
  }
  const content = JSON.stringify(
    { updated_at: beijingIso(Date.now()), links }, null, 1);
  ghApi('PATCH', '/gists/' + statsCfg.gist_id,
        { files: { 'share-stats.json': { content } } },
        (err, status) => {
          if (err || status !== 200) {
            console.error('share stats flush failed',
                          err ? err.message : status);
            statsDirty = true; // retry on next schedule
            statsScheduleFlush(STATS_FLUSH_MIN_MS);
          }
          if (cb) cb();
        });
}
function statsScheduleFlush(delayMs) {
  if (statsFlushTimer) return;
  const wait = Math.max(delayMs || 10000,
                        lastStatsFlushAt + STATS_FLUSH_MIN_MS - Date.now(),
                        1000);
  statsFlushTimer = setTimeout(() => {
    statsFlushTimer = null;
    statsFlush();
  }, wait);
  if (statsFlushTimer.unref) statsFlushTimer.unref();
}
function statsMarkDirty() {
  statsDirty = true;
  statsEnsureLoaded();
  statsScheduleFlush(10000);
}
function recordSharePull(label) {
  if (!label) return;
  const e = statsEntry(label);
  const now = beijingIso(Date.now());
  e.pulls += 1;
  if (!e.first_pull) {
    // Seed from config-locked first import if the owner knows it;
    // otherwise this pull is the first import and starts the clock.
    e.first_pull = SHARE_LABEL_FIRST[label]
      ? beijingIso(SHARE_LABEL_FIRST[label] * 1000) : now;
  }
  e.last_pull = now;
  e.events.push(now);
  touchActive(e);
  if (e.events.length > STATS_EVENTS_CAP) {
    e.events = e.events.slice(-STATS_EVENTS_CAP);
  }
  statsMarkDirty();
}
function recordShareTraffic(lineId, up, down) {
  const m = /^(share[A-Za-z]+)\d+$/.exec(lineId || '');
  if (!m) return;
  const label = SHARE_PREFIX_LABEL[m[1]];
  if (!label) return;
  const e = statsEntry(label);
  e.up += up;
  e.down += down;
  const day = beijingDay(Date.now());
  const d = e.daily[day] || (e.daily[day] = { up: 0, down: 0 });
  d.up += up; d.down += down;
  const sl = slotEntry(e, lineId);
  sl.up += up; sl.down += down;
  touchActive(e);
  statsMarkDirty();
}
function recordShareConn(lineId, ok) {
  const label = shareLabelOf(lineId);
  if (!label) return;
  const e = statsEntry(label);
  const sl = slotEntry(e, lineId);
  if (ok) { sl.conns += 1; sl.last_used = beijingIso(Date.now()); }
  else { sl.fails += 1; e.conn_fails += 1; }
  touchActive(e);
  statsMarkDirty();
}
function recordShareReject(label) {
  if (!label) return;
  const e = statsEntry(label);
  const now = beijingIso(Date.now());
  e.reject_count += 1;
  e.last_reject = now;
  e.reject_events.push(now);
  if (e.reject_events.length > 50) {
    e.reject_events = e.reject_events.slice(-50);
  }
  statsMarkDirty();
}
function shareFirstPullEpoch(label) {
  if (!label) return null;
  // Config-locked first import wins: it is backfilled from stats by
  // the owner and must not be moved by a later relay restart whose
  // in-memory stats had not loaded yet when a pull arrived.
  if (SHARE_LABEL_FIRST[label]) return SHARE_LABEL_FIRST[label];
  const e = statsEntry(label);
  if (e.first_pull) {
    const t = Date.parse(e.first_pull);
    if (Number.isFinite(t)) return Math.floor(t / 1000);
  }
  return null;
}
function shareEffectiveExpiry(label, placeholder) {
  const first = shareFirstPullEpoch(label);
  if (!first) return placeholder; // estimate only, not enforced
  const days = SHARE_LABEL_VALIDITY[label] || 7;
  // Round to whole seconds: fractional validity (e.g. 5 minutes)
  // otherwise yields expire=....999998, which Clash cannot parse
  // as a unix timestamp and shows '-' instead of the expiry date.
  return Math.round(first + days * 86400);
}
function shareLinkExpired(label) {
  const first = shareFirstPullEpoch(label);
  if (!first) return false; // not imported yet: clock not started
  const days = SHARE_LABEL_VALIDITY[label] || 7;
  return Date.now() / 1000 >= first + days * 86400;
}
function shareQuotaExceeded(label) {
  if (!label) return false;
  const total = SHARE_LABEL_TOTAL[label];
  if (!total) return false;
  const e = statsEntry(label);
  return e.up + e.down >= total;
}
// Best-effort final flush so a redeploy/SIGTERM does not lose the
// last minute of counters; bounded so shutdown never hangs.
function statsFlushBeforeExit(done) {
  if (!statsDirty || !statsLoaded) return done();
  let called = false;
  const finish = () => { if (!called) { called = true; done(); } };
  setTimeout(finish, 3000);
  statsFlush(finish);
}
process.on('SIGTERM', () => statsFlushBeforeExit(() => process.exit(0)));

// Single-device limit for share links (2026-12-30, user-chosen
// default): per share label, only one source may hold active node
// connections at a time. Clash subscriptions carry no device ID, so
// "device" is approximated by the source of active connections: the
// same source may open many connections (client speed tests), a
// second source is rejected while the first still has active
// connections, and once the old source has no active connections a
// new source takes over immediately (IP changes on WiFi/mobile are
// not locked out). Only a hash of the source address is kept, in
// memory only, never persisted or logged. Subscription pulls are
// not limited; home/original slots are never limited.
const shareDevice = {}; // label -> {hash, conns}
function shareLabelOf(lineId) {
  const m = /^(share[A-Za-z]+)\d+$/.exec(lineId || '');
  return m ? (SHARE_PREFIX_LABEL[m[1]] || null) : null;
}
function sourceHash(req) {
  const xff = String(req.headers['x-forwarded-for'] || '')
    .split(',')[0].trim();
  const ip = xff || (req.socket && req.socket.remoteAddress) || '';
  return crypto.createHash('sha256').update(ip).digest('hex').slice(0, 16);
}
// Returns true if this connection may proceed (and registers it;
// caller must call shareDeviceRelease on close).
function shareDeviceAcquire(label, hash) {
  const cur = shareDevice[label];
  if (!cur || cur.conns <= 0 || cur.hash === hash) {
    shareDevice[label] = { hash, conns: (cur && cur.hash === hash
                                         ? cur.conns : 0) + 1 };
    const e = statsEntry(label);
    e.online_conns = shareDevice[label].conns;
    touchActive(e);
    statsMarkDirty();
    return true;
  }
  recordShareReject(label); // second device while first is active
  return false;
}
function shareDeviceRelease(label, hash) {
  const cur = shareDevice[label];
  if (cur && cur.hash === hash && cur.conns > 0) {
    cur.conns -= 1;
    const e = statsEntry(label);
    e.online_conns = cur.conns;
    touchActive(e);
    statsMarkDirty();
  }
}



function uuidBytes(u) {
  const hex = String(u).replace(/-/g, '');
  if (!/^[0-9a-f]{32}$/i.test(hex)) return null;
  return Buffer.from(hex, 'hex');
}

// --- self-heal watchdog -------------------------------------------------
// === DEGRADE-WATCHDOG-BEGIN ===
// Pure sliding-window degrade detector, clock injected via record(t,...)
// so staging tests can replay synthetic dial sequences deterministically.
// record returns 'severe' | 'degraded' | null. Refusals are never
// recorded by the caller (edge reachable = relay healthy).
function createDegradeWatchdog(o) {
  const events = []; // {t, ok, ms}, pruned to the longest window + margin
  const keepMs = Math.max(o.w1Ms, o.w2Ms) + 5 * 60 * 1000;
  function stats(t, winMs) {
    const from = t - winMs;
    let n = 0, ok = 0, slowOrFail = 0, oldest = Infinity;
    for (const e of events) {
      if (e.t < from) continue;
      n += 1;
      if (e.ok) ok += 1;
      if (!e.ok || e.ms >= o.slowMs) slowOrFail += 1;
      if (e.t < oldest) oldest = e.t;
    }
    return {
      n, ok,
      rate: n ? ok / n : 1,
      slowShare: n ? slowOrFail / n : 0,
      span: n ? t - oldest : 0,
    };
  }
  function evaluate(t) {
    const s1 = stats(t, o.w1Ms);
    if (s1.n >= o.w1Min && s1.rate <= o.w1Rate) return 'severe';
    const s2 = stats(t, o.w2Ms);
    if (s2.n >= o.w2Min && s2.span >= o.w2SpanMs &&
        s2.rate <= o.w2Rate && s2.slowShare >= o.slowShare) return 'degraded';
    return null;
  }
  function record(t, ok, ms) {
    events.push({ t, ok: !!ok, ms: Number.isFinite(ms) ? ms : 0 });
    const cutoff = t - keepMs;
    let drop = 0;
    while (drop < events.length && events[drop].t < cutoff) drop += 1;
    if (drop) events.splice(0, drop);
    if (events.length > 2000) events.splice(0, events.length - 2000);
    return evaluate(t);
  }
  return { record, evaluate, stats, _events: events };
}
// === DEGRADE-WATCHDOG-END ===

let consecutiveDialFailures = 0;
let selfHealExiting = false;
const degradeWd = SELFHEAL_DEGRADE ? createDegradeWatchdog({
  w1Ms: DEGRADE_W1_MS, w1Min: DEGRADE_W1_MIN, w1Rate: DEGRADE_W1_RATE,
  w2Ms: DEGRADE_W2_MS, w2Min: DEGRADE_W2_MIN, w2Rate: DEGRADE_W2_RATE,
  w2SpanMs: DEGRADE_W2_SPAN_MS, slowMs: DEGRADE_SLOW_MS, slowShare: DEGRADE_SLOW_SHARE,
}) : null;

function trySelfHeal(reason) {
  if (selfHealExiting) return;
  const uptimeMs = Date.now() - STARTED_AT;
  if (uptimeMs < SELFHEAL_MIN_UPTIME_MS) {
    console.error(`self-heal: ${reason} but uptime ${Math.round(uptimeMs / 1000)}s < gate ${Math.round(SELFHEAL_MIN_UPTIME_MS / 1000)}s, holding`);
    return;
  }
  selfHealExiting = true;
  console.error(`self-heal: ${reason}, exiting for platform restart`);
  // Give the log line a moment to flush, then exit nonzero so the
  // platform (Render/Hostly/supervisord) restarts the process.
  statsFlushBeforeExit(() => process.exit(1));
}

function recordDialOutcome(ok, ms) {
  if (!degradeWd || selfHealExiting) return;
  const verdict = degradeWd.record(Date.now(), ok, ms);
  if (verdict) trySelfHeal(`dial path ${verdict} (sliding-window trigger)`);
}

function noteDialSuccess(ms) {
  consecutiveDialFailures = 0;
  recordDialOutcome(true, ms);
}

function noteDialReachable() {
  // Upstream edge answered (even with a refusal): the relay itself is
  // healthy, the problem is exit-side. Restarting would not help.
  consecutiveDialFailures = 0;
}

function noteDialFailure(kind, ms) {
  consecutiveDialFailures += 1;
  console.error(`dial failure (${kind}), consecutive: ${consecutiveDialFailures}/${SELFHEAL_FAIL_THRESHOLD}`);
  recordDialOutcome(false, ms);
  if (consecutiveDialFailures >= SELFHEAL_FAIL_THRESHOLD) {
    trySelfHeal(`${consecutiveDialFailures} consecutive dial failures`);
  }
}

// --- config fetch -------------------------------------------------------
let fetchFailures = 0;
let fetchTimer = null;

function scheduleFetch(delayMs) {
  if (fetchTimer) clearTimeout(fetchTimer);
  fetchTimer = setTimeout(fetchConfig, delayMs);
}

function fetchFailed(reason) {
  // Keep serving the last good LINES; retry soon, then back off to
  // the regular 5-minute cycle (2026-12-11: a bare JSON.parse on a
  // non-200/redirect body left a fresh instance with zero lines).
  fetchFailures += 1;
  console.error('config fetch failed:', reason,
    `(consecutive failures: ${fetchFailures})`);
  scheduleFetch(fetchFailures < 3 ? 30 * 1000 : 5 * 60 * 1000);
}

function fetchConfig(url, redirectsLeft) {
  if (!CONFIG_URL) return;
  const target = url || (CONFIG_URL + (CONFIG_URL.includes('?') ? '&' : '?') + 'ts=' + Date.now()); // 2026-12-23: bust gist raw CDN cache (max-age=300)
  const hops = redirectsLeft === undefined ? 3 : redirectsLeft;
  const mod = target.startsWith('http://') ? http : https;
  let settled = false;
  const fail = (reason) => { if (!settled) { settled = true; fetchFailed(reason); } };
  const headers = { 'User-Agent': 'relay-entry' };
  if (CONFIG_TOKEN) {
    let targetHost = '';
    try { targetHost = new URL(target).host; } catch {}
    if (targetHost && targetHost === CONFIG_HOST) {
      headers['x-config-token'] = CONFIG_TOKEN;
    }
  }
  const req = mod.get(target, { headers }, (res) => {
    const status = res.statusCode || 0;
    if (status >= 300 && status < 400 && res.headers.location) {
      res.resume();
      if (hops <= 0) return fail(`too many redirects (last status ${status})`);
      let nextUrl;
      try { nextUrl = new URL(res.headers.location, target).href; }
      catch { return fail(`bad redirect location (status ${status})`); }
      settled = true;
      return fetchConfig(nextUrl, hops - 1);
    }
    let body = '';
    res.on('data', (d) => {
      body += d;
      if (body.length > 1024 * 1024) { req.destroy(); fail('config body too large'); }
    });
    res.on('end', () => {
      if (settled) return;
      if (status !== 200) {
        return fail(`status ${status} body: ${body.slice(0, 80)}`);
      }
      try {
        const cfg = JSON.parse(body);
        const next = {};
        for (const [id, l] of Object.entries(cfg.lines || {})) {
          const ub = uuidBytes(l.uuid);
          if (!ub || !l.path) continue;
          // Direct mode (2026-12-25, user-approved): line pins a fixed
          // target_host/target_port (a public free-node server). The
          // relay TCP-connects only to that configured target and
          // ignores the client-requested address, so it is not an
          // open proxy; uuid auth is unchanged. Direct lines skip
          // the warm pool and self-probe, and their dial outcomes
          // never feed the self-heal watchdog (free nodes die often;
          // they must not restart the home lines).
          const tPort = Number(l.target_port);
          if (l.mode === 'direct' && typeof l.target_host === 'string' &&
              l.target_host.length > 0 && l.target_host.length <= 255 &&
              Number.isInteger(tPort) && tPort >= 1 && tPort <= 65535) {
            next[l.path] = { uuidBuf: ub, id, mode: 'direct',
                             target_host: l.target_host, target_port: tPort };
          } else if (l.ur_host && l.ur_port) {
            next[l.path] = { uuidBuf: ub, ur_host: l.ur_host, ur_port: l.ur_port, id };
          }
        }
        if (Object.keys(next).length) {
          settled = true;
          LINES = next;
          // Share subscription endpoint entries (2026-12-30): token ->
          // {url, expires}. URL host is pinned to gist raw so the
          // endpoint can never be turned into a fetch proxy.
          const subs = {};
          const prefixLabel = {};
          const labelTotal = {};
          const labelFirst = {};
          const labelValidity = {};
          for (const [tok, s] of Object.entries(cfg.share_subs || {})) {
            try {
              const u = new URL(s.url);
              if (u.protocol === 'https:' &&
                  u.host === 'gist.githubusercontent.com' &&
                  /^[0-9a-f]{32,64}$/.test(tok) &&
                  Number.isFinite(Number(s.expires))) {
                const total = Number(s.total);
                const label = /^[a-z0-9_-]{1,32}$/.test(s.label || '')
                  ? s.label : null;
                const prefix = /^share[A-Za-z]{1,16}$/.test(s.prefix || '')
                  ? s.prefix : null;
                subs[tok] = { url: s.url, expires: Number(s.expires),
                  label, prefix,
                  name: typeof s.name === 'string' ? s.name : 'KulinAirport',
                  // Default share-subscription display (2026-12-30):
                  // expiry date shown, traffic total defaults to 100GB.
                  total: Number.isFinite(total) && total > 0 ? total : 107374182400 };
                if (label && prefix) prefixLabel[prefix] = label;
                if (label) labelTotal[label] = subs[tok].total;
                if (label && Number.isFinite(Number(s.first_pull)) &&
                    Number(s.first_pull) > 0) {
                  labelFirst[label] = Number(s.first_pull);
                }
                if (label && Number.isFinite(Number(s.validity_days)) &&
                    Number(s.validity_days) > 0) {
                  labelValidity[label] = Number(s.validity_days);
                }
              }
            } catch {}
          }
          SHARE_SUBS = subs;
          SHARE_PREFIX_LABEL = prefixLabel;
          SHARE_LABEL_TOTAL = labelTotal;
          SHARE_LABEL_FIRST = labelFirst;
          SHARE_LABEL_VALIDITY = labelValidity;
          const sc = cfg.share_stats;
          if (sc && /^[0-9a-f]{20,64}$/.test(sc.gist_id || '') && sc.enc) {
            if (!statsCfg || statsCfg.gist_id !== sc.gist_id ||
                JSON.stringify(statsCfg.enc) !== JSON.stringify(sc.enc)) {
              statsCfg = { gist_id: sc.gist_id, enc: sc.enc };
              statsLoaded = false;
              try { statsToken = statsDecrypt(sc.enc); }
              catch (e) {
                statsToken = null;
                console.error('share stats token decrypt failed');
              }
              statsEnsureLoaded();
            }
          }
          fetchFailures = 0;
          console.log('config loaded:', Object.keys(next).join(','));
          warmSyncPools();
          scheduleFetch(30 * 1000); // 2026-12-23: faster config rotation for screening
        } else {
          fail(`status ${status} but no usable lines, body: ${body.slice(0, 80)}`);
        }
      } catch (e) {
        fail(`parse error (status ${status}) body: ${body.slice(0, 80)}`);
      }
    });
  });
  req.setTimeout(15000, () => { req.destroy(); fail('request timeout'); });
  req.on('error', (e) => fail(`network error: ${e.message}`));
}
fetchConfig();

// Share subscription endpoint (2026-12-30, user-requested): serves a
// share link's YAML with a subscription-userinfo header so Clash
// Verge shows the expiry date like airport subscriptions. Content is
// fetched fresh from the share gist on every request, so patrol sync
// pushes show up immediately. Unknown/expired token -> 410; expiry
// also removes the entry slots, so cached subscriptions die too.
function serveShareSub(token, res) {
  const sub = SHARE_SUBS[token];
  if (!sub || shareLinkExpired(sub.label)) {
    res.writeHead(410, { 'Content-Type': 'text/plain; charset=utf-8' });
    res.end('expired');
    return;
  }
  const url = sub.url + (sub.url.includes('?') ? '&' : '?') + 'ts=' + Date.now();
  const up = https.get(url, { headers: { 'User-Agent': 'relay-entry' } }, (upRes) => {
    const chunks = [];
    let bodyLen = 0;
    upRes.on('data', (d) => {
      chunks.push(d);
      bodyLen += d.length;
      if (bodyLen > 1024 * 1024) up.destroy();
    });
    upRes.on('end', () => {
      if (upRes.statusCode !== 200) {
        res.writeHead(410, { 'Content-Type': 'text/plain; charset=utf-8' });
        res.end('expired');
        return;
      }
      recordSharePull(sub.label);
      // After recording, first import (if this was it) is locked, so
      // the header already shows the real expiry, not the estimate.
      const effExpires = shareEffectiveExpiry(sub.label, sub.expires);
      const st = sub.label ? statsEntry(sub.label)
                           : { up: 0, down: 0 };
      const subName = String(sub.name || 'KulinAirport').replace(/[^\w .\-]/g, '') || 'KulinAirport';
      res.writeHead(200, {
        'Content-Type': 'text/yaml; charset=utf-8',
        'Content-Disposition': `attachment; filename="${subName}.yaml"`,
        'Profile-Title': 'base64:' + Buffer.from(subName, 'utf8').toString('base64'),
        'Subscription-Userinfo':
          `upload=${st.up}; download=${st.down}; total=${sub.total || 107374182400}; expire=${effExpires}`,
        'Profile-Update-Interval': '3',
        'Cache-Control': 'no-store',
      });
      res.end(Buffer.concat(chunks));
    });
  });
  up.setTimeout(15000, () => up.destroy());
  up.on('error', () => {
    if (!res.headersSent) res.writeHead(502, { 'Content-Type': 'text/plain' });
    res.end('upstream error');
  });
}

const server = http.createServer((req, res) => {
  let pathname = '';
  try { pathname = new URL(req.url, 'http://x').pathname; } catch {}
  const m = pathname.match(/^\/sub\/([0-9a-f]{32,64})$/);
  if (m) { serveShareSub(m[1], res); return; }
  if (pathname === '/share-stats-pubkey') {
    const pub = statsPubB64();
    if (!pub) { res.writeHead(404); res.end(); return; }
    res.writeHead(200, { 'Content-Type': 'text/plain' });
    res.end(pub);
    return;
  }
  res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8' });
  res.end('<!doctype html><title>Notes</title><h1>Notes</h1><p>Personal notes service. Nothing to see here.</p><!-- relay-entry 2026-12-12 degrade+token+probe -->');
});

const wss = new WebSocketServer({ noServer: true });

// WS heartbeat: some hosts (Eurobase) kill connections idle >60s.
// Ping every 25s; terminate peers that miss a pong.
const heartbeat = setInterval(() => {
  wss.clients.forEach((ws) => {
    if (ws.isAlive === false) { ws.terminate(); return; }
    ws.isAlive = false;
    try { ws.ping(); } catch {}
  });
}, 25000);
wss.on('close', () => clearInterval(heartbeat));

server.on('upgrade', (req, socket, head) => {
  let pathname;
  try { pathname = new URL(req.url, 'http://x').pathname; } catch { socket.destroy(); return; }
  if (!LINES[pathname]) { socket.destroy(); return; }
  req._line = LINES[pathname];
  wss.handleUpgrade(req, socket, head, (ws) => wss.emit('connection', ws, req));
});

// --- warm pool ----------------------------------------------------------
// Pre-established TLS sockets to each line's UR edge, keyed by
// line id + host:port so a config rotation drops stale pools.
const warmPools = new Map(); // key -> [{sock, bornAt}]
const warmKey = (line) => `${line.id}|${line.ur_host}:${line.ur_port}`;

function warmEvict(key, entry) {
  const pool = warmPools.get(key);
  if (!pool) return;
  const i = pool.indexOf(entry);
  if (i !== -1) pool.splice(i, 1);
}

function warmRefill(line) {
  if (line.mode === 'direct') return;
  if (!WARM_POOL || WARM_POOL_SIZE === 0) return;
  const key = warmKey(line);
  let pool = warmPools.get(key);
  if (!pool) { pool = []; warmPools.set(key, pool); }
  while (pool.length < WARM_POOL_SIZE) {
    const entry = { sock: null, bornAt: Date.now() };
    pool.push(entry); // reserve the slot before connecting
    const sock = tls.connect({ host: line.ur_host, port: line.ur_port, servername: line.ur_host, autoSelectFamily: true, ALPNProtocols: ['http/1.1'] }, () => {
      entry.sock = sock;
      entry.bornAt = Date.now();
    });
    entry.sock = sock;
    sock.on('error', () => { warmEvict(key, entry); sock.destroy(); });
    sock.on('close', () => warmEvict(key, entry));
    // A warm socket that never finishes its handshake must not pin a slot.
    sock.setTimeout(15000, () => { warmEvict(key, entry); sock.destroy(); });
  }
}

function warmAcquire(line) {
  if (!WARM_POOL || WARM_POOL_SIZE === 0) return null;
  const key = warmKey(line);
  const pool = warmPools.get(key);
  if (!pool) { warmRefill(line); return null; }
  const now = Date.now();
  for (let i = pool.length - 1; i >= 0; i--) {
    const e = pool[i];
    const s = e.sock;
    if (!s || s.destroyed || s.readableEnded || now - e.bornAt > WARM_MAX_AGE_MS) {
      pool.splice(i, 1);
      if (s) s.destroy();
      continue;
    }
    if (s.connecting) continue; // handshake still in flight
    pool.splice(i, 1);
    s.removeAllListeners('error');
    s.removeAllListeners('close');
    s.setTimeout(0);
    warmRefill(line);
    return s;
  }
  warmRefill(line);
  return null;
}

// Drop pools whose line vanished or rotated, refill the rest.
function warmSyncPools() {
  if (!WARM_POOL) return;
  const live = new Set(Object.values(LINES)
    .filter((l) => l.mode !== 'direct').map(warmKey));
  for (const [key, pool] of warmPools) {
    if (!live.has(key)) {
      for (const e of pool) if (e.sock) e.sock.destroy();
      warmPools.delete(key);
    }
  }
  for (const line of Object.values(LINES)) warmRefill(line);
}
const warmSweeper = setInterval(warmSyncPools, 20000);
if (warmSweeper.unref) warmSweeper.unref();

// --- dialing ------------------------------------------------------------
// One dial attempt: TLS (warm socket if offered) + CONNECT. cb fires
// exactly once with (null, sock, rest) on success or (err) where
// err.kind is 'refused' | 'error' | 'close' | 'timeout'. cancel()
// destroys the attempt socket; a cancelled attempt never calls back.
function dialAttempt(line, host, port, cb) {
  let sock = warmAcquire(line);
  let done = false;
  let cancelled = false;
  const finish = (err, rest) => {
    if (done) return;
    done = true;
    if (err) { sock.destroy(); cb(err); return; }
    sock.removeAllListeners('data');
    cb(null, sock, rest);
  };
  const fail = (kind, msg) => { const e = new Error(msg); e.kind = kind; finish(e); };
  const sendConnect = () => {
    if (!cancelled && !done) {
      sock.write(`CONNECT ${host}:${port} HTTP/1.1\r\nHost: ${host}:${port}\r\nUser-Agent: Mozilla/5.0\r\nProxy-Connection: keep-alive\r\n\r\n`);
    }
  };
  if (sock) {
    sendConnect();
  } else {
    sock = tls.connect({ host: line.ur_host, port: line.ur_port, servername: line.ur_host, autoSelectFamily: true, ALPNProtocols: ['http/1.1'] }, sendConnect);
  }
  let resp = Buffer.alloc(0);
  sock.on('data', (d) => {
    if (done || cancelled) return;
    resp = Buffer.concat([resp, d]);
    const idx = resp.indexOf('\r\n\r\n');
    if (idx === -1) { if (resp.length > 8192) fail('error', 'bad proxy resp'); return; }
    const head = resp.subarray(0, idx).toString('latin1');
    if (!/^HTTP\/1\.[01] 200/.test(head)) {
      console.log('proxy refused:', head.split('\r\n')[0]);
      fail('refused', 'proxy refused');
      return;
    }
    finish(null, resp.subarray(idx + 4));
  });
  sock.on('error', (e) => { if (!done && !cancelled) { console.log('dial error:', e.message); fail('error', e.message); } });
  sock.on('close', () => { if (!done && !cancelled) { console.log('dial closed before CONNECT response from', line.ur_host); fail('close', 'proxy closed'); } });
  sock.setTimeout(DIAL_TIMEOUT_MS, () => { if (!done && !cancelled) { console.log('dial timeout to', line.ur_host); fail('timeout', 'proxy timeout'); } });
  return {
    cancel() {
      if (done) return;
      cancelled = true;
      done = true;
      sock.destroy();
    },
  };
}

// Logical dial: hedged attempts staggered by DIAL_HEDGE_MS, first
// success wins. Self-heal accounting is per logical dial: success
// resets, any refusal (edge reachable) resets without counting, and
// only an all-attempts failure counts once toward the threshold.
const lastRealDialAt = new Map(); // line.id -> ms, real (non-probe) dials only

function dialViaProxy(line, host, port, cb, isProbe) {
  const dialT0 = Date.now();
  const maxAttempts = DIAL_RACE ? DIAL_RACE_MAX : 1;
  const attempts = [];
  let launched = 0;
  let settled = 0;
  let reachable = false;
  let lastKind = 'error';
  let finished = false;
  let hedgeTimer = null;

  const finishAll = (err, sock, rest) => {
    if (finished) return;
    finished = true;
    if (hedgeTimer) clearTimeout(hedgeTimer);
    for (const a of attempts) a.cancel();
    if (!isProbe) lastRealDialAt.set(line.id, Date.now());
    if (!err) {
      noteDialSuccess(Date.now() - dialT0);
      cb(null, sock, rest);
      return;
    }
    if (reachable) noteDialReachable();
    else noteDialFailure(lastKind, Date.now() - dialT0);
    cb(err);
  };

  const launch = () => {
    if (finished || launched >= maxAttempts) return;
    launched += 1;
    const attempt = dialAttempt(line, host, port, (err, sock, rest) => {
      settled += 1;
      if (finished) { if (sock) sock.destroy(); return; }
      if (!err) { finishAll(null, sock, rest); return; }
      if (err.kind === 'refused') reachable = true;
      else lastKind = err.kind || 'error';
      if (settled >= maxAttempts) {
        const e = new Error(reachable ? 'proxy refused' : 'proxy dial failed');
        e.kind = reachable ? 'refused' : lastKind;
        finishAll(e);
      } else if (launched < maxAttempts) {
        // A failed attempt frees its slot immediately; the stagger
        // only paces attempts while earlier ones are still pending.
        if (hedgeTimer) clearTimeout(hedgeTimer);
        launch();
      }
    });
    attempts.push(attempt);
    if (launched < maxAttempts) {
      hedgeTimer = setTimeout(launch, DIAL_HEDGE_MS);
    }
  };
  launch();
}

// Direct dial: plain TCP to the line's configured target only.
// No self-heal accounting, no warm pool, no hedging: a dead free
// node fails its own connection and nothing else.
function dialDirect(line, cb) {
  const sock = net.connect({ host: line.target_host, port: line.target_port,
                             autoSelectFamily: true });
  let done = false;
  const finish = (err) => {
    if (done) return;
    done = true;
    sock.setTimeout(0);
    if (err) { sock.destroy(); cb(err); return; }
    cb(null, sock, null);
  };
  sock.setTimeout(15000, () => finish(new Error('direct dial timeout')));
  sock.once('connect', () => finish(null));
  sock.once('error', (e) => finish(e));
}

wss.on('connection', (ws, req) => {
  ws.isAlive = true;
  ws.on('pong', () => { ws.isAlive = true; });
  const line = req._line;
  const devLabel = shareLabelOf(line.id);
  const devHash = devLabel ? sourceHash(req) : null;
  if (devLabel && shareLinkExpired(devLabel)) {
    try { ws.close(); } catch {}
    return;
  }
  if (devLabel && shareQuotaExceeded(devLabel)) {
    const e = statsEntry(devLabel);
    e.quota_reject_count += 1;
    statsMarkDirty();
    try { ws.close(); } catch {}
    return;
  }
  if (devLabel && !shareDeviceAcquire(devLabel, devHash)) {
    try { ws.close(); } catch {}
    return;
  }
  let devReleased = false;
  const devRelease = () => {
    if (devLabel && !devReleased) {
      devReleased = true;
      shareDeviceRelease(devLabel, devHash);
    }
  };
  ws.on('close', devRelease);
  ws.on('error', devRelease);
  let buf = Buffer.alloc(0);
  let remote = null;
  let headerDone = false;
  const pendingChunks = []; // 2026-12-23: payload arriving during dial was dropped
  let resumeTimer = null;

  function fail() { try { ws.close(); } catch {} if (remote) remote.destroy(); }

  ws.on('message', (data) => {
    const chunk = Buffer.isBuffer(data) ? data : Buffer.from(data);
    if (headerDone) {
      recordShareTraffic(line.id, chunk.length, 0);
      if (devLabel && shareQuotaExceeded(devLabel)) return fail();
      if (!remote) { pendingChunks.push(chunk); return; }
      if (remote.writable) {
        if (!remote.write(chunk) && ws._socket) {
          // Upstream is slower than the client: pause reads until drain.
          try { ws._socket.pause(); } catch {}
          remote.once('drain', () => { try { ws._socket.resume(); } catch {} });
        }
      }
      return;
    }
    buf = Buffer.concat([buf, chunk]);
    if (buf.length > 65536) return fail(); // header never completes: drop
    if (buf.length < 18) return;
    if (buf[0] !== 0) return fail();
    if (!buf.subarray(1, 17).equals(line.uuidBuf)) return fail();
    const addonLen = buf[17];
    const base = 18 + addonLen;
    if (buf.length < base + 4) return;
    const cmd = buf[base];
    if (cmd !== 1) return fail(); // TCP only
    const port = buf.readUInt16BE(base + 1);
    const addrType = buf[base + 3];
    let host, headerEnd;
    if (addrType === 1) {
      if (buf.length < base + 8) return;
      host = [...buf.subarray(base + 4, base + 8)].join('.');
      headerEnd = base + 8;
    } else if (addrType === 2) {
      if (buf.length < base + 5) return;
      const len = buf[base + 4];
      if (buf.length < base + 5 + len) return;
      host = buf.subarray(base + 5, base + 5 + len).toString('utf8');
      headerEnd = base + 5 + len;
    } else if (addrType === 3) {
      if (buf.length < base + 20) return;
      const parts = [];
      for (let i = 0; i < 8; i++) parts.push(buf.readUInt16BE(base + 4 + i * 2).toString(16));
      host = parts.join(':');
      headerEnd = base + 20;
    } else return fail();

    headerDone = true;
    const rest = buf.subarray(headerEnd);
    console.log('vless conn', line.id, '->',
      line.mode === 'direct' ? line.target_host + ':' + line.target_port + ' (direct)' : host + ':' + port);
    const dial = line.mode === 'direct'
      ? (cb) => dialDirect(line, cb)
      : (cb) => dialViaProxy(line, host, port, cb);
    dial((err, sock, proxyRest) => {
      recordShareConn(line.id, !err);
      if (err) return fail();
      console.log('dial ok', line.id);
      remote = sock;
      remote.setTimeout(0);
      ws.send(Buffer.from([0, 0]));
      if (proxyRest && proxyRest.length) {
        recordShareTraffic(line.id, 0, proxyRest.length);
        if (ws.readyState === ws.OPEN) ws.send(proxyRest);
      }
      recordShareTraffic(line.id,
        rest.length + pendingChunks.reduce((a, c) => a + c.length, 0), 0);
      if (rest.length) remote.write(rest);
      for (const pc of pendingChunks) remote.write(pc);
      pendingChunks.length = 0;
      remote.on('data', (d) => {
        if (ws.readyState !== ws.OPEN) return;
        recordShareTraffic(line.id, 0, d.length);
        if (devLabel && shareQuotaExceeded(devLabel)) return fail();
        ws.send(d);
        if (ws.bufferedAmount > 1024 * 1024) {
          // Client is slower than upstream: pause until it catches up.
          remote.pause();
          if (!resumeTimer) {
            resumeTimer = setInterval(() => {
              if (ws.readyState !== ws.OPEN || ws.bufferedAmount < 256 * 1024) {
                clearInterval(resumeTimer);
                resumeTimer = null;
                if (remote && !remote.destroyed) remote.resume();
              }
            }, 200);
          }
        }
      });
      remote.on('error', fail);
      remote.on('close', () => { try { ws.close(); } catch {} });
    });
  });

  ws.on('close', () => { if (resumeTimer) clearInterval(resumeTimer); if (remote) remote.destroy(); });
  ws.on('error', fail);
});

// --- idle self-probe ----------------------------------------------------
// Synthetic dials through the exact production path (dialViaProxy:
// same hedged attempts, same timing, same watchdog accounting via
// noteDial*). A probe success destroys its socket immediately; no
// user-visible traffic is produced and the VLESS path is untouched.
// Purpose: when subscription routing bypasses this relay, real dials
// dry up and the degrade watchdog starves below its sample thresholds
// (Hostly 2026-12-12: chain 0/3 for rounds, window never reached
// >=15 dials). Probes guarantee the window always has samples.
const probeInFlight = new Set();
function selfProbeOnce() {
  if (selfHealExiting || SELFPROBE_MS === 0) return;
  const lines = Object.values(LINES);
  if (!lines.length) return;
  const sep = SELFPROBE_TARGET.lastIndexOf(':');
  const host = SELFPROBE_TARGET.slice(0, sep);
  const port = Number(SELFPROBE_TARGET.slice(sep + 1)) || 443;
  for (const line of lines) {
    if (line.mode === 'direct') continue;
    if (probeInFlight.has(line.id)) continue;
    // Idle gate: real traffic already feeds the watchdog; probes only
    // fill sample gaps on lines with no recent real dial.
    const lastReal = lastRealDialAt.get(line.id) || 0;
    if (Date.now() - lastReal < SELFPROBE_MS) continue;
    probeInFlight.add(line.id);
    const t0 = Date.now();
    dialViaProxy(line, host, port, (err, sock) => {
      probeInFlight.delete(line.id);
      if (!err && sock) {
        console.log(`selfprobe ok ${line.id} ${Date.now() - t0}ms`);
        sock.destroy();
      } else {
        console.log(`selfprobe fail ${line.id} kind=${err && err.kind} ${Date.now() - t0}ms`);
      }
    }, true);
  }
}
if (SELFPROBE_MS > 0) {
  const probeTimer = setInterval(selfProbeOnce, SELFPROBE_MS);
  if (probeTimer.unref) probeTimer.unref();
  // First probe shortly after boot so the window starts filling
  // before the uptime gate opens.
  setTimeout(selfProbeOnce, Math.min(SELFPROBE_MS, 5000));
}

server.listen(PORT, '0.0.0.0', () => console.log('listening on', PORT));

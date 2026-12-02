const express = require("express");
const mongoose = require("mongoose");
const QRCode = require("qrcode");
const {
  default: makeWASocket,
  DisconnectReason,
  fetchLatestBaileysVersion,
  initAuthCreds,
  BufferJSON,
  proto,
} = require("@whiskeysockets/baileys");
const qrcode = require("qrcode-terminal");
const axios = require("axios");
const pino = require("pino");

let latestQR = null;

// ─── Process-level safety net ──────────────────────────────────────────────────
// Without these, a single stray error anywhere (a bad API response, a Mongo
// blip, etc.) can crash the whole Node process. Since the reminder cron lives
// in this same process, a crash = missed reminders until something restarts it.
process.on("unhandledRejection", (reason) => {
  console.error("⚠️ Unhandled Rejection:", reason);
});
process.on("uncaughtException", (err) => {
  console.error("⚠️ Uncaught Exception:", err);
});

// ─── MongoDB ───────────────────────────────────────────────────────────────────
mongoose
  .connect(process.env.MONGODB_URI)
  .then(() => console.log("✅ MongoDB Connected"))
  .catch((err) => { console.error("❌ MongoDB Error:", err.message); process.exit(1); });

const AuthState = mongoose.model("AuthState",
  new mongoose.Schema({ _id: String, data: mongoose.Schema.Types.Mixed }));

const CFData = mongoose.model("CFData",
  new mongoose.Schema({
    chatId: { type: String, required: true, unique: true },
    members: { type: mongoose.Schema.Types.Mixed, default: {} },
    lastContestAnnounced: { type: String, default: "0" }, // legacy, no longer written to — kept so old docs don't break
    lastRatingAnnounced: { type: String, default: "0" },  // legacy, no longer written to — kept so old docs don't break
    announcedContestKeys: { type: [String], default: [] }, // every contest/pair-cluster ID already announced — never re-announced, never skipped forever
    reminders: { type: mongoose.Schema.Types.Mixed, default: {} },
  }));

// Controls which groups the bot is allowed to reply in. A group starts
// "pending" the first time anyone sends a `//` command in it, the owner
// gets DM'd about it, and the bot stays silent until status becomes
// "allowed" (every command works) or "blocked" (stays silent forever,
// no repeat notifications).
const GroupAccess = mongoose.model("GroupAccess",
  new mongoose.Schema({
    chatId: { type: String, required: true, unique: true },
    groupName: { type: String, default: "" },
    status: { type: String, enum: ["pending", "allowed", "blocked"], default: "pending" },
    requestedBy: { type: String, default: "" },
    notifiedOwner: { type: Boolean, default: false },
    createdAt: { type: Date, default: Date.now },
  }));

// One document per CF handle (not per group) — the same handle can be
// registered in multiple groups and we never want to fetch/store its
// submissions twice. `// delta7` reads only from this collection.
const SolveHistory = mongoose.model("SolveHistory",
  new mongoose.Schema({
    handle: { type: String, required: true, unique: true },
    solves: {
      type: [{
        key: String,        // `${contestId}-${index}`, same dedupe key getDelta7 uses
        rating: Number,
        points: Number,
        solvedAt: Number,   // submission's real creationTimeSeconds, not discovery time
      }],
      default: [],
    },
    totalSolved: { type: Number, default: 0 }, // lifetime counter — never decrements
    lastSynced: { type: Date, default: null },
    monthKey: { type: String, default: "" },   // IST calendar month, e.g. "2026-09"
    monthSolved: { type: Number, default: 0 }, // unique problems first-solved this IST month
    monthPoints: { type: Number, default: 0 }, // points from those problems
    rating: { type: Number, default: null }, // last KNOWN current CF rating — null = never synced yet (baseline not established)
    // ── Stored profile data, read by `// info` (no live CF calls needed) ──
    rank: { type: String, default: null },        // current CF rank, as CF returns it (lowercase)
    maxRating: { type: Number, default: null },
    maxRank: { type: String, default: null },
    contests: { type: Number, default: null },    // number of rated contests
    ratingCounts: { type: mongoose.Schema.Types.Mixed, default: null }, // { "800": 40, "900": 25, ... } unique solved per exact problem rating
    unratedSolved: { type: Number, default: 0 },  // solved problems that have no rating on CF
    maxStreak: { type: Number, default: null },   // longest daily-solve streak (IST days)
    currentStreak: { type: Number, default: null }, // streak as of the last sync — always read via effectiveCurrentStreak()
    lastAcDay: { type: String, default: null },   // most recent IST day (YYYY-MM-DD) with an accepted solve
    infoSyncedAt: { type: Date, default: null },  // when the profile fields above were last refreshed
    // ── Incremental-sync bookkeeping ──
    solvedKeys: { type: [String], default: [] },  // every problem ever solved ("contestId-index") — used to ignore repeats
    lastSubId: { type: Number, default: null },   // checkpoint: highest finished submission id already applied (null = needs a full sync)
    lastFullSyncAt: { type: Date, default: null },// last time the whole 10k-submission history was re-downloaded
  }));

// ─── MongoDB Auth State ────────────────────────────────────────────────────────
async function useMongoAuthState() {
  const writeData = async (key, data) => {
    await AuthState.findByIdAndUpdate(key,
      { data: JSON.parse(JSON.stringify(data, BufferJSON.replacer)) },
      { upsert: true });
  };
  const readData = async (key) => {
    const item = await AuthState.findById(key).lean();
    if (!item?.data) return null;
    return JSON.parse(JSON.stringify(item.data), BufferJSON.reviver);
  };
  const removeData = async (key) => { await AuthState.findByIdAndDelete(key); };
  const creds = (await readData("creds")) || initAuthCreds();
  return {
    state: {
      creds,
      keys: {
        get: async (type, ids) => {
          const data = {};
          await Promise.all(ids.map(async (id) => {
            let value = await readData(`${type}-${id}`);
            if (type === "app-state-sync-key" && value)
              value = proto.Message.AppStateSyncKeyData.fromObject(value);
            data[id] = value;
          }));
          return data;
        },
        set: async (data) => {
          const tasks = [];
          for (const category of Object.keys(data))
            for (const id of Object.keys(data[category])) {
              const value = data[category][id];
              tasks.push(value ? writeData(`${category}-${id}`, value) : removeData(`${category}-${id}`));
            }
          await Promise.all(tasks);
        },
      },
    },
    saveCreds: () => writeData("creds", creds),
  };
}

// ─── Group Data ────────────────────────────────────────────────────────────────
async function getGroupData(chatId) {
  const group = await CFData.findOne({ chatId }).lean();
  if (!group) return { members: {}, lastContestAnnounced: 0, lastRatingAnnounced: 0, announcedContestKeys: [], reminders: {} };
  return {
    members: group.members || {},
    lastContestAnnounced: group.lastContestAnnounced || 0,
    lastRatingAnnounced: group.lastRatingAnnounced || 0,
    announcedContestKeys: group.announcedContestKeys || [],
    reminders: group.reminders || {},
  };
}

async function saveGroupData(chatId, groupData) {
  await CFData.findOneAndUpdate({ chatId },
    { $set: {
      members: groupData.members,
      lastContestAnnounced: groupData.lastContestAnnounced,
      lastRatingAnnounced: groupData.lastRatingAnnounced || 0,
      announcedContestKeys: groupData.announcedContestKeys || [],
      reminders: groupData.reminders || {},
    }},
    { upsert: true });
}

function getAllHandles(groupData) {
  const all = [];
  for (const handles of Object.values(groupData?.members || {}))
    for (const h of handles)
      if (!all.includes(h)) all.push(h);
  return all;
}

// ─── Group Access Control ───────────────────────────────────────────────────
// Access is managed 100% through MongoDB now (the "groupaccesses" collection)
// — no WhatsApp DMs, no owner commands. Just edit `status` to "allowed" or
// "blocked" for a chatId directly in Mongo.

// In-memory set of allowed group chatIds, kept in sync with Mongo so every
// incoming message only needs a Set lookup, not a DB round-trip.
let allowedGroupsCache = new Set();

async function loadAllowedGroups() {
  const docs = await GroupAccess.find({ status: "allowed" }).lean();
  allowedGroupsCache = new Set(docs.map((d) => d.chatId));
  console.log(`✅ Loaded ${allowedGroupsCache.size} allowed group(s)`);
}

function isGroupAllowed(chatId) {
  return allowedGroupsCache.has(chatId);
}

// Called the first time an unapproved group sends a `//` command. Creates/
// updates its pending record and DMs the owner exactly once per pending
// group (won't re-notify on every subsequent message while still pending).
async function handleUnapprovedGroup(sock, chatId, senderId) {
  try {
    const existing = await GroupAccess.findOne({ chatId }).lean();
    // FIX: if you just flipped this group to "allowed" in MongoDB but the 2-minute cache refresh
    // hasn't run yet, a command used to land here and OVERWRITE "allowed" back to "pending".
    // Now we trust MongoDB: update the cache immediately and let the command through.
    if (existing?.status === "allowed") {
      allowedGroupsCache.add(chatId);
      return "allowed";
    }
    if (existing?.status === "blocked") return "blocked";   // explicitly blocked — stay silent
    if (existing?.status === "pending") return "pending";   // already pending — don't spam-write on every message

    let groupName = "Unknown Group";
    try {
      const meta = await sock.groupMetadata(chatId);
      groupName = meta?.subject || groupName;
    } catch (e) { /* metadata fetch failed — fall back to "Unknown Group" */ }

    // No WhatsApp DM anymore — access is managed purely through MongoDB.
    // This just creates/updates the "pending" record so you can find it
    // in the `groupaccesses` collection and flip `status` to "allowed" or
    // "blocked" yourself.
    await GroupAccess.findOneAndUpdate(
      { chatId },
      { $set: { groupName, status: "pending", requestedBy: senderId, notifiedOwner: true } },
      { upsert: true }
    );
    console.log(`📩 New pending group access request: "${groupName}" (${chatId}). Set status in MongoDB "groupaccesses" collection.`);
    return "pending";
  } catch (e) {
    console.error("handleUnapprovedGroup error:", e.message);
    return "error";
  }
}

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

// ─── Command logging helpers (visible in Render logs) ─────────────────────────
const groupNameCache = new Map();
async function getGroupNameCached(sock, chatId) {
  if (groupNameCache.has(chatId)) return groupNameCache.get(chatId);
  try {
    const meta = await sock.groupMetadata(chatId);
    const name = meta?.subject || chatId;
    groupNameCache.set(chatId, name);
    return name;
  } catch {
    return chatId; // metadata failed — fall back to raw id (not cached, so it retries next time)
  }
}
// Disappearing-message groups, view-once and document-caption messages arrive WRAPPED
// (msg.message.ephemeralMessage.message...). Unwrap so commands there are not missed.
function unwrapMessage(m) {
  let cur = m;
  for (let i = 0; i < 5 && cur; i++) {
    const inner =
      cur.ephemeralMessage?.message ||
      cur.viewOnceMessage?.message ||
      cur.viewOnceMessageV2?.message ||
      cur.documentWithCaptionMessage?.message;
    if (!inner) break;
    cur = inner;
  }
  return cur || {};
}
function extractText(m) {
  const u = unwrapMessage(m);
  return (u.conversation || u.extendedTextMessage?.text || "").trim();
}
const handledMsgIds = new Set(); // message ids already processed — prevents double replies
const CATCHUP_MAX_AGE_SEC = 5 * 60; // answer commands that were queued while the bot was offline, if <= 5 min old
const msgTimestampSec = (m) => {
  const t = m?.messageTimestamp;
  return t && typeof t === "object" && t.toNumber ? t.toNumber() : Number(t);
};
let msgsSeen = 0; // messages received since last heartbeat (proves the socket is alive)
const shortId = (jid) => String(jid || "unknown").split("@")[0];
const istNow = () => new Date().toLocaleString("en-IN", { timeZone: "Asia/Kolkata", hour12: false });

// ─── Codeforces Rate Limiter + 429 Auto-Retry ────────────────────────────────
let lastCFRequestAt = 0;
const CF_MIN_GAP_MS = 350;

axios.interceptors.request.use(async (config) => {
  if (config.url && config.url.includes("codeforces.com")) {
    const wait = lastCFRequestAt + CF_MIN_GAP_MS - Date.now();
    if (wait > 0) await sleep(wait);
    lastCFRequestAt = Date.now();
  }
  return config;
});

axios.interceptors.response.use(
  (res) => res,
  async (error) => {
    const config = error.config;
    const isCF = config?.url?.includes("codeforces.com");
    const is429 = error.response?.status === 429;
    if (isCF && is429) {
      config.__cfRetryCount = (config.__cfRetryCount || 0) + 1;
      if (config.__cfRetryCount <= 3) {
        const delay = [2000, 4000, 8000][config.__cfRetryCount - 1];
        console.log(`⏳ CF 429 rate-limited — retry ${config.__cfRetryCount}/3 in ${delay / 1000}s: ${config.url}`);
        await sleep(delay);
        return axios(config);
      }
    }
    return Promise.reject(error);
  }
);

// ─── Rank order for promotion detection ──────────────────────────────────────
const RANK_ORDER = [
  "Unrated", "Newbie", "Pupil", "Specialist",
  "Expert", "Candidate Master", "Master",
  "International Master", "Grandmaster",
  "International Grandmaster", "Legendary Grandmaster"
];

function getRankIndex(rank) {
  const idx = RANK_ORDER.indexOf(rank);
  return idx === -1 ? 0 : idx;
}

// ─── Rating → Points Mapping ──────────────────────────────────────────────────
const RATING_TO_POINTS = {
  800: 10,  900: 12,  1000: 14, 1100: 16, 1200: 18,
  1300: 21, 1400: 25, 1500: 29,
  1600: 33, 1700: 39, 1800: 45,
  1900: 52, 2000: 60, 2100: 70,
  2200: 81, 2300: 95, 2400: 110,
  2500: 128, 2600: 149, 2700: 173,
  2800: 201, 2900: 233, 3000: 271,
};

function calculatePointsForRating(rating) {
  if (!rating) return 17;
  const rounded = Math.min(3000, Math.max(800, Math.round(rating / 100) * 100));
  return RATING_TO_POINTS[rounded] || 17;
}

function getRankFromRating(rating) {
  if (rating === undefined || rating === null) return "Unrated";
  if (rating >= 3000) return "Legendary Grandmaster";
  if (rating >= 2600) return "International Grandmaster";
  if (rating >= 2400) return "Grandmaster";
  if (rating >= 2300) return "International Master";
  if (rating >= 2100) return "Master";
  if (rating >= 1900) return "Candidate Master";
  if (rating >= 1600) return "Expert";
  if (rating >= 1400) return "Specialist";
  if (rating >= 1200) return "Pupil";
  return "Newbie";
}

// ─── Codeforces API ───────────────────────────────────────────────────────────
async function getCFUser(handle) {
  try {
    const res = await axios.get(`https://codeforces.com/api/user.info?handles=${handle}`, { timeout: 8000 });
    const u = res.data.result[0];
    return { handle: u.handle, rating: u.rating ?? null, maxRating: u.maxRating ?? null, rank: u.rank ?? "newbie", maxRank: u.maxRank ?? "newbie" };
  } catch { return null; }
}

async function getCFUsers(handles) {
  if (!handles.length) return [];
  try {
    const res = await axios.get(`https://codeforces.com/api/user.info?handles=${handles.join(";")}`, { timeout: 10000 });
    return res.data.result.map((u) => ({ handle: u.handle, rating: u.rating ?? null, maxRating: u.maxRating ?? null, rank: u.rank ?? "newbie", maxRank: u.maxRank ?? "newbie" }));
  } catch { return []; }
}

// ─── Problem Suggestion ────────────────────────────────────────────────────────
// The full CF problemset is large (~10k problems) but barely changes, so it's
// cached in memory for an hour instead of re-fetched on every `// suggest`.
let problemSetCache = { data: null, fetchedAt: 0 };
const PROBLEMSET_CACHE_TTL = 60 * 60 * 1000; // 1 hour

async function getCFProblemSet() {
  const now = Date.now();
  if (problemSetCache.data && now - problemSetCache.fetchedAt < PROBLEMSET_CACHE_TTL) {
    return problemSetCache.data;
  }
  try {
    const res = await axios.get("https://codeforces.com/api/problemset.problems", { timeout: 15000 });
    if (res.data?.status !== "OK") return problemSetCache.data || [];
    const problems = res.data.result?.problems || [];
    problemSetCache = { data: problems, fetchedAt: now };
    return problems;
  } catch (e) {
    console.error("Error fetching CF problemset:", e.message);
    return problemSetCache.data || []; // serve stale cache rather than nothing, if we have one
  }
}

// A handful of contests (old Technocup/educational rounds aimed at a
// Russian-speaking audience) were never translated, so CF's API returns
// their name in Cyrillic instead of English. Exclude those from suggestions.
function hasNonEnglishName(name) {
  return /[\u0400-\u04FF]/.test(name || ""); // Cyrillic Unicode block
}

// Picks a random problem at the exact requested rating. If none exist at that
// exact rating, falls back to the closest available rating within ±200 so the
// command still returns something useful instead of a flat "not found".
async function getRandomProblemByRating(rating) {
  const problems = await getCFProblemSet();
  const rated = problems.filter((p) => p.rating && p.contestId && p.index && !hasNonEnglishName(p.name));
  if (!rated.length) return null;

  let pool = rated.filter((p) => p.rating === rating);
  if (!pool.length) {
    const withDiff = rated
      .map((p) => ({ p, diff: Math.abs(p.rating - rating) }))
      .filter((x) => x.diff <= 200)
      .sort((a, b) => a.diff - b.diff);
    if (!withDiff.length) return null;
    const closestDiff = withDiff[0].diff;
    pool = withDiff.filter((x) => x.diff === closestDiff).map((x) => x.p);
  }

  return pool[Math.floor(Math.random() * pool.length)];
}

// ─── Streak ──────────────────────────────────────────────────────────────────
function toISTDateStr(unixSeconds) {
  const IST_OFFSET_MS = 5.5 * 60 * 60 * 1000;
  const d = new Date(unixSeconds * 1000 + IST_OFFSET_MS);
  return d.toISOString().slice(0, 10);
}

// Pure streak calculation from a raw user.status submission list.
// Shared by `// streak` (live), the background sync, and the live `// info` path.
function computeStreakFromSubs(subs) {
  const acDays = new Set();
  for (const s of subs) {
    if (s.verdict === "OK")
      acDays.add(toISTDateStr(s.creationTimeSeconds));
  }
  if (acDays.size === 0) return { current: 0, max: 0, lastAcDay: null };
  const sortedAsc = [...acDays].sort();
  let maxS = 1, curS = 1;
  for (let i = 1; i < sortedAsc.length; i++) {
    const prev = new Date(sortedAsc[i - 1] + "T00:00:00Z");
    const curr = new Date(sortedAsc[i] + "T00:00:00Z");
    const diffDays = Math.round((curr - prev) / 86400000);
    if (diffDays === 1) { curS++; maxS = Math.max(maxS, curS); }
    else if (diffDays > 1) curS = 1;
  }
  const nowIST = toISTDateStr(Math.floor(Date.now() / 1000));
  let current = 0;
  let cursor = new Date(nowIST + "T00:00:00Z");
  if (!acDays.has(nowIST)) {
    cursor = new Date(cursor.getTime() - 86400000);
  }
  while (true) {
    const dStr = cursor.toISOString().slice(0, 10);
    if (acDays.has(dStr)) {
      current++;
      cursor = new Date(cursor.getTime() - 86400000);
    } else {
      break;
    }
  }
  return { current, max: maxS, lastAcDay: sortedAsc[sortedAsc.length - 1] };
}

// A stored streak goes stale as days pass, so it's only valid while the last
// solve was today or yesterday (IST) — same rule the live calculation uses.
function effectiveCurrentStreak(stored, lastAcDay) {
  if (stored == null || !lastAcDay) return 0;
  const nowSec = Math.floor(Date.now() / 1000);
  const today = toISTDateStr(nowSec);
  const yesterday = toISTDateStr(nowSec - 86400);
  return (lastAcDay === today || lastAcDay === yesterday) ? stored : 0;
}

async function getCFStreak(handle) {
  try {
    const res = await axios.get(
      `https://codeforces.com/api/user.status?handle=${handle}&from=1&count=10000`,
      { timeout: 20000 }
    );
    return computeStreakFromSubs(res.data.result || []);
  } catch (e) {
    console.error("getCFStreak error:", e.message);
    return null;
  }
}

// ─── Rating buckets + stored/live profile info for `// info` ─────────────────
// Each entry: [lo, hi] where BOTH lo and hi are INCLUSIVE.
// The bucket check uses r >= lo && r <= hi (or r >= lo for the last open bucket).
const RATING_RANGES = [
  [800, 1100], [1200, 1300], [1400, 1500], [1600, 1800],
  [1900, 2000], [2100, 2200], [2300, Infinity],
];

function rangeLabel([lo, hi]) {
  return hi === Infinity ? `${lo}+` : `${lo}-${hi}`;
}

// Returns true if rating `r` falls inside the inclusive range.
function inRange(r, [lo, hi]) {
  return hi === Infinity ? r >= lo : r >= lo && r <= hi;
}

function escapeRegExp(str) {
  return String(str).replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
}

function titleCase(str) {
  return String(str || "").replace(/\b\w/g, (c) => c.toUpperCase());
}

// How long a stored profile counts as fresh for `// info`. Tracked handles are
// re-synced every ~12 min, so they are practically always inside this window.
const INFO_FRESH_MS = 30 * 60 * 1000;

// A stored doc can only serve `// info` if every field it shows is present.
function isInfoDocComplete(doc) {
  return !!(doc && doc.infoSyncedAt && doc.rating != null && doc.maxRank &&
            doc.contests != null && doc.ratingCounts &&
            doc.maxStreak != null && doc.currentStreak != null); // lastAcDay may legitimately be null (no solves)
}

function buildInfoFromDoc(doc) {
  return {
    handle: doc.handle,
    rating: doc.rating || null,          // 0 in DB means unrated
    maxRating: doc.maxRating || null,
    rank: doc.rank || "newbie",
    maxRank: doc.maxRank || "newbie",
    contests: doc.contests ?? 0,
    totalSolved: doc.totalSolved ?? 0,
    ratingCounts: doc.ratingCounts || {},
    unratedSolved: doc.unratedSolved || 0,
    maxStreak: doc.maxStreak ?? null,
    currentStreak: effectiveCurrentStreak(doc.currentStreak, doc.lastAcDay),
    lastAcDay: doc.lastAcDay ?? null,
  };
}

// Live fetch (official API only — no HTML scraping, which Cloudflare blocks
// from Render). Used only when a handle isn't stored yet or is stale.
async function getCFUserInfoLive(handle) {
  try {
    const enc = encodeURIComponent(handle);
    const [userRes, ratingRes, statusRes] = await Promise.all([
      axios.get(`https://codeforces.com/api/user.info?handles=${enc}`, { timeout: 10000 }),
      axios.get(`https://codeforces.com/api/user.rating?handle=${enc}`, { timeout: 10000 }).catch(() => null),
      axios.get(`https://codeforces.com/api/user.status?handle=${enc}&from=1&count=10000`, { timeout: 30000 }).catch(() => null),
    ]);
    const u = userRes.data.result[0];
    const contests = ratingRes?.data?.status === "OK" ? (ratingRes.data.result?.length ?? 0) : null;

    let totalSolved = null, ratingCounts = null, unratedSolved = 0;
    let maxStreak = null, currentStreak = null, lastAcDay = null;
    if (statusRes?.data?.status === "OK") {
      const st = computeStreakFromSubs(statusRes.data.result || []);
      maxStreak = st.max; currentStreak = st.current; lastAcDay = st.lastAcDay;
      const seen = new Set();
      ratingCounts = {};
      for (const sub of statusRes.data.result || []) {
        if (sub.verdict !== "OK" || !sub.problem) continue;
        const key = `${sub.problem.contestId}-${sub.problem.index}`;
        if (seen.has(key)) continue;
        seen.add(key);
        const r = sub.problem.rating;
        if (r) ratingCounts[r] = (ratingCounts[r] || 0) + 1;
        else unratedSolved++;
      }
      totalSolved = seen.size;
    }
    return {
      handle: u.handle,
      rating: u.rating ?? null,
      maxRating: u.maxRating ?? null,
      rank: u.rank ?? "newbie",
      maxRank: u.maxRank ?? "newbie",
      contests,
      totalSolved,
      ratingCounts,
      unratedSolved,
      maxStreak,
      currentStreak,
      lastAcDay,
    };
  } catch (e) {
    console.error(`getCFUserInfoLive error for ${handle}:`, e.message);
    return null;
  }
}

// Cache a complete live result so the next `// info` for this handle is instant.
async function saveInfoToDb(info) {
  if (!info || info.ratingCounts == null || info.contests == null) return; // partial — don't cache
  await SolveHistory.updateOne(
    { handle: info.handle },
    {
      $set: {
        rank: info.rank,
        maxRating: info.maxRating ?? 0,
        maxRank: info.maxRank,
        contests: info.contests,
        totalSolved: info.totalSolved,
        ratingCounts: info.ratingCounts,
        unratedSolved: info.unratedSolved,
        maxStreak: info.maxStreak ?? 0,
        currentStreak: info.currentStreak ?? 0,
        lastAcDay: info.lastAcDay ?? null,
        infoSyncedAt: new Date(),
      },
      $setOnInsert: { solves: [] },
    },
    { upsert: true }
  );
  // Only ever fill the rating baseline if it was never set — never overwrite an
  // existing value, or the rating-change announcer would miss that change.
  await SolveHistory.updateOne(
    { handle: info.handle, rating: null },
    { $set: { rating: info.rating ?? 0 } }
  );
}

// `// info` entry point: stored data first, live fetch only if missing/stale.
async function getUserInfoSmart(handle) {
  let doc = null;
  try {
    doc = await SolveHistory.findOne({
      handle: new RegExp(`^${escapeRegExp(handle)}$`, "i"),
    }, { solvedKeys: 0 }).lean();
  } catch (e) {
    console.error("getUserInfoSmart DB read failed:", e.message);
  }
  const complete = isInfoDocComplete(doc);
  if (complete && Date.now() - new Date(doc.infoSyncedAt).getTime() < INFO_FRESH_MS) {
    return buildInfoFromDoc(doc);
  }
  const live = await getCFUserInfoLive(handle);
  if (live) {
    saveInfoToDb(live).catch((e) => console.error("saveInfoToDb failed:", e.message));
    return live;
  }
  if (complete) return buildInfoFromDoc(doc); // CF unreachable — serve stale rather than fail
  return null;
}

// ─── Contest Helpers ──────────────────────────────────────────────────────────
async function getCFContestList() {
  try {
    const res = await axios.get("https://codeforces.com/api/contest.list?gym=false", { timeout: 10000 });
    return res.data.result || [];
  } catch { return []; }
}

async function getContestInfo(contestId) {
  try {
    // IMPORTANT: contestId must be the ONLY query parameter for regular
    // contests. Adding from/count/showUnofficial causes CF to reject with
    // "Only gym and mashup contests are available to non-admin users".
    const response = await axios.get(
      `https://codeforces.com/api/contest.standings?contestId=${contestId}`,
      { timeout: 15000 }
    );
    if (response.data.status === 'OK') {
      const contest = response.data.result.contest;
      const problems = response.data.result.problems || [];
      contest.problems = problems.length;
      contest.problemList = problems.map(p => p.index);
      console.log(`📝 Contest ${contestId} has ${contest.problems} problems:`, contest.problemList.join(' '));
      return contest;
    }
    console.warn(`⚠️ getContestInfo: API rejected — comment: "${response.data.comment}"`);
    return null;
  } catch (error) {
    console.error('Error fetching contest info:', error.message);
    return null;
  }
}

// ─── Upcoming Contests ──────────────────────────────────────────────────────────
async function getCFUpcoming() {
  try {
    const list = await getCFContestList();
    return list
      .filter((c) => c.phase === "BEFORE")
      .sort((a, b) => a.startTimeSeconds - b.startTimeSeconds)
      .slice(0, 10)
      .map((c) => ({
        id: `cf-${c.id}`,
        platform: "Codeforces",
        name: c.name,
        startTimeSeconds: c.startTimeSeconds,
        durationSeconds: c.durationSeconds,
        url: `https://codeforces.com/contest/${c.id}`,
      }));
  } catch { return []; }
}

async function getCodeChefUpcoming() {
  try {
    const res = await axios.get("https://competeapi.vercel.app/contests/upcoming/", { timeout: 10000 });
    const now = Date.now();
    return (res.data || [])
      .filter((c) => c.site === "codechef" && c.startTime > now)
      .sort((a, b) => a.startTime - b.startTime)
      .slice(0, 10)
      .map((c) => ({
        id: `cc-${c.title.replace(/[^a-zA-Z0-9]/g, '-')}`,
        platform: "CodeChef",
        name: c.title,
        startTimeSeconds: Math.floor(c.startTime / 1000),
        durationSeconds: Math.floor(c.duration / 1000),
        url: `https://www.codechef.com/${c.title}`,
      }));
  } catch { return []; }
}

async function getAtCoderUpcoming() {
  try {
    const CLIST_API_KEY = process.env.CLIST_API_KEY || "fddfa6592cd15f600f7abadeb8c74b36836322b2";
    const CLIST_USERNAME = "jenis854cpy";

    const res = await axios.get(
      "https://clist.by/api/v4/contest/",
      {
        params: {
          resource: "atcoder.jp",
          start__gt: new Date().toISOString(),
          order_by: "start",
          limit: 10,
          format: "json",
        },
        headers: {
          Authorization: `ApiKey ${CLIST_USERNAME}:${CLIST_API_KEY}`,
        },
        timeout: 15000,
      }
    );

    const data = res.data?.objects || [];
    if (!data.length) {
      console.log("[AtCoder] No upcoming contests found via Clist.");
      return [];
    }

    console.log(`[AtCoder] Found ${data.length} upcoming contests via Clist.`);
    return data.map((c) => ({
      id: `at-${c.id}`,
      platform: "AtCoder",
      name: c.event,
      startTimeSeconds: Math.floor(new Date(c.start).getTime() / 1000),
      durationSeconds: c.duration,
      url: c.href,
    }));
  } catch (error) {
    console.error("[AtCoder] Clist error:", error.message);
    return [];
  }
}

async function getLeetCodeUpcoming() {
  try {
    const res = await axios.post(
      "https://leetcode.com/graphql",
      { query: `{ allContests { title startTime duration } }` },
      { timeout: 8000, headers: { "Content-Type": "application/json" } }
    );
    const now = Math.floor(Date.now() / 1000);
    return (res.data.data.allContests || [])
      .filter((c) => c.startTime > now)
      .sort((a, b) => a.startTime - b.startTime)
      .slice(0, 10)
      .map((c) => ({
        id: `lc-${c.title.replace(/[^a-zA-Z0-9]/g, '-')}`,
        platform: "LeetCode",
        name: c.title,
        startTimeSeconds: c.startTime,
        durationSeconds: c.duration,
        url: `https://leetcode.com/contest/${c.title.toLowerCase().replace(/\s/g, '-')}`,
      }));
  } catch { return []; }
}

// ─── Reminder System ──────────────────────────────────────────────────────────
async function checkAndSendReminders(sock) {
  try {
    console.log(`🔄 Running reminder check at ${new Date().toISOString()}`);
    
    const results = await Promise.allSettled([
      getCFUpcoming(),
      getCodeChefUpcoming(),
      getLeetCodeUpcoming(),
      getAtCoderUpcoming(),
    ]);

    const allContests = results
      .filter(result => result.status === 'fulfilled')
      .flatMap(result => result.value);

    if (!allContests.length) {
      console.log("⚠️ No upcoming contests found.");
      return;
    }

    console.log(`🔍 Found ${allContests.length} upcoming contests`);

    const now = Math.floor(Date.now() / 1000);
    const groups = await CFData.find({}).lean();

    for (const group of groups) {
      const chatId = group.chatId;
      if (!chatId.endsWith("@g.us")) continue;
      if (!isGroupAllowed(chatId)) continue; // not approved — no auto-reminders here

      try {
        const groupData = await getGroupData(chatId);
        const handles = getAllHandles(groupData);
        if (!handles.length) {
          console.log(`⏭️ Skipping ${chatId} – no members.`);
          continue;
        }

        const reminders = groupData.reminders || {};
        let changed = false;

        for (const contest of allContests) {
          const diff = contest.startTimeSeconds - now;
          const minsLeft = Math.round(diff / 60);
          const hoursLeft = Math.round(diff / 3600);

          console.log(`⏰ ${contest.platform} - ${contest.name}: ${hoursLeft}h ${minsLeft % 60}m left`);

          // Day-before reminder only. Window widened to (1h, 24h] — previously this
          // was a narrow 22-26h slot, so any downtime/slow API call during
          // that exact 4h window meant the reminder was lost forever. Now,
          // as long as the bot is up *at any point* in that 23h span, it'll
          // catch up on the next 10-min check.
          if (diff > 1 * 3600 && diff <= 24 * 3600 && !reminders[contest.id]?.daySent) {
            const ok = await sendReminder(sock, chatId, contest, "day");
            if (ok) {
              if (!reminders[contest.id]) reminders[contest.id] = { startTimeSeconds: contest.startTimeSeconds };
              reminders[contest.id].daySent = true;
              changed = true;
              console.log(`✅ Day reminder sent for ${contest.id} (${contest.name}) to ${chatId}`);
            } else {
              console.log(`⚠️ Day reminder FAILED to send for ${contest.id} — will retry next cycle`);
            }
          }

          // 1-hour-before reminder. Window widened to (0, 70min] instead of a
          // narrow slot around 60m — the check runs every 10 min, so a tight
          // window risks getting skipped entirely if a cycle is slow/late.
          if (diff > 0 && diff <= 70 * 60 && !reminders[contest.id]?.hourSent) {
            const ok = await sendReminder(sock, chatId, contest, "hour");
            if (ok) {
              if (!reminders[contest.id]) reminders[contest.id] = { startTimeSeconds: contest.startTimeSeconds };
              reminders[contest.id].hourSent = true;
              changed = true;
              console.log(`✅ Hour reminder sent for ${contest.id} (${contest.name}) to ${chatId}`);
            } else {
              console.log(`⚠️ Hour reminder FAILED to send for ${contest.id} — will retry next cycle`);
            }
          }
        }

        // Garbage-collect flags for contests that started 2+ days ago so the
        // `reminders` object doesn't grow forever. Based on stored timestamp,
        // not on whether the contest is still in this cycle's fetch result —
        // a single platform's API hiccup (returns []) must never cause us to
        // wipe and resend reminders for contests that are still upcoming.
        for (const [id, r] of Object.entries(reminders)) {
          if (r?.startTimeSeconds && now - r.startTimeSeconds > 2 * 86400) {
            delete reminders[id];
            changed = true;
          }
        }

        if (changed) {
          groupData.reminders = reminders;
          await saveGroupData(chatId, groupData);
        }
      } catch (groupErr) {
        // Isolated per group: one bad group/DB hiccup must not abort the
        // entire cycle and skip every other group's reminders too.
        console.error(`❌ Reminder error for group ${chatId}:`, groupErr.message);
      }
    }
    
    console.log(`✅ Reminder check completed at ${new Date().toISOString()}`);
    
  } catch (error) {
    console.error("❌ checkAndSendReminders error:", error.message);
  }
}

async function sendReminder(sock, chatId, contest, type) {
  const diff = contest.startTimeSeconds - Math.floor(Date.now() / 1000);
  const days = Math.floor(diff / 86400);
  const hours = Math.floor((diff % 86400) / 3600);
  const minutes = Math.floor((diff % 3600) / 60);

  let timeLeft;
  if (days > 0) {
    timeLeft = `${days} day${days > 1 ? 's' : ''} ${hours} hour${hours !== 1 ? 's' : ''}`;
  } else if (hours > 0) {
    timeLeft = `${hours} hour${hours !== 1 ? 's' : ''} ${minutes} min${minutes !== 1 ? 's' : ''}`;
  } else {
    timeLeft = `${Math.max(minutes, 1)} min${minutes !== 1 ? 's' : ''}`;
  }

  const emoji = contest.platform === "Codeforces" ? "🔵" :
                contest.platform === "CodeChef" ? "🟤" :
                contest.platform === "LeetCode" ? "🟡" :
                contest.platform === "AtCoder" ? "🟣" : "⚪";

  const heading = type === "hour" ? "Starting Soon!" : "Contest Reminder!";
  let message = `📢 *${contest.platform} ${heading}*\n`;
  message += `${"─".repeat(28)}\n\n`;
  message += `${emoji} *${contest.name}*\n`;
  message += `🕐 Starts in: *${timeLeft}*\n`;
  message += `📅 ${formatIST(contest.startTimeSeconds)}\n`;
  message += `⏱ Duration: ${formatDuration(contest.durationSeconds)}\n`;
  message += `🔗 ${contest.url}\n\n`;
  message += `💪 Good luck, everyone!`;

  try {
    await sock.sendMessage(chatId, { text: message });
    console.log(`✅ Reminder sent for ${contest.id} (${type}) to ${chatId}`);
    return true;
  } catch (e) {
    console.error(`Failed to send reminder to ${chatId}:`, e.message);
    return false;
  }
}

// ─── Helper functions ──────────────────────────────────────────────────────────
function formatDuration(seconds) {
  if (!seconds || seconds < 0 || isNaN(seconds)) return 'N/A';
  const hours = Math.floor(seconds / 3600);
  const minutes = Math.floor((seconds % 3600) / 60);
  if (hours === 0 && minutes === 0) return '0m';
  if (hours === 0) return `${minutes}m`;
  if (minutes === 0) return `${hours}h`;
  return `${hours}h ${minutes}m`;
}

function ordinal(n) {
  const s = ['th', 'st', 'nd', 'rd'];
  const v = n % 100;
  return n + (s[(v - 20) % 10] || s[v] || s[0]);
}

function formatIST(unixSeconds) {
  if (!unixSeconds) return 'N/A';
  return new Date(unixSeconds * 1000).toLocaleString("en-IN", {
    timeZone: "Asia/Kolkata", day: "2-digit", month: "short",
    year: "numeric", hour: "2-digit", minute: "2-digit", hour12: true,
  }) + " IST";
}

// ─── HELPER: getProblemLabels ────────────────────────────────────────────
function getProblemLabels(count) {
  if (!count || count < 1) return '';
  const labels = [];
  for (let i = 0; i < count; i++) {
    let label = '';
    let n = i;
    let safety = 0;
    while (n >= 0 && safety < 10) {
      label = String.fromCharCode(65 + (n % 26)) + label;
      n = Math.floor(n / 26) - 1;
      safety++;
    }
    labels.push(label);
  }
  return labels.join(' ');
}

// ─── HYBRID STANDINGS SYSTEM ──────────────────────────────────────────────────

// Cache
const standingsCache = new Map();
const CACHE_TTL = {
  CODING: 15000,    // 15s for live
  FINISHED: 60000,  // 60s for finished
  DEFAULT: 30000    // 30s default
};

function getCacheKey(contestId, handles) {
  const sorted = [...handles].sort().join(',');
  return `${contestId}:${sorted}`;
}

function getCached(key) {
  const entry = standingsCache.get(key);
  if (!entry) return null;
  if (Date.now() - entry.timestamp > entry.ttl) {
    standingsCache.delete(key);
    return null;
  }
  return entry.data;
}

function setCache(key, data, phase) {
  const ttl = CACHE_TTL[phase] || CACHE_TTL.DEFAULT;
  standingsCache.set(key, { data, timestamp: Date.now(), ttl });
}

// ─── Batched validation ──────────────────────────────────────────────────────
// IMPORTANT: Codeforces' user.info?handles=a;b;c... call fails the ENTIRE
// request (status != "OK") if even ONE handle in the list is invalid/typo'd/
// deleted — it does not return partial results for the good handles. So if a
// batch call fails, we must NOT discard the whole batch as invalid (that used
// to wipe out up to 50 legitimate members at once in bigger groups). Instead,
// fall back to checking that batch's handles one-by-one to isolate just the
// actual bad handle(s).
async function validateHandlesBatched(handles, batchSize = 50) {
  console.log(`🔍 Validating ${handles.length} handles in batches of ${batchSize}`);
  const valid = [];
  const invalid = [];

  for (let i = 0; i < handles.length; i += batchSize) {
    const batch = handles.slice(i, i + batchSize);
    const handlesParam = batch.join(';');
    try {
      const res = await axios.get(
        `https://codeforces.com/api/user.info?handles=${handlesParam}`,
        { timeout: 8000 }
      );
      if (res.data.status === 'OK') {
        const found = res.data.result.map(u => u.handle);
        valid.push(...found);
        const missing = batch.filter(h => !found.includes(h));
        invalid.push(...missing);
      } else {
        console.warn(`⚠️ Batch of ${batch.length} failed as a whole (likely one bad handle) — falling back to per-handle check`);
        const { valid: subValid, invalid: subInvalid } = await validateHandlesIndividually(batch);
        valid.push(...subValid);
        invalid.push(...subInvalid);
      }
    } catch (e) {
      console.warn(`Batch validation request failed: ${e.message} — falling back to per-handle check`);
      const { valid: subValid, invalid: subInvalid } = await validateHandlesIndividually(batch);
      valid.push(...subValid);
      invalid.push(...subInvalid);
    }
    await sleep(200);
  }

  console.log(`✅ Valid: ${valid.length}, Invalid: ${invalid.length}`);
  return { valid, invalid };
}

// Fallback used only when a batched user.info call fails outright. Checks
// each handle individually so a single bad handle can't take down everyone
// else's standings/winner detection.
async function validateHandlesIndividually(batch) {
  const valid = [];
  const invalid = [];
  for (const handle of batch) {
    try {
      const res = await axios.get(
        `https://codeforces.com/api/user.info?handles=${handle}`,
        { timeout: 8000 }
      );
      if (res.data.status === 'OK' && res.data.result?.length) {
        valid.push(res.data.result[0].handle);
      } else {
        invalid.push(handle);
      }
    } catch (e) {
      invalid.push(handle);
    }
    await sleep(150);
  }
  return { valid, invalid };
}

// ─── TIER 1: Compliant standings fetch ───────────────────────────────────────
// IMPORTANT: As of CF's current API restrictions, regular (non-gym/mashup)
// contests can ONLY be queried with contestId as the SOLE query parameter.
// Adding handles=, from=, count=, or showUnofficial= causes CF to reject the
// request entirely with: "Only gym and mashup contests are available to
// non-admin users in this method" — even though status looks like a normal
// API error. So we fetch the FULL standings (contestId only) and filter our
// tracked handles out of the complete row list client-side.
async function tier1DirectAPI(contestId, handles) {
  console.log(`🚀 Tier 1: Compliant fetch (contestId-only) for ${handles.length} handles`);
  try {
    const url = `https://codeforces.com/api/contest.standings?contestId=${contestId}`;
    const response = await axios.get(url, { timeout: 20000 });
    const data = response.data;

    if (data.status !== 'OK') {
      console.warn(`⚠️ Tier 1 API rejected request — comment: "${data.comment}"`);
      return { success: false, error: data.comment || 'API error' };
    }

    const result = data.result;
    const problems = result.problems || [];
    const totalProblems = problems.length;
    const contest = result.contest;
    const phase = contest?.phase || 'FINISHED';
    const rows = result.rows || [];

    console.log(`📝 Found ${totalProblems} problems, ${rows.length} total ranklist rows via Tier 1`);

    const handleSet = new Set(handles.map(h => h.toLowerCase()));
    const matchedResults = [];

    rows.forEach(row => {
      const members = row.party.members || [];
      const handle = members[0]?.handle || 'unknown';
      if (!handleSet.has(handle.toLowerCase())) return; // only keep our tracked members

      let solved = 0;
      const problemResults = row.problemResults || [];
      problemResults.forEach(pr => {
        if (pr.points > 0) solved++;
      });
      const rank = row.rank ?? null;
      const penalty = row.penalty ?? 0;
      matchedResults.push({ handle, rank, solved, penalty, totalProblems });
    });

    const found = new Set(matchedResults.map(r => r.handle.toLowerCase()));
    const missing = handles.filter(h => !found.has(h.toLowerCase()));
    missing.forEach(h => {
      matchedResults.push({ handle: h, rank: null, solved: 0, penalty: 0, totalProblems });
    });

    console.log(`✅ Tier 1: matched ${matchedResults.length - missing.length}/${handles.length} tracked handles in standings`);
    return { success: true, results: matchedResults, totalProblems, phase, contest, source: 'direct' };
  } catch (e) {
    console.warn(`⚠️ Tier 1 error: ${e.message}`);
    return { success: false, error: e.message };
  }
}

// ─── TIER 2: Retry with backoff (same compliant call, CF may be settling) ───
// Right after a contest finishes (or for very fresh contests), CF's
// standings can be briefly unstable. This tier just retries the SAME
// contestId-only compliant call from Tier 1 with exponential backoff,
// rather than trying different (now-broken) parameter combinations.
async function tier2RetryWithBackoff(contestId, handles, maxRetries = 3) {
  console.log(`🚀 Tier 2: Retry-with-backoff for contest ${contestId}`);
  const delays = [3000, 6000, 12000];
  for (let attempt = 1; attempt <= maxRetries; attempt++) {
    await sleep(delays[attempt - 1] || 12000);
    console.log(`   Retry attempt ${attempt}/${maxRetries}...`);
    const result = await tier1DirectAPI(contestId, handles);
    if (result.success) {
      console.log(`✅ Tier 2: succeeded on retry attempt ${attempt}`);
      return { ...result, source: 'full' };
    }
    console.log(`⚠️ Tier 2 retry ${attempt} failed: ${result.error}`);
  }
  return { success: false, error: 'All Tier 2 retries failed' };
}

// ─── TIER 5: Submission scan ─────────────────────────────────────────────────
async function tier5SubmissionScan(contestId, handles, contestInfo) {
  console.log(`🐢 Tier 5: Submission scan (${handles.length} handles)`);
  const results = [];
  const meta = contestInfo || await getContestInfo(contestId);
  
  if (!meta) {
    return {
      success: false,
      error: 'Cannot fetch contest metadata',
      results: handles.map(h => ({ handle: h, rank: null, solved: 0, penalty: 0, totalProblems: 0 })),
      totalProblems: 0,
      phase: 'UNKNOWN',
      contest: null,
      source: 'submission'
    };
  }

  const startTime = meta.startTimeSeconds;
  const endTime = meta.phase === 'CODING' ? Math.floor(Date.now() / 1000) : startTime + meta.durationSeconds;

  for (let i = 0; i < handles.length; i++) {
    const handle = handles[i];
    try {
      const response = await axios.get(
        `https://codeforces.com/api/user.status?handle=${handle}&from=1&count=10000`,
        { timeout: 15000 }
      );
      const subs = response.data.result || [];
      const contestSubs = subs.filter(s =>
        s.contestId === parseInt(contestId) &&
        s.creationTimeSeconds >= startTime &&
        s.creationTimeSeconds <= endTime
      );
      const solvedSet = new Set();
      let penalty = 0;
      const attempts = {};
      const sorted = contestSubs.sort((a, b) => a.creationTimeSeconds - b.creationTimeSeconds);
      for (const sub of sorted) {
        const problemId = sub.problem.index;
        if (sub.verdict === 'OK' && !solvedSet.has(problemId)) {
          solvedSet.add(problemId);
          const wrong = attempts[problemId] || 0;
          penalty += Math.floor((sub.creationTimeSeconds - startTime) / 60) + wrong * 20;
        } else if (sub.verdict !== 'OK' && !solvedSet.has(problemId)) {
          attempts[problemId] = (attempts[problemId] || 0) + 1;
        }
      }
      results.push({
        handle,
        rank: null,
        solved: solvedSet.size,
        penalty,
        totalProblems: meta.problems || 0
      });
    } catch (e) {
      console.warn(`   ${handle} scan error: ${e.message}`);
      results.push({ handle, rank: null, solved: 0, penalty: 0, totalProblems: meta.problems || 0 });
    }
    if (i < handles.length - 1) await sleep(400);
  }

  console.log(`✅ Tier 5 completed with ${results.length} results`);
  return { success: true, results, totalProblems: meta.problems || 0, phase: meta.phase || 'FINISHED', contest: meta, source: 'submission' };
}

// ─── MAIN FUNCTION ────────────────────────────────────────────────────────────
async function getContestStandings(contestId, handles) {
  console.log(`📊 Hybrid standings for contest ${contestId} (${handles.length} handles)`);

  const cacheKey = getCacheKey(contestId, handles);
  const cached = getCached(cacheKey);
  if (cached) {
    console.log(`✅ Cache hit for ${contestId}`);
    return cached;
  }

  let validHandles = handles;
  if (handles.length > 50) {
    const { valid, invalid } = await validateHandlesBatched(handles, 50);
    if (invalid.length) {
      console.log(`⚠️ ${invalid.length} invalid handles will be ignored`);
    }
    validHandles = valid;
  }
  
  if (!validHandles.length) {
    return {
      success: false,
      error: 'No valid handles',
      results: handles.map(h => ({ handle: h, rank: null, solved: 0, penalty: 0, totalProblems: 0 })),
      totalProblems: 0,
      phase: 'UNKNOWN',
      contest: null,
      source: 'none'
    };
  }

  console.log('📌 Using Tier 1 (compliant standings fetch)');
  let result = await tier1DirectAPI(contestId, validHandles);

  if (result.success) {
    console.log('✅ Tier 1 succeeded');
    result.results.sort(compareContestEntries);
    setCache(cacheKey, result, result.phase);
    return result;
  }
  console.log(`⚠️ Tier 1 failed: ${result.error}`);

  console.log('📌 Using Tier 2 (retry with backoff — CF standings may be settling)');
  result = await tier2RetryWithBackoff(contestId, validHandles);

  if (result.success) {
    console.log('✅ Tier 2 succeeded');
    result.results.sort(compareContestEntries);
    setCache(cacheKey, result, result.phase);
    return result;
  }
  console.log(`⚠️ Tier 2 failed: ${result.error}`);

  console.log('📌 Using Tier 3 (submission scan — last resort, no rank)');
  const contestInfo = await getContestInfo(contestId);
  result = await tier5SubmissionScan(contestId, validHandles, contestInfo);
  if (result.success) {
    console.log('✅ Tier 3 succeeded');
    result.results.sort(compareContestEntries);
    setCache(cacheKey, result, result.phase);
    return result;
  }

  console.log('❌ All tiers failed');
  return {
    success: false,
    error: 'All tiers failed',
    results: validHandles.map(h => ({ handle: h, rank: null, solved: 0, penalty: 0, totalProblems: 0 })),
    totalProblems: 0,
    phase: 'UNKNOWN',
    contest: null,
    source: 'none'
  };
}

// ─── COMPARISON FUNCTION ──────────────────────────────────────────────────────
function compareContestEntries(a, b) {
  if (a.solved !== b.solved) return b.solved - a.solved;
  if (a.rank != null && b.rank != null) return a.rank - b.rank;
  if (a.rank != null && b.rank == null) return -1;
  if (a.rank == null && b.rank != null) return 1;
  if (a.penalty !== b.penalty) return a.penalty - b.penalty;
  return a.handle.localeCompare(b.handle);
}

// ─── FORMAT FUNCTION ──────────────────────────────────────────────────────────
function formatContestStandings(results, totalProblems, isLive, contestInfo) {
  // Fallback if totalProblems is 0
  if (totalProblems === 0) {
    console.log('⚠️ totalProblems is 0, trying to get from contestInfo');
    if (contestInfo && contestInfo.problems) {
      totalProblems = contestInfo.problems;
    }
  }
  
  let text = '';
  if (isLive) {
    text += `🟢 *LIVE* ${contestInfo?.name || `Contest #${contestInfo?.id}`}\n`;
  } else {
    text += `🏁 *${contestInfo?.name || `Contest #${contestInfo?.id}`}*\n`;
  }
  
  if (contestInfo?.startTimeSeconds) {
    text += `📅 ${formatIST(contestInfo.startTimeSeconds)}\n`;
  }
  if (contestInfo?.durationSeconds) {
    text += `⏱ Duration: ${formatDuration(contestInfo.durationSeconds)}\n`;
  }
  text += `📝 Problems: ${totalProblems || 0}\n`;
  
  if (totalProblems > 0) {
    const labels = getProblemLabels(totalProblems);
    text += `📋 ${labels}\n`;
  }
  text += `${"─".repeat(28)}\n\n`;

  const active = results.filter(r => r.solved > 0).sort(compareContestEntries);

  // Removed the "zero solves" section entirely – members with 0 solves are not listed.

  if (active.length === 0) {
    text += `😴 No group members have participated yet.\n\n`;
  } else {
    const medals = ['🥇', '🥈', '🥉'];
    active.forEach((r, i) => {
      const medal = i < 3 ? medals[i] : '';
      const rankSuffix = isLive ? '' : ` | Rank ${r.rank != null ? `#${r.rank}` : 'N/A'}`;
      text += `${medal} ${ordinal(i + 1)} *${r.handle}* (${r.solved}/${totalProblems} Q)${rankSuffix}\n`;
    });
    text += '\n';
  }

  return text.trim();
}

// ─── Winner Announcement ──────────────────────────────────────────────────────
// Looks back over a window (not just "the latest contest") so nothing is
// permanently skipped if the bot was asleep across more than one contest,
// and only marks a contest/cluster as announced once a message for it has
// actually SUCCEEDED — a failed CF fetch or a stale/expired window no longer
// gets silently marked "done".
const WINNER_LOOKBACK_HOURS = 48;   // how far back to look for un-announced contests
const WINNER_GIVEUP_HOURS = 48;     // stop retrying a contest whose standings never load

async function checkAndAnnounceWinner(sock) {
  const groups = await CFData.find({}).lean();
  for (const group of groups) {
    const chatId = group.chatId;
    if (!chatId.endsWith("@g.us")) continue;
    if (!isGroupAllowed(chatId)) continue; // not approved — no auto-announcements here
    const groupData = await getGroupData(chatId);
    const handles = getAllHandles(groupData);
    if (!handles.length) continue;

    try {
      const finished = await getFinishedContestsSince(WINNER_LOOKBACK_HOURS);
      if (!finished.length) continue;

      const clusters = clusterContestsForAnnouncement(finished);
      const announced = new Set((groupData.announcedContestKeys || []).map(String));
      const now = Math.floor(Date.now() / 1000);
      let changed = false;

      for (const cluster of clusters) {
        const key = cluster.map(c => c.id).sort((a, b) => a - b).join('_');
        if (announced.has(key)) continue; // already sent for this exact contest/pair

        const latestEnd = Math.max(...cluster.map(c => c.startTimeSeconds + c.durationSeconds));
        const hoursSinceEnd = (now - latestEnd) / 3600;
        let anyFetchFailed = false;

        for (const contest of cluster) {
          const standingsResult = await getContestStandings(contest.id, handles);
          if (!standingsResult.success) { anyFetchFailed = true; continue; }

          const entries = (standingsResult.results || [])
            .filter(r => r.solved > 0)
            .sort(compareContestEntries);
          if (!entries.length) continue; // nobody in the group solved anything — nothing to announce for this contest

          const [winner] = entries;
          let text = `🏁 *Contest Over!*\n📋 *${contest.name}*\n${"─".repeat(28)}\n\n`;
          text += `🏆 *Group Winner: ${winner.handle}* with *${winner.solved}* solved!\n\n📊 *Group Performance:*\n`;
          entries.forEach((r, i) => {
            const medal = i === 0 ? "🥇" : i === 1 ? "🥈" : i === 2 ? "🥉" : `  ${i + 1}.`;
            text += `${medal} *${r.handle}* — ✅ ${r.solved} solved\n`;
          });
          text += `\n🔗 https://codeforces.com/contest/${contest.id}`;
          try {
            await sock.sendMessage(chatId, { text });
          } catch (e) {
            anyFetchFailed = true; // send failed too — retry this cluster next sweep rather than losing it
            console.error(`Failed to send winner message to ${chatId}:`, e.message);
          }
        }

        if (anyFetchFailed && hoursSinceEnd < WINNER_GIVEUP_HOURS) {
          // Don't mark as announced — try again on the next 5-min sweep.
          continue;
        }

        // Either everything worked, or it's been unrecoverable for 48h+ and
        // we're giving up on this specific contest so it doesn't retry forever.
        announced.add(key);
        changed = true;
      }

      if (changed) {
        await saveGroupData(chatId, { ...groupData, announcedContestKeys: Array.from(announced) });
      }

      // NOTE: rating/promotion announcements no longer happen here. That used
      // to poll contest.ratingChanges for the single most-recent contest and
      // wait up to 20h for CF to publish it — which meant any contest missed
      // during downtime was skipped forever. It's now handled by
      // checkRatingChangesAndAnnounce(), which polls each handle's CURRENT
      // rating every ~10-12 min and diffs against the last stored value, so
      // nothing can be permanently missed and nothing can double-send.

    } catch (e) {
      console.error(`Winner check error for ${chatId}:`, e.message);
    }
  }
}

async function getRecentFinishedContest() {
  const contests = await getRecentFinishedContests();
  return contests.length ? contests[0] : null;
}

async function getRecentFinishedContests() {
  try {
    const list = await getCFContestList();
    const finished = list
      .filter(c => c.phase === 'FINISHED')
      .sort((a, b) => (b.startTimeSeconds + b.durationSeconds) - (a.startTimeSeconds + a.durationSeconds));
    if (!finished.length) return [];
    const latest = finished[0];
    const second = finished[1];
    if (second) {
      const endDiff = Math.abs(
        (latest.startTimeSeconds + latest.durationSeconds) -
        (second.startTimeSeconds + second.durationSeconds)
      );
      const stripDiv = name => name.replace(/s*Div.s*d+/i, '').replace(/s*(Div.s*d+)/i, '').trim();
      const sameSeries = stripDiv(latest.name) === stripDiv(second.name);
      if (sameSeries && endDiff < 1800) return [latest, second];
    }
    return [latest];
  } catch { return []; }
}

// ─── Lookback-window contest fetch + clustering (used by the auto winner
// announcer only — getRecentFinishedContest[s]() above stays as-is for the
// on-demand `// solved` command, which only ever wants "the latest one").
//
// Returns every FINISHED contest that ended within the last `lookbackHours`,
// oldest-first, so the announcer can catch up on more than one missed
// contest instead of only ever seeing the newest.
async function getFinishedContestsSince(lookbackHours) {
  try {
    const list = await getCFContestList();
    const nowSec = Math.floor(Date.now() / 1000);
    const cutoff = nowSec - lookbackHours * 3600;
    return list
      .filter(c => c.phase === 'FINISHED' && (c.startTimeSeconds + c.durationSeconds) >= cutoff)
      .sort((a, b) => (a.startTimeSeconds + a.durationSeconds) - (b.startTimeSeconds + b.durationSeconds));
  } catch { return []; }
}

// Groups a flat list of finished contests into announcement clusters —
// same-series Div1/Div2/Div3 rounds that ended within 30 min of each other
// become one cluster (one combined message), everything else is its own
// singleton cluster. Applied across the WHOLE lookback window, not just the
// newest contest, so multiple missed rounds each still get clustered
// correctly instead of only the latest one ever being considered.
function clusterContestsForAnnouncement(finished) {
  const stripDiv = name => name
    .replace(/\s*\(Div\.?\s*\d+\)/i, '')
    .replace(/\s*Div\.?\s*\d+/i, '')
    .trim();
  const used = new Set();
  const clusters = [];
  for (let i = 0; i < finished.length; i++) {
    if (used.has(finished[i].id)) continue;
    const a = finished[i];
    let partner = null;
    for (let j = i + 1; j < finished.length; j++) {
      if (used.has(finished[j].id)) continue;
      const b = finished[j];
      const endDiff = Math.abs(
        (a.startTimeSeconds + a.durationSeconds) - (b.startTimeSeconds + b.durationSeconds)
      );
      if (stripDiv(a.name) === stripDiv(b.name) && endDiff < 1800) { partner = b; break; }
    }
    if (partner) {
      used.add(a.id); used.add(partner.id);
      clusters.push([a, partner]);
    } else {
      used.add(a.id);
      clusters.push([a]);
    }
  }
  return clusters;
}

// ─── Promotions (rank-up) Helper ──────────────────────────────────────────────
// Shared by the automatic post-contest announcer AND the `// solved` command,
// so both report rank-ups the same way instead of duplicating the logic.
// Returns:
//   { ready: true,  promoted: [...] }   if CF has published rating changes
//   { ready: false, promoted: [] }      if CF hasn't processed ratings yet
async function getContestPromotions(contestId, handles) {
  try {
    const res = await axios.get(
      `https://codeforces.com/api/contest.ratingChanges?contestId=${contestId}`,
      { timeout: 15000 }
    );
    const changes = (res.data?.status === "OK" && res.data.result) ? res.data.result : [];
    if (!changes.length) return { ready: false, promoted: [] };

    const changeMap = {};
    for (const entry of changes) changeMap[entry.handle.toLowerCase()] = entry;

    const promoted = [];
    for (const handle of handles) {
      const entry = changeMap[handle.toLowerCase()];
      if (!entry) continue;
      const oldRank = entry.oldRating === 0 ? "Unrated" : getRankFromRating(entry.oldRating);
      const newRank = getRankFromRating(entry.newRating);
      if (getRankIndex(newRank) > getRankIndex(oldRank)) {
        promoted.push({
          handle,
          oldRank,
          newRank,
          oldRating: entry.oldRating,
          newRating: entry.newRating,
          delta: entry.newRating - entry.oldRating,
        });
      }
    }
    return { ready: true, promoted };
  } catch (e) {
    // Codeforces returns an error (not just empty data) for a contest whose
    // ratings haven't been processed yet — treat that the same as "not ready".
    console.log(`Rating changes not available yet for contest ${contestId}: ${e.message}`);
    return { ready: false, promoted: [] };
  }
}

// ─── Rating Poll → Auto Promotion/Rating Announcements ─────────────────────
// Replaces the old contest.ratingChanges-based approach in checkAndAnnounceWinner.
// That approach had to (a) guess which contest just finished, (b) only ever
// looked at the SINGLE most recent one — so a contest missed during downtime
// was skipped forever — and (c) had to poll-and-wait up to 20h for CF to
// publish ratingChanges for that specific contest.
//
// This is simpler and can never permanently miss anything: every ~10-12 min
// (same cadence as syncSolveHistory) we ask CF for each handle's CURRENT
// rating and diff it against the last value we stored. It doesn't matter how
// many contests happened, or how long the bot was asleep, or whether CF is
// slow to publish — whatever the rating IS right now vs last check is the
// truth, and it's caught on the very next sweep.
//
// Dedup / no-duplicate-messages guarantee: the new rating is persisted to
// Mongo immediately, before/regardless of any message send. So even if the
// bot restarts mid-way, or a sendMessage call fails for one group, the next
// sweep is comparing against the value we already saved — it will never see
// the same "old → new" diff twice. (Trade-off: if sendMessage itself fails,
// that one group misses that one announcement rather than getting a
// duplicate later — which is the right way round to fail.)
async function checkRatingChangesAndAnnounce(sock) {
  const groups = await CFData.find({}).lean();
  const allHandles = [];
  for (const g of groups)
    for (const list of Object.values(g.members || {}))
      for (const h of list)
        if (!allHandles.includes(h)) allHandles.push(h);
  if (!allHandles.length) return;

  const BATCH = 50; // CF's user.info tolerates many handles per call, but keep batches modest
  const changed = []; // { handle, oldRating, newRating, oldRank, newRank, delta, promoted }

  for (let i = 0; i < allHandles.length; i += BATCH) {
    const batch = allHandles.slice(i, i + BATCH);
    const users = await getCFUsers(batch);

    for (const u of users) {
      // upsert so a brand-new handle (not yet touched by syncSolveHistory)
      // still gets a doc with rating baseline established this sweep
      const doc = await SolveHistory.findOneAndUpdate(
        { handle: u.handle },
        { $setOnInsert: { handle: u.handle, solves: [], totalSolved: 0 } },
        { upsert: true, new: true }
      ).select("-solvedKeys");

      const oldRating = doc.rating; // null → we've never recorded this handle's rating before (0 = known to be unrated)
      // Unrated handles are stored as 0 (not null). That way null still means
      // "never checked" (baseline, no announcement) while 0 means "checked and
      // unrated", so a first contest announces as 0 → X.
      const newRating = u.rating ?? 0;

      // Persist the rating plus the profile fields `// info` displays.
      const setFields = {};
      if (newRating !== oldRating) setFields.rating = newRating;
      if (doc.rank !== u.rank) setFields.rank = u.rank;
      if (doc.maxRating !== (u.maxRating ?? 0)) setFields.maxRating = u.maxRating ?? 0;
      if (doc.maxRank !== u.maxRank) setFields.maxRank = u.maxRank;
      if (Object.keys(setFields).length) {
        const update = { $set: setFields };
        // A rating change means a rated contest happened → keep the stored contest count current
        // without the per-handle user.rating call (the daily full sync corrects any drift).
        if (newRating !== oldRating && oldRating != null && doc.contests != null) update.$inc = { contests: 1 };
        await SolveHistory.updateOne({ handle: u.handle }, update);
      }

      if (oldRating === undefined || oldRating === null) continue; // first sighting — just establishes baseline, no announcement
      if (newRating === oldRating) continue; // nothing changed for this handle

      const oldRank = oldRating === 0 ? "Unrated" : getRankFromRating(oldRating);
      const newRank = getRankFromRating(newRating);
      changed.push({
        handle: u.handle,
        oldRating,
        newRating,
        oldRank,
        newRank,
        delta: (newRating ?? 0) - (oldRating ?? 0),
        promoted: getRankIndex(newRank) > getRankIndex(oldRank),
      });
    }

    if (i + BATCH < allHandles.length) await sleep(1000);
  }

  if (!changed.length) return;

  // Fan the changes out to every allowed group that has at least one affected handle.
  for (const group of groups) {
    const chatId = group.chatId;
    if (!chatId.endsWith("@g.us")) continue;
    if (!isGroupAllowed(chatId)) continue;

    const groupHandles = getAllHandles(group);
    const groupChanged = changed.filter(c => groupHandles.includes(c.handle));
    if (!groupChanged.length) continue;

    groupChanged.sort((a, b) => (b.newRating ?? 0) - (a.newRating ?? 0));
    const promoted = groupChanged.filter(c => c.promoted);

    let msg = `📊 *Rating Update!*\n${"─".repeat(28)}\n\n`;
    groupChanged.forEach(c => {
      const arrow = c.delta >= 0 ? "🔼" : "🔽";
      msg += `${arrow} *${c.handle}*: ${c.oldRating} → *${c.newRating}* (${c.delta >= 0 ? "+" : ""}${c.delta})\n`;
    });

    if (promoted.length) {
      msg += `\n🎉 *Promotion Alerts!* 🎉\n\n`;
      for (const p of promoted) {
        msg += `@${p.handle} — Congratulations! Promoted from *${p.oldRank}* to *${p.newRank}*! 🚀\n`;
      }
      msg += `\n🔥 Keep up the great work! 💪`;
    }

    try {
      await sock.sendMessage(chatId, { text: msg.trim() });
    } catch (e) {
      console.error(`Failed to send rating update to ${chatId}:`, e.message);
    }
  }
}

// ─── Delta7 ──────────────────────────────────────────────────────────────────
async function getDelta7(handles) {
  const IST_OFFSET_MS = 5.5 * 60 * 60 * 1000;
  const nowIST = Date.now() + IST_OFFSET_MS;
  const weekAgoIST = nowIST - 7 * 24 * 60 * 60 * 1000;

  const results = [];

  for (let i = 0; i < handles.length; i += 2) {
    const batch = handles.slice(i, i + 2);
    const batchResults = await Promise.all(batch.map(async (handle) => {
      try {
        const res = await axios.get(
          `https://codeforces.com/api/user.status?handle=${handle}&from=1&count=100`,
          { timeout: 10000 }
        );
        const subs = res.data.result || [];

        const solvedMap = {};
        let totalPoints = 0;

        for (const s of subs) {
          if (s.verdict === "OK" && s.problem) {
            const subTimeIST = s.creationTimeSeconds * 1000 + IST_OFFSET_MS;
            if (subTimeIST >= weekAgoIST) {
              const key = `${s.problem.contestId}-${s.problem.index}`;
              if (!solvedMap[key]) {
                const rating = s.problem.rating || 0;
                solvedMap[key] = rating;
                totalPoints += calculatePointsForRating(rating);
              }
            }
          }
        }
        const problemCount = Object.keys(solvedMap).length;
        return { handle, points: totalPoints, count: problemCount };
      } catch (e) {
        console.error(`Error fetching for ${handle}:`, e.message);
        return { handle, points: 0, count: 0 };
      }
    }));
    results.push(...batchResults);
    if (i + 2 < handles.length) await sleep(1500);
  }

  return results.sort((a, b) => b.points - a.points || b.count - a.count);
}

// ─── IST month helpers (for delta7 monthly highlights) ─────────────────────────
function getISTMonthKey(unixSeconds) {
  const d = new Date(unixSeconds * 1000 + 5.5 * 60 * 60 * 1000);
  return d.toISOString().slice(0, 7); // "YYYY-MM"
}
const MONTH_NAMES = ["January","February","March","April","May","June","July",
  "August","September","October","November","December"];

// ─── Background Solve-History Sync (INCREMENTAL) ───────────────────────────────
// Keeps SolveHistory (one doc per handle) up to date so `// delta7`, `// totals`
// and `// info` read straight from MongoDB with zero CF calls in the command path.
//
//  • FULL sync  – downloads up to 10,000 submissions and rebuilds everything for
//                 a handle. Runs for: brand-new handles, handles not yet migrated
//                 to incremental mode, a handle with a very busy gap, and once
//                 every ~24h per handle (staggered, max 20 per sweep) to correct drift.
//  • INCREMENTAL – every 12-min sweep fetches only the newest ~30 submissions per
//                 handle and applies just the ones newer than the stored checkpoint
//                 (lastSubId). One small CF call per handle instead of three big ones.
//
// "Solved" means the FIRST accepted submission of a problem. Re-submitting an
// already-solved problem never adds points or counts again.
const SEVEN_DAYS_SEC = 7 * 24 * 60 * 60;
const FULL_RESYNC_EVERY_MS = 24 * 60 * 60 * 1000; // each handle gets a full re-download about once a day
const MAX_STALE_FULL_PER_SWEEP = 20;              // …but spread out: at most this many per sweep
const INCR_FETCH_COUNT = 30;                      // newest submissions fetched per handle per sweep
const INCR_FETCH_COUNT_BIG = 100;                 // second try if all 30 were new
const SYNC_PAIR_PAUSE_MS = 1000;                  // pause between pairs of handles

const fmtMs = (ms) => {
  const s = Math.round(ms / 1000);
  return s >= 60 ? `${Math.floor(s / 60)}m ${s % 60}s` : `${s}s`;
};

// CF marks a submission with no verdict (or "TESTING") while it is still being judged.
const isPendingSub = (s) => !s.verdict || s.verdict === "TESTING";

// New checkpoint = highest FINAL submission id, but never past a submission that is
// still being judged (so it gets re-read next sweep once it has a verdict).
function checkpointFrom(subs, fallback) {
  let maxFinal = 0, minPending = Infinity;
  for (const s of subs) {
    if (isPendingSub(s)) { if (s.id < minPending) minPending = s.id; }
    else if (s.id > maxFinal) maxFinal = s.id;
  }
  const cp = Number.isFinite(minPending) ? Math.min(maxFinal, minPending - 1) : maxFinal;
  return Math.max(fallback, cp);
}

async function fetchUserStatus(handle, count) {
  const res = await axios.get(
    `https://codeforces.com/api/user.status?handle=${encodeURIComponent(handle)}&from=1&count=${count}`,
    { timeout: count > 1000 ? 30000 : 15000 }
  );
  return res.data.result || [];
}

// FULL: rebuild every stored number for this handle from its whole submission history.
async function fullSyncHandle(handle) {
  const enc = encodeURIComponent(handle);
  // Submissions are required; profile + contest count are best-effort so a
  // failure there never blocks the solve-history sync.
  const [subs, userRes, ratingRes] = await Promise.all([
    fetchUserStatus(handle, 10000),
    axios.get(`https://codeforces.com/api/user.info?handles=${enc}`, { timeout: 10000 }).catch(() => null),
    axios.get(`https://codeforces.com/api/user.rating?handle=${enc}`, { timeout: 10000 }).catch(() => null),
  ]);

  let doc = await SolveHistory.findOne({ handle });
  if (!doc) doc = new SolveHistory({ handle, solves: [], totalSolved: 0 });

  const nowSec = Math.floor(Date.now() / 1000);
  const curMonthKey = getISTMonthKey(nowSec);
  const allUniqueKeys = new Set();
  const sevenDaySolves = [];
  let monthSolved = 0, monthPoints = 0, unratedSolved = 0;
  const ratingCounts = {};

  // OLDEST → NEWEST, so each problem's recorded time is its genuine FIRST accepted solve.
  const ordered = subs.slice().sort((a, b) => a.id - b.id);
  for (const s of ordered) {
    if (s.verdict !== "OK" || !s.problem) continue;
    const key = `${s.problem.contestId}-${s.problem.index}`;
    if (allUniqueKeys.has(key)) continue;
    allUniqueKeys.add(key);
    const rating = s.problem.rating || 0;
    const points = calculatePointsForRating(rating);
    if (rating) ratingCounts[rating] = (ratingCounts[rating] || 0) + 1;
    else unratedSolved++;
    if (getISTMonthKey(s.creationTimeSeconds) === curMonthKey) { monthSolved++; monthPoints += points; }
    if (nowSec - s.creationTimeSeconds <= SEVEN_DAYS_SEC) {
      sevenDaySolves.push({ key, rating, points, solvedAt: s.creationTimeSeconds });
    }
  }

  doc.solvedKeys = Array.from(allUniqueKeys);
  doc.totalSolved = allUniqueKeys.size;
  doc.solves = sevenDaySolves;
  doc.monthKey = curMonthKey;
  doc.monthSolved = monthSolved;
  doc.monthPoints = monthPoints;
  doc.ratingCounts = ratingCounts;
  doc.markModified("ratingCounts");
  doc.unratedSolved = unratedSolved;
  const streakStats = computeStreakFromSubs(subs);
  doc.maxStreak = streakStats.max;
  doc.currentStreak = streakStats.current;
  doc.lastAcDay = streakStats.lastAcDay;
  doc.lastSubId = checkpointFrom(subs, 0);

  const cfUser = userRes?.data?.result?.[0];
  if (cfUser) {
    doc.rank = cfUser.rank ?? "newbie";
    doc.maxRating = cfUser.maxRating ?? 0;
    doc.maxRank = cfUser.maxRank ?? "newbie";
    // Establish the rating baseline only if never set (the rating sweep owns
    // all later changes, so announcements are never swallowed here).
    if (doc.rating == null) doc.rating = cfUser.rating ?? 0;
  }
  if (ratingRes?.data?.status === "OK") doc.contests = ratingRes.data.result?.length ?? 0;

  const now = new Date();
  doc.infoSyncedAt = now;
  doc.lastSynced = now;
  doc.lastFullSyncAt = now;
  await doc.save();
}

// INCREMENTAL: apply only submissions newer than the stored checkpoint.
// Returns "ok", or "needs_full" if too much happened since the last sweep to trust a small fetch.
async function incrementalSyncHandle(doc) {
  const handle = doc.handle;
  const since = doc.lastSubId;

  let count = INCR_FETCH_COUNT;
  let subs = await fetchUserStatus(handle, count);
  let fresh = subs.filter((s) => s.id > since);
  if (subs.length === count && fresh.length === subs.length) {
    // every submission we got is new → there may be more behind them
    count = INCR_FETCH_COUNT_BIG;
    subs = await fetchUserStatus(handle, count);
    fresh = subs.filter((s) => s.id > since);
    if (subs.length === count && fresh.length === subs.length) return "needs_full";
  }
  fresh.sort((a, b) => a.id - b.id); // oldest → newest

  const nowSec = Math.floor(Date.now() / 1000);
  const curMonthKey = getISTMonthKey(nowSec);

  // Month rolled over since the last sync → start this month's counters from zero.
  if (doc.monthKey !== curMonthKey) { doc.monthKey = curMonthKey; doc.monthSolved = 0; doc.monthPoints = 0; }

  // Drop solves that aged out of the rolling 7-day window.
  doc.solves = (doc.solves || [])
    .filter((s) => nowSec - s.solvedAt <= SEVEN_DAYS_SEC)
    .map((s) => ({ key: s.key, rating: s.rating, points: s.points, solvedAt: s.solvedAt }));

  const keySet = new Set(doc.solvedKeys || []);
  const ratingCounts = doc.ratingCounts || {};
  const newKeys = [];
  const acDays = new Set();

  for (const s of fresh) {
    if (s.verdict !== "OK" || !s.problem) continue; // pending / wrong answers are skipped
    acDays.add(toISTDateStr(s.creationTimeSeconds)); // streak counts ANY accepted day
    const key = `${s.problem.contestId}-${s.problem.index}`;
    if (keySet.has(key)) continue;                   // already solved before → no new points
    keySet.add(key);
    newKeys.push(key);
    const rating = s.problem.rating || 0;
    const points = calculatePointsForRating(rating);
    if (rating) ratingCounts[rating] = (ratingCounts[rating] || 0) + 1;
    else doc.unratedSolved = (doc.unratedSolved || 0) + 1;
    if (getISTMonthKey(s.creationTimeSeconds) === curMonthKey) {
      doc.monthSolved = (doc.monthSolved || 0) + 1;
      doc.monthPoints = (doc.monthPoints || 0) + points;
    }
    if (nowSec - s.creationTimeSeconds <= SEVEN_DAYS_SEC) {
      doc.solves.push({ key, rating, points, solvedAt: s.creationTimeSeconds });
    }
  }

  if (newKeys.length) {
    if (!doc.solvedKeys) doc.solvedKeys = [];
    for (const k of newKeys) doc.solvedKeys.push(k);
  }
  doc.totalSolved = (doc.solvedKeys || []).length;
  doc.ratingCounts = ratingCounts;
  doc.markModified("ratingCounts");

  // Streak: walk the newly accepted IST days oldest → newest.
  let cur = doc.currentStreak ?? 0;
  let max = doc.maxStreak ?? 0;
  let last = doc.lastAcDay || null;
  for (const d of [...acDays].sort()) {
    if (last == null) cur = 1;
    else if (d <= last) continue; // same day (or older) — nothing to add
    else {
      const diff = Math.round((new Date(d + "T00:00:00Z") - new Date(last + "T00:00:00Z")) / 86400000);
      cur = diff === 1 ? cur + 1 : 1;
    }
    last = d;
    if (cur > max) max = cur;
  }
  doc.currentStreak = cur;
  doc.maxStreak = max;
  doc.lastAcDay = last;

  doc.lastSubId = checkpointFrom(fresh, since);
  const now = new Date();
  doc.infoSyncedAt = now;
  doc.lastSynced = now;
  await doc.save();
  return "ok";
}

async function syncOneHandle(handle) {
  const doc = await SolveHistory.findOne({ handle });
  if (!doc || doc.lastSubId == null) { await fullSyncHandle(handle); return "full"; }
  const r = await incrementalSyncHandle(doc);
  if (r === "needs_full") { await fullSyncHandle(handle); return "full"; }
  return "incr";
}

async function syncSolveHistory(specificHandles) {
  const t0 = Date.now();

  let handles;
  if (specificHandles && specificHandles.length) {
    handles = specificHandles;
  } else {
    const groups = await CFData.find({}).lean();
    handles = [];
    for (const g of groups)
      for (const list of Object.values(g.members || {}))
        for (const h of list)
          if (!handles.includes(h)) handles.push(h);
  }
  if (!handles.length) return;

  // Decide which handles need a full download this time.
  const metaDocs = await SolveHistory.find(
    { handle: { $in: handles } },
    { handle: 1, lastSubId: 1, lastFullSyncAt: 1 }
  ).lean();
  const meta = new Map(metaDocs.map((d) => [d.handle, d]));
  const forceFull = new Set();
  const stale = [];
  const nowMs = Date.now();
  for (const h of handles) {
    const m = meta.get(h);
    if (!m || m.lastSubId == null) { forceFull.add(h); continue; } // new / not migrated yet
    const lastFullMs = m.lastFullSyncAt ? new Date(m.lastFullSyncAt).getTime() : 0;
    if (!specificHandles && nowMs - lastFullMs > FULL_RESYNC_EVERY_MS) stale.push({ handle: h, lastFullMs });
  }
  stale.sort((a, b) => a.lastFullMs - b.lastFullMs); // most overdue first
  for (const m of stale.slice(0, MAX_STALE_FULL_PER_SWEEP)) forceFull.add(m.handle);

  console.log(`🔄 syncSolveHistory: ${handles.length} handle(s) — ${forceFull.size} full download(s), ${handles.length - forceFull.size} incremental`);

  let nFull = 0, nIncr = 0, nFail = 0;
  for (let i = 0; i < handles.length; i += 2) {
    const batch = handles.slice(i, i + 2);
    await Promise.all(batch.map(async (handle) => {
      try {
        let mode;
        if (forceFull.has(handle)) { await fullSyncHandle(handle); mode = "full"; }
        else mode = await syncOneHandle(handle);
        if (mode === "full") nFull++; else nIncr++;
      } catch (e) {
        nFail++;
        console.error(`⚠️ syncSolveHistory failed for ${handle}:`, e.message);
      }
    }));
    if (i + 2 < handles.length) await sleep(SYNC_PAIR_PAUSE_MS);
  }

  console.log(`✅ syncSolveHistory: done — ${nIncr} incremental, ${nFull} full, ${nFail} failed, took ${fmtMs(Date.now() - t0)}`);
}

// One background tick = solve-history sync, THEN the rating check (never both at once —
// running them together doubled the load on Codeforces and caused the 429 storm).
// A tick is skipped if the previous one is still running.
let sweepRunning = false;
async function runBackgroundSweep() {
  if (sweepRunning) {
    console.log("⏭️ [SWEEP] previous sweep still running — skipping this tick");
    return;
  }
  sweepRunning = true;
  const t0 = Date.now();
  try {
    await syncSolveHistory();
    if (activeSock) await checkRatingChangesAndAnnounce(activeSock);
  } catch (e) {
    console.error("❌ [SWEEP] error:", e.message);
  } finally {
    sweepRunning = false;
    console.log(`🏁 [SWEEP] finished in ${fmtMs(Date.now() - t0)}`);
  }
}

// ─── Helpers ──────────────────────────────────────────────────────────────────
function rankEmoji(rank) {
  if (!rank) return "⚫";
  const r = rank.toLowerCase();
  if (r.includes("legendary"))                                   return "👑";
  if (r.includes("international") && r.includes("grandmaster")) return "🔴";
  if (r.includes("grandmaster"))                                 return "🔴";
  if (r.includes("international") && r.includes("master"))      return "🟠";
  if (r.includes("candidate"))                                   return "🟣";
  if (r.includes("master"))                                      return "🟠";
  if (r.includes("expert"))                                      return "💙";
  if (r.includes("specialist"))                                  return "🩵";
  if (r.includes("pupil"))                                       return "🟢";
  return "⚫";
}

function streakFire(days) {
  if (days >= 30) return "🔥🔥🔥🔥";
  if (days >= 15) return "🔥🔥🔥";
  if (days >= 8)  return "🔥🔥";
  if (days >= 1)  return "🔥";
  return "💤";
}

// ─── Express ──────────────────────────────────────────────────────────────────
const app = express();
app.get("/", (req, res) => res.send("✅ CF WhatsApp Bot is running!"));
app.get("/ping", (req, res) => res.send("🏓 Pong!"));
app.get("/qr", async (req, res) => {
  if (!latestQR)
    return res.send(`<html><body style="font-family:sans-serif;text-align:center;padding:40px;background:#0a0a0a;color:#fff"><h2>✅ Bot is connected!</h2></body></html>`);
  try {
    const qrImg = await QRCode.toDataURL(latestQR);
    res.send(`<html><head><meta http-equiv="refresh" content="20"><meta name="viewport" content="width=device-width,initial-scale=1"></head>
    <body style="background:#0a0a0a;color:#fff;font-family:sans-serif;text-align:center;padding:40px">
    <h2 style="color:#0f0">📱 Scan with WhatsApp</h2>
    <img src="${qrImg}" style="width:280px;height:280px;border:8px solid #fff;border-radius:12px"/>
    <p style="color:#aaa">WhatsApp → Linked Devices → Link a Device</p>
    <p style="color:#555;font-size:12px">Auto-refreshes every 20s</p></body></html>`);
  } catch (e) { res.status(500).send("QR Error: " + e.message); }
});
const PORT = process.env.PORT || 3000;
app.listen(PORT, () => console.log(`🌐 Express server on port ${PORT}`));

// ─── Bot ──────────────────────────────────────────────────────────────────────
// `activeSock` always points at the CURRENT live connection. Cron jobs read
// from this instead of closing over a specific `sock` instance, so a
// reconnect can never leave a duplicate, dead-socket interval running.
let activeSock = null;
let cronJobsStarted = false;

function startCronJobs() {
  if (cronJobsStarted) return; // guarantees these intervals are created exactly once for the process lifetime
  cronJobsStarted = true;
  console.log("✅ Cron jobs started (single instance — survives reconnects)");
  setInterval(() => {
    console.log(`💓 [HEARTBEAT] socket=${activeSock ? "open" : "NONE"} | messages received in last 5 min: ${msgsSeen} | ${istNow()}`);
    msgsSeen = 0;
  }, 5 * 60 * 1000);
  setInterval(loadAllowedGroups, 2 * 60 * 1000); // re-read GroupAccess statuses from MongoDB every 2 min
  setInterval(() => { if (activeSock) checkAndSendReminders(activeSock); }, 10 * 60 * 1000);
  setInterval(() => { if (activeSock) checkAndAnnounceWinner(activeSock); }, 5 * 60 * 1000);
  setInterval(() => { runBackgroundSweep(); }, 12 * 60 * 1000); // sync, then rating check; skipped if still running
}

async function startBot() {
  console.log("🧾 Build: cmd-logging v5 (incremental sync)");
  const { state, saveCreds } = await useMongoAuthState();
  await loadAllowedGroups();
  const { version } = await fetchLatestBaileysVersion();
  const sock = makeWASocket({ version, auth: state, printQRInTerminal: false, logger: pino({ level: "silent" }) });

  sock.ev.on("creds.update", saveCreds);

  sock.ev.on("connection.update", async (update) => {
    const { connection, lastDisconnect, qr } = update;
    if (qr) {
      latestQR = qr;
      qrcode.generate(qr, { small: true });
      console.log("📱 QR ready! Visit /qr on your Render URL.");
    }
    if (connection === "close") {
      const code = lastDisconnect?.error?.output?.statusCode;
      console.log(`🔌 [CONNECTION CLOSED] status=${code ?? "unknown"} reason="${lastDisconnect?.error?.message || "n/a"}" | ${istNow()}`);
      if (activeSock === sock) activeSock = null; // this socket is dead, stop routing cron jobs to it
      const shouldReconnect = lastDisconnect?.error?.output?.statusCode !== DisconnectReason.loggedOut;
      if (shouldReconnect) setTimeout(startBot, 3000);
      else console.log("Logged out. Clear AuthState from MongoDB.");
    }
    if (connection === "open") {
      latestQR = null;
      activeSock = sock;
      console.log("✅ CF Bot is ready!");

      console.log("🚀 Running immediate reminder check...");
      checkAndSendReminders(sock);

      console.log("🚀 Running immediate solve-history sync + rating check (one after the other)...");
      runBackgroundSweep();

      setTimeout(() => {
        if (activeSock !== sock) return; // a newer connection has since taken over
        console.log("🔄 Running startup reminder check (delayed)...");
        checkAndSendReminders(sock);
      }, 30000);

      startCronJobs();
      setTimeout(() => { if (activeSock) checkAndAnnounceWinner(activeSock); }, 2 * 60 * 1000);
    }
  });

  sock.ev.on("messages.upsert", async ({ messages, type }) => {
    if (type !== "notify" && type !== "append") return;
    if (type === "append") {
      // "append" = messages WhatsApp held while the bot was offline/reconnecting.
      // Answer recent commands from it; ignore old ones (don't reply to stale chat history).
      const nowSec = Math.floor(Date.now() / 1000);
      const keep = [];
      for (const m of messages) {
        const t = m.message ? extractText(m.message) : "";
        if (!t.startsWith("//")) continue;
        const age = nowSec - msgTimestampSec(m);
        if (Number.isFinite(age) && age <= CATCHUP_MAX_AGE_SEC) {
          console.log(`📬 [CATCH-UP] "${t.slice(0, 60)}" was queued while offline (${age}s old) — processing | ${istNow()}`);
          keep.push(m);
        } else {
          console.log(`📭 [SKIPPED] "${t.slice(0, 60)}" arrived in an offline batch but is too old (${Number.isFinite(age) ? age + "s" : "unknown age"}) | ${istNow()}`);
        }
      }
      messages = keep;
      if (!messages.length) return;
    }
    msgsSeen += messages.length;
    for (const msg of messages) {
      if (!msg.message) {
        // Group join/leave events carry a stub type and no content — normal, stay quiet.
        // BUT undecryptable messages ALSO arrive as an empty message with stub type 2
        // (CIPHERTEXT, a.k.a. "Waiting for this message"), so those must be logged.
        const stub = msg.messageStubType;
        if (!stub || stub === 2) {
          console.log(`📭 [NO-CONTENT] ${stub === 2 ? "UNDECRYPTABLE (CIPHERTEXT) message" : "empty message"} in ${shortId(msg.key?.remoteJid)} from ${shortId(msg.key?.participant)} ${(msg.messageStubParameters || []).join(" ").slice(0, 120)} | ${istNow()}`);
        }
        continue;
      }
      const chatId = msg.key.remoteJid;
      if (!chatId) continue;

      // Since the bot number and owner number are the same WhatsApp account,
      // msg.key.fromMe is true for the owner's own messages too.
      // We must NOT skip fromMe entirely — instead only skip fromMe messages
      // that come from group chats (those are the bot's own outgoing replies).
      // Owner DMs (fromMe in a private chat) must always be processed.
      const isFromMe = msg.key.fromMe;
      const isGroup = chatId.endsWith("@g.us");

      const body = extractText(msg.message);
      if (!body.startsWith("//")) continue; // not a command — ignore silently (normal chat)

      const mid = msg.key.id;
      if (mid) {
        if (handledMsgIds.has(mid)) continue; // already handled (e.g. re-delivered after reconnect)
        handledMsgIds.add(mid);
        if (handledMsgIds.size > 2000) handledMsgIds.clear();
      }

      if (isFromMe && isGroup) {
        // Skip bot's own group replies (and the linked account's own messages).
        console.log(`🙈 [IGNORED] "${body.slice(0, 60)}" — sent from the bot's own account (fromMe) in a group | ${istNow()}`);
        continue;
      }

      const senderId = msg.key.participant || msg.key.remoteJid;
      const command = body.toLowerCase();
      const reply = (text) => sock.sendMessage(chatId, { text }, { quoted: msg });

      // WhatsApp DMs are no longer used for access control at all — skip them.
      if (!isGroup) {
        console.log(`🙈 [IGNORED] "${body.slice(0, 60)}" — DM from ${shortId(senderId)} (bot only works in groups) | ${istNow()}`);
        continue;
      }

      // Never block a command on a WhatsApp metadata lookup: use the cached name if we have it,
      // and warm the cache in the background for next time.
      const groupLabel = groupNameCache.get(chatId) || shortId(chatId);
      getGroupNameCached(sock, chatId).catch(() => {});
      console.log(`📥 [CMD] "${body.slice(0, 80)}" | group: ${groupLabel} (${shortId(chatId)}) | from: ${shortId(senderId)} | ${istNow()}`);

      // ── Group access gate ──────────────────────────────────────────────────
      // Unapproved groups get no replies at all — just a "pending" record
      // written to MongoDB's `groupaccesses` collection. Access is granted or
      // blocked ONLY by editing the `status` field in MongoDB directly
      // (allowedGroupsCache re-syncs from Mongo every 2 min — see setInterval
      // in startCronJobs). No `// allow` / `// block` commands work anymore.
      if (!isGroupAllowed(chatId)) {
        const accessNow = await handleUnapprovedGroup(sock, chatId, senderId);
        if (accessNow !== "allowed") {
          console.log(`🚫 [BLOCKED] "${body.slice(0, 60)}" — group "${groupLabel}" (${chatId}) status in MongoDB is "${accessNow}", not "allowed". No reply sent.`);
          continue;
        }
        console.log(`🔓 [ACCESS] group "${groupLabel}" is "allowed" in MongoDB — cache updated instantly, processing command.`);
      }

      const groupData = await getGroupData(chatId);
      if (!groupData.members) groupData.members = {};

      const cmdStartedAt = Date.now();
      let cmdFailed = false;

      try {

        // ── // add ───────────────────────────────────────────────────────────
        if (command.startsWith("// add ")) {
          const args = body.slice(7).trim().split(/\s+/).filter(Boolean);
          if (!args.length) { await reply("❌ Usage: `// add <cf_handle>`\nOr multiple: `// add h1 h2 h3`"); continue; }
          if (!groupData.members[senderId]) groupData.members[senderId] = [];
          const results = [];
          const newlyAdded = [];
          let added = 0, failed = 0;
          for (const h of args) {
            await sleep(300);
            const userInfo = await getCFUser(h);
            if (!userInfo) { results.push(`❌ *${h}* — not found`); failed++; continue; }
            if (groupData.members[senderId].includes(userInfo.handle)) {
              results.push(`ℹ️ *${userInfo.handle}* — already added`); continue;
            }
            groupData.members[senderId].push(userInfo.handle);
            results.push(`✅ ${rankEmoji(userInfo.rank)} *${userInfo.handle}* — ${userInfo.rating ?? "Unrated"} (${userInfo.rank})`);
            newlyAdded.push(userInfo.handle);
            added++;
          }
          await saveGroupData(chatId, groupData);
          // Fire-and-forget: don't make the registration reply wait on CF's
          // submissions endpoint. Same batch-of-2 pacing as every other sync,
          // it just runs against a 1-3 handle list here instead of the whole group.
          if (newlyAdded.length) syncSolveHistory(newlyAdded);
          let text = `*Registration Results:*\n\n` + results.join("\n");
          if (args.length > 1) text += `\n\n👥 ${added} added${failed ? `, ${failed} failed` : ""}`;
          if (newlyAdded.length) text += `\n\n⏳ _Fetching solve history for ${newlyAdded.length > 1 ? "these handles" : "this handle"} — \`// delta7\` and \`// totals\` will be ready shortly._`;
          await reply(text);
        }

        // ── // rating ──────────────────────────────────────────────────────
        else if (command === "// rating") {
          const handles = getAllHandles(groupData);
          if (!handles.length) { await reply("📭 No one registered yet!\nUse `// add your_cf_id` to join."); continue; }
          const users = await getCFUsers(handles);
          if (!users.length) { await reply("❌ Failed to fetch. Try again."); continue; }
          users.sort((a, b) => (b.rating ?? -1) - (a.rating ?? -1));
          let text = `🏆 *CF Leaderboard*\n${"─".repeat(28)}\n`;
          users.forEach((u, i) => {
            const medal = i === 0 ? "🥇" : i === 1 ? "🥈" : i === 2 ? "🥉" : `  ${i + 1}.`;
            text += `${medal} ${rankEmoji(u.rank)} *${u.handle}* — ${u.rating ?? "Unrated"}\n`;
          });
          text += `${"─".repeat(28)}\n👥 Total: ${users.length} members`;
          await reply(text);
        }

        // ── // myrating ──────────────────────────────────────────────────
        else if (command === "// myrating") {
          const myHandles = groupData.members[senderId] || [];
          if (!myHandles.length) { await reply("❌ Not registered!\nUse `// add your_cf_id` first."); continue; }
          const users = await getCFUsers(myHandles);
          if (!users.length) { await reply("❌ Failed to fetch. Try again."); continue; }
          let text = `👤 *Your CF Profiles:*\n\n`;
          for (const u of users)
            text += `${rankEmoji(u.rank)} *${u.handle}*\n   📊 Rating: *${u.rating ?? "Unrated"}*\n   🏅 Rank: ${u.rank}\n   🚀 Max: ${u.maxRating ?? "N/A"} (${u.maxRank})\n\n`;
          await reply(text.trim());
        }

        // ── // upcoming ──────────────────────────────────────────────────
        else if (command === "// upcoming") {
          const [cf, lc, cc, at] = await Promise.all([
            getCFUpcoming(),
            getLeetCodeUpcoming(),
            getCodeChefUpcoming(),
            getAtCoderUpcoming(),
          ]);

          const grouped = {};
          const all = [...cf, ...lc, ...cc, ...at];
          for (const c of all) {
            if (!grouped[c.platform]) grouped[c.platform] = [];
            grouped[c.platform].push(c);
          }
          for (const platform of Object.keys(grouped)) {
            grouped[platform].sort((a, b) => a.startTimeSeconds - b.startTimeSeconds);
          }

          const platformOrder = ["Codeforces", "LeetCode", "CodeChef", "AtCoder"];
          let text = `📅 *Upcoming Contests*\n${"─".repeat(28)}\n\n`;
          let anyContest = false;
          for (const platform of platformOrder) {
            const contests = grouped[platform] || [];
            if (contests.length === 0) continue;
            anyContest = true;
            const emoji = platform === "Codeforces" ? "🔵" :
                          platform === "CodeChef" ? "🟤" :
                          platform === "LeetCode" ? "🟡" :
                          platform === "AtCoder" ? "🟣" : "⚪";
            text += `${emoji} *${platform}*\n`;
            contests.slice(0, 8).forEach((c) => {
              text += `  • *${c.name}*\n    🕐 ${formatIST(c.startTimeSeconds)}\n    ⏱ ${formatDuration(c.durationSeconds)}\n    🔗 ${c.url}\n\n`;
            });
          }
          if (!anyContest) text += `😴 No upcoming contests right now.`;
          await reply(text.trim());
        }

        // ── // solved ──────────────────────────────────────────────────
        else if (command === "// solved") {
          const handles = getAllHandles(groupData);
          if (!handles.length) {
            await reply("📭 No members registered.\nUse `// add your_cf_id` to join.");
            continue;
          }

          let solvedContests = [];
          let isLive = false;
          try {
            const list = await getCFContestList();
            const sorted = list.sort((a, b) => b.startTimeSeconds - a.startTimeSeconds);
            const running = sorted.find(c => c.phase === "CODING");
            if (running) {
              const stripDiv = name => name.replace(/\s*Div\.\s*\d+/i, '').replace(/\s*\(Div\.\s*\d+\)/i, '').trim();
              const paired = sorted.filter(c =>
                c.phase === "CODING" &&
                stripDiv(c.name) === stripDiv(running.name)
              );
              solvedContests = paired.length > 1 ? paired : [running];
              isLive = true;
            } else {
              solvedContests = await getRecentFinishedContests();
            }
          } catch (e) {
            console.error("Error fetching contest list:", e.message);
          }

          if (!solvedContests.length) {
            await reply(`⚠️ Could not detect the latest contest automatically.\nPlease use \`// contest <id>\` manually.`);
            continue;
          }

          for (const contest of solvedContests) {
            const result = await getContestStandings(contest.id, handles);
            if (!result.success) {
              await reply(`❌ Failed to fetch standings for *${contest.name}*: ${result.error}`);
              continue;
            }

            const isLiveContest = result.phase === 'CODING';
            const output = formatContestStandings(result.results, result.totalProblems, isLiveContest, contest);

            let promoText = "";
            if (!isLiveContest) {
              const { ready, promoted } = await getContestPromotions(contest.id, handles);
              if (ready && promoted.length) {
                promoText += `\n\n🎉 *Rank-Ups!*\n${"─".repeat(28)}\n`;
                for (const p of promoted) {
                  promoText += `${rankEmoji(p.newRank)} *${p.handle}*: ${p.oldRank} → *${p.newRank}* (${p.oldRating}→${p.newRating}, ${p.delta >= 0 ? '+' : ''}${p.delta}) 🚀\n`;
                }
              } else if (!ready) {
                promoText += `\n\n⏳ _Ratings not finalized by Codeforces yet — rank-ups, if any, will show once they're published._`;
              }
            }

            await reply(output + promoText + `\n\n🔗 https://codeforces.com/contest/${contest.id}`);
          }
        }

        // ── // suggest ─────────────────────────────────────────────────────
        else if (command.startsWith("// suggest")) {
          const arg = body.slice(10).trim();
          const rating = parseInt(arg, 10);

          if (!arg || isNaN(rating) || rating < 800 || rating > 3500 || rating % 100 !== 0) {
            await reply(
              "❌ Usage: `// suggest <rating>`\n" +
              "Rating must be a multiple of 100, between 800 and 3500.\n" +
              "Example: `// suggest 1800`"
            );
            continue;
          }

          const problem = await getRandomProblemByRating(rating);
          if (!problem) {
            await reply(`❌ Couldn't find any problem near rating ${rating}. Try a different value.`);
            continue;
          }

          const link = `https://codeforces.com/problemset/problem/${problem.contestId}/${problem.index}`;
          const note = problem.rating !== rating ? `\n_(closest match — exact ${rating} not found right now)_` : "";

          await reply(
            `🎯 *${problem.name}*\n` +
            `⭐ Rating: ${problem.rating}\n` +
            `🔗 ${link}${note}`
          );
        }

        // ── // contest ──────────────────────────────────────────────────
        else if (command.startsWith("// contest ")) {
          const input = body.slice(10).trim();
          if (!input) {
            await reply("❌ Usage: `// contest <contest_id>` or `// contest <contest_url>`\nExample: `// contest 1790` or `// contest https://codeforces.com/contest/1790`");
            continue;
          }
          let contestId = null;
          const urlMatch = input.match(/codeforces\.com\/contest\/(\d+)/i);
          if (urlMatch) {
            contestId = urlMatch[1];
          } else if (/^\d+$/.test(input)) {
            contestId = input;
          } else {
            await reply("❌ Invalid format. Provide a contest ID (e.g., `1790`) or a Codeforces contest URL.");
            continue;
          }

          const handles = getAllHandles(groupData);
          if (!handles.length) {
            await reply("📭 No members registered.\nUse `// add your_cf_id` to join.");
            continue;
          }

          let contestInfo = null;
          try {
            const list = await getCFContestList();
            const found = list.find(c => c.id == contestId);
            if (found) contestInfo = found;
          } catch (e) {
            console.error("Error fetching contest list:", e.message);
          }

          if (!contestInfo) {
            contestInfo = await getContestInfo(contestId);
            if (!contestInfo || !contestInfo.startTimeSeconds) {
              await reply(`❌ Could not fetch contest ${contestId}. Codeforces API may be down or contest does not exist.\nPlease try again later.`);
              continue;
            }
          }

          const result = await getContestStandings(contestId, handles);
          if (!result.success) {
            await reply(`❌ Failed to fetch standings: ${result.error}`);
            continue;
          }

          const isLiveContest = result.phase === 'CODING';
          const output = formatContestStandings(result.results, result.totalProblems, isLiveContest, contestInfo);
          await reply(`${output}\n\n🔗 https://codeforces.com/contest/${contestId}`);
        }

        // ── // today ─────────────────────────────────────────────────────
        else if (command.startsWith("// today ")) {
          const url = body.slice(9).trim();
          if (!url) {
            await reply("❌ Usage: `// today <problem_url>`\nExample: `// today https://codeforces.com/contest/1790/problem/D`");
            continue;
          }
          const match = url.match(/codeforces\.com\/(?:contest|problemset\/problem)\/(\d+)\/problem?\/([A-Z0-9]+)/i);
          if (!match) {
            await reply("❌ Invalid Codeforces problem URL.\nExamples:\n`https://codeforces.com/contest/1790/problem/D`\n`https://codeforces.com/problemset/problem/1790/D`");
            continue;
          }
          const contestId = match[1];
          const problemIndex = match[2].toUpperCase();
          const handles = getAllHandles(groupData);
          if (!handles.length) {
            await reply("📭 No members registered.\nUse `// add your_cf_id` to join.");
            continue;
          }
          const IST_OFFSET_MS = 5.5 * 60 * 60 * 1000;
          const todayIST = new Date(Date.now() + IST_OFFSET_MS);
          todayIST.setHours(0, 0, 0, 0);
          const todayStartIST = todayIST.getTime();
          const solvedToday = [];
          for (let i = 0; i < handles.length; i += 2) {
            const batch = handles.slice(i, i + 2);
            const batchResults = await Promise.all(batch.map(async (handle) => {
              try {
                const res = await axios.get(
                  `https://codeforces.com/api/user.status?handle=${handle}&from=1&count=20`,
                  { timeout: 10000 }
                );
                const subs = res.data.result || [];
                let solved = false;
                for (const s of subs) {
                  if (s.verdict === "OK" && s.problem) {
                    const subTimeIST = s.creationTimeSeconds * 1000 + IST_OFFSET_MS;
                    if (subTimeIST >= todayStartIST) {
                      if (s.problem.contestId == contestId && s.problem.index.toUpperCase() === problemIndex) {
                        solved = true;
                        break;
                      }
                    }
                  }
                }
                return { handle, solved };
              } catch {
                return { handle, solved: false };
              }
            }));
            for (const result of batchResults) {
              if (result.solved) {
                solvedToday.push(result.handle);
              }
            }
            if (i + 2 < handles.length) await sleep(1500);
          }
          let text = `📊 *Problem: ${contestId}${problemIndex}*\n`;
          text += `📅 Today's Solves (IST)\n`;
          text += `${"─".repeat(28)}\n\n`;
          if (solvedToday.length === 0) {
            text += `😴 No one solved this problem today.`;
          } else {
            text += `✅ *Solved today:*\n`;
            solvedToday.forEach((h, i) => {
              text += `  ${i + 1}. *${h}*\n`;
            });
          }
          text += `\n🔗 ${url}`;
          await reply(text.trim());
        }

        // ── // yesterday ─────────────────────────────────────────────────
        else if (command.startsWith("// yesterday ")) {
          const url = body.slice(13).trim();
          if (!url) {
            await reply("❌ Usage: `// yesterday <problem_url>`\nExample: `// yesterday https://codeforces.com/contest/1790/problem/D`");
            continue;
          }
          const match = url.match(/codeforces\.com\/(?:contest|problemset\/problem)\/(\d+)\/problem?\/([A-Z0-9]+)/i);
          if (!match) {
            await reply("❌ Invalid Codeforces problem URL.\nExamples:\n`https://codeforces.com/contest/1790/problem/D`\n`https://codeforces.com/problemset/problem/1790/D`");
            continue;
          }
          const contestId = match[1];
          const problemIndex = match[2].toUpperCase();
          const handles = getAllHandles(groupData);
          if (!handles.length) {
            await reply("📭 No members registered.\nUse `// add your_cf_id` to join.");
            continue;
          }
          const IST_OFFSET_MS = 5.5 * 60 * 60 * 1000;
          const todayIST = new Date(Date.now() + IST_OFFSET_MS);
          todayIST.setHours(0, 0, 0, 0);
          const todayStartIST = todayIST.getTime();
          const yesterdayStartIST = todayStartIST - 24 * 60 * 60 * 1000;
          const solvedYesterday = [];
          for (let i = 0; i < handles.length; i += 2) {
            const batch = handles.slice(i, i + 2);
            const batchResults = await Promise.all(batch.map(async (handle) => {
              try {
                const res = await axios.get(
                  `https://codeforces.com/api/user.status?handle=${handle}&from=1&count=40`,
                  { timeout: 10000 }
                );
                const subs = res.data.result || [];
                let solved = false;
                for (const s of subs) {
                  if (s.verdict === "OK" && s.problem) {
                    const subTimeIST = s.creationTimeSeconds * 1000 + IST_OFFSET_MS;
                    if (subTimeIST >= yesterdayStartIST && subTimeIST < todayStartIST) {
                      if (s.problem.contestId == contestId && s.problem.index.toUpperCase() === problemIndex) {
                        solved = true;
                        break;
                      }
                    }
                  }
                }
                return { handle, solved };
              } catch {
                return { handle, solved: false };
              }
            }));
            for (const result of batchResults) {
              if (result.solved) {
                solvedYesterday.push(result.handle);
              }
            }
            if (i + 2 < handles.length) await sleep(1500);
          }
          let text = `📊 *Problem: ${contestId}${problemIndex}*\n`;
          text += `📅 Yesterday's Solves (IST)\n`;
          text += `${"─".repeat(28)}\n\n`;
          if (solvedYesterday.length === 0) {
            text += `😴 No one solved this problem yesterday.`;
          } else {
            text += `✅ *Solved yesterday:*\n`;
            solvedYesterday.forEach((h, i) => {
              text += `  ${i + 1}. *${h}*\n`;
            });
          }
          text += `\n🔗 ${url}`;
          await reply(text.trim());
        }

        // ── // streak ──────────────────────────────────────────────────
        else if (command.startsWith("// streak")) {
          const arg = body.slice(9).trim().split(/\s+/)[0];
          if (!arg) { await reply("❌ Usage: `// streak <cf_handle>`\nExample: `// streak tourist`"); continue; }
          // Stored data first; live API only if the handle isn't stored/stale.
          const sInfo = await getUserInfoSmart(arg);
          let streak = null;
          if (sInfo && sInfo.currentStreak != null && sInfo.maxStreak != null) {
            streak = { current: sInfo.currentStreak, max: sInfo.maxStreak };
          } else {
            streak = await getCFStreak(arg); // last resort: submissions call failed in the live path
          }
          if (!streak) { await reply(`❌ Could not fetch *${arg}*. Check handle and try again.`); continue; }
          const curFire = streakFire(streak.current);
          const maxFire = streakFire(streak.max);
          let text = `🔥 *Streak — ${sInfo?.handle || arg}*\n${"─".repeat(28)}\n\n`;
          text += `${curFire} Current Streak: *${streak.current} days*\n`;
          text += `🏆 Max Streak Ever: *${streak.max} days* ${maxFire}\n`;
          if (streak.current === 0) text += `\n💤 No active streak.\n💪 Solve a problem today to start one!`;
          else if (streak.current >= 30) text += `\n🚀 Incredible! Keep it going!`;
          else if (streak.current >= 15) text += `\n💪 Great streak! Don't break it!`;
          else if (streak.current >= 7) text += `\n⭐ One week+ streak!`;
          else text += `\n📈 Good start! Keep solving daily!`;
          await reply(text);
        }

        // ── // info ──────────────────────────────────────────────────
        else if (command === "// info" || command.startsWith("// info ")) {
          const arg = body.slice(7).trim().split(/\s+/)[0];
          if (!arg) { await reply("❌ Usage: `// info <cf_handle>`\nExample: `// info tourist`"); continue; }
          const info = await getUserInfoSmart(arg);
          if (!info) { await reply(`❌ Could not fetch *${arg}*. Check handle and try again.`); continue; }

          const rankName = info.rating ? titleCase(info.rank) : "Unrated";
          let text = `👤 *${info.handle}*\n${"─".repeat(28)}\n\n`;
          text += `${rankEmoji(rankName)} Rank: *${rankName}*\n`;
          text += `📊 Rating: *${info.rating ?? "Unrated"}*\n`;
          text += `🚀 Max Rating: *${info.maxRating ?? "N/A"}*${info.maxRating ? ` (${titleCase(info.maxRank)})` : ""}\n`;
          text += `🏁 Contests: *${info.contests ?? "N/A"}*\n`;
          if (info.currentStreak != null && info.maxStreak != null) {
            text += `${streakFire(info.currentStreak)} Streak: *${info.currentStreak} days* (Max: *${info.maxStreak} days*)\n`;
          }
          text += `\n`;
          text += `✅ Total Solved: *${info.totalSolved ?? "N/A"}*\n\n`;
          if (info.ratingCounts) {
            // Group the exact-rating counts into display buckets
            const b = {};
            for (const range of RATING_RANGES) b[rangeLabel(range)] = 0;
            for (const [r, n] of Object.entries(info.ratingCounts)) {
              for (const range of RATING_RANGES) {
                if (inRange(Number(r), range)) { b[rangeLabel(range)] += n; break; }
              }
            }
            const maxCount = Math.max(...Object.values(b), 1);
            const bar = (n) => "█".repeat(Math.round((n / maxCount) * 12)) + "░".repeat(12 - Math.round((n / maxCount) * 12));
            text += `📈 *By Rating:*\n`;
            for (const range of RATING_RANGES) {
              const label = rangeLabel(range);
              const count = b[label] || 0;
              text += `  ${label.padEnd(9, " ")}: ${bar(count)} *${count}*\n`;
            }
            if (info.unratedSolved > 0) text += `  ${"Unrated".padEnd(9, " ")}: *${info.unratedSolved}*\n`;
          }
          await reply(text.trim());
        }

        // ── // compare ──────────────────────────────────────────────────
        else if (command.startsWith("// compare")) {
          const args = body.slice(10).trim().split(/\s+/).filter(Boolean);
          if (args.length !== 2) { await reply("❌ Usage: `// compare <cf_id1> <cf_id2>`\nExample: `// compare tourist jiangly`"); continue; }
          const [h1, h2] = args;
          // Stored data first (instant); live API only for handles not stored/stale.
          const [info1, info2] = await Promise.all([
            getUserInfoSmart(h1),
            getUserInfoSmart(h2),
          ]);
          if (!info1) { await reply(`❌ Could not fetch *${h1}*. Check the handle and try again.`); continue; }
          if (!info2) { await reply(`❌ Could not fetch *${h2}*. Check the handle and try again.`); continue; }
          const r1 = info1.rating ?? -1;
          const r2 = info2.rating ?? -1;
          const s1 = info1.totalSolved || 0;
          const s2 = info2.totalSolved || 0;
          const c1 = info1.contests || 0;
          const c2 = info2.contests || 0;
          // maxStreak is only null if the live fetch's submissions call failed
          const m1 = info1.maxStreak ?? (await getCFStreak(h1))?.max ?? 0;
          const m2 = info2.maxStreak ?? (await getCFStreak(h2))?.max ?? 0;
          const rank1 = info1.rating ? titleCase(info1.rank) : "Unrated";
          const rank2 = info2.rating ? titleCase(info2.rank) : "Unrated";
          let text = `⚔️ *${info1.handle}* vs *${info2.handle}*\n${"─".repeat(28)}\n\n`;
          text += `📊 *Rating*\n`;
          text += `  ${rankEmoji(rank1)} ${info1.handle}: *${info1.rating ?? "Unrated"}* (${rank1})\n`;
          text += `  ${rankEmoji(rank2)} ${info2.handle}: *${info2.rating ?? "Unrated"}* (${rank2})\n`;
          text += `  ${r1 === r2 ? "🤝 Tie" : r1 > r2 ? `🏆 ${info1.handle}` : `🏆 ${info2.handle}`}\n\n`;
          text += `✅ *Total Solved*\n`;
          text += `  ${info1.handle}: *${s1}*\n`;
          text += `  ${info2.handle}: *${s2}*\n`;
          text += `  ${s1 === s2 ? "🤝 Tie" : s1 > s2 ? `🏆 ${info1.handle}` : `🏆 ${info2.handle}`}\n\n`;
          text += `🏁 *Contests Participated*\n`;
          text += `  ${info1.handle}: *${c1}*\n`;
          text += `  ${info2.handle}: *${c2}*\n`;
          text += `  ${c1 === c2 ? "🤝 Tie" : c1 > c2 ? `🏆 ${info1.handle}` : `🏆 ${info2.handle}`}\n\n`;
          text += `🔥 *Max Streak*\n`;
          text += `  ${info1.handle}: *${m1} days*\n`;
          text += `  ${info2.handle}: *${m2} days*\n`;
          text += `  ${m1 === m2 ? "🤝 Tie" : m1 > m2 ? `🏆 ${info1.handle}` : `🏆 ${info2.handle}`}`;
          await reply(text.trim());
        }

        // ── // delta7 ──────────────────────────────────────────────────
        else if (command === "// delta7") {
          const handles = getAllHandles(groupData);
          if (!handles.length) { await reply("📭 No members registered.\nUse `// add your_cf_id` to join."); continue; }

          // Zero axios calls, zero sleep() here — all CF fetching happens in
          // the background sync. This is a single in-memory MongoDB read.
          const docs = await SolveHistory.find({ handle: { $in: handles } }, { solvedKeys: 0 }).lean();
          const docByHandle = new Map(docs.map((d) => [d.handle, d]));

          const nowSec = Math.floor(Date.now() / 1000);
          const SEVEN_DAYS_SEC = 7 * 24 * 60 * 60;
          const unsynced = [];
          const results = handles.map((handle) => {
            const doc = docByHandle.get(handle);
            if (!doc) { unsynced.push(handle); return { handle, points: 0, count: 0 }; }
            // Re-filter at read time as a cheap safety net in case the last
            // sync is a few minutes stale — pure in-memory filter, no network.
            const fresh = doc.solves.filter((s) => nowSec - s.solvedAt <= SEVEN_DAYS_SEC);
            const points = fresh.reduce((sum, s) => sum + s.points, 0);
            return { handle, points, count: fresh.length };
          }).sort((a, b) => b.points - a.points || a.count - b.count);

          // ── Monthly highlights (IST calendar month) ──
          // Ignore docs whose monthKey is stale (new month started, not re-synced yet).
          const curMonthKey = getISTMonthKey(nowSec);
          const monthStats = docs
            .filter((d) => d.monthKey === curMonthKey && (d.monthSolved || 0) > 0)
            .map((d) => ({ handle: d.handle, solved: d.monthSolved || 0, pts: d.monthPoints || 0 }));
          const topSolver = monthStats.length
            ? [...monthStats].sort((a, b) => b.solved - a.solved || b.pts - a.pts)[0] : null;
          const topScorer = monthStats.length
            ? [...monthStats].sort((a, b) => b.pts - a.pts || a.solved - b.solved)[0] : null;
          const monthName = MONTH_NAMES[parseInt(curMonthKey.slice(5, 7), 10) - 1];

          const active = results.filter((r) => r.points > 0);

          let text = `📈 *Delta7 (Last 7 Days)*\n${"─".repeat(28)}\n📅 Rolling 7-day points\n\n`;

          if (topSolver && topScorer) {
            text += `🏆 *${monthName} Highlights*\n`;
            text += `🧩 Most solved: *${topSolver.handle}* — ${topSolver.solved} problems (${topSolver.pts} pts)\n`;
            text += `⭐ Most points: *${topScorer.handle}* — ${topScorer.pts} pts (${topScorer.solved} problems)\n\n`;
            text += `${"─".repeat(28)}\n`;
          }

          if (!active.length) {
            text += `😴 No one solved any problems this week!\nStart grinding! 💪`;
          } else {
            active.forEach((r, i) => {
              const medal = i === 0 ? "🥇" : i === 1 ? "🥈" : i === 2 ? "🥉" : `  ${i + 1}.`;
              text += `${medal} *${r.handle}* — ${r.points} pts (${r.count} Q)\n`;
            });
          }

          if (unsynced.length) {
            text += `\n⏳ _New member${unsynced.length > 1 ? "s" : ""} (${unsynced.join(", ")}) will appear after the next sync._`;
          }

          await reply(text.trim());
        }

        // ── // totals ──────────────────────────────────────────────────
        else if (command === "// totals") {
          const handles = getAllHandles(groupData);
          if (!handles.length) { await reply("📭 No members registered.\nUse `// add your_cf_id` to join."); continue; }

          // Pure MongoDB read — zero CF API calls.
          const docs = await SolveHistory.find({ handle: { $in: handles } }, { solvedKeys: 0 }).lean();
          const docByHandle = new Map(docs.map((d) => [d.handle, d]));

          const unsynced = [];
          const results = handles.map((handle) => {
            const doc = docByHandle.get(handle);
            if (!doc || doc.totalSolved == null) { unsynced.push(handle); return { handle, total: 0 }; }
            return { handle, total: doc.totalSolved };
          }).sort((a, b) => b.total - a.total);

          const active = results.filter((r) => r.total > 0);

          let text = `🧠 *All-Time Solved*\n${"─".repeat(28)}\n📚 Total unique problems solved\n\n`;

          if (!active.length) {
            text += `😴 No solve data yet!\nData syncs every 12 minutes after members are added.`;
          } else {
            active.forEach((r, i) => {
              const medal = i === 0 ? "🥇" : i === 1 ? "🥈" : i === 2 ? "🥉" : `  ${i + 1}.`;
              text += `${medal} *${r.handle}* — ${r.total} problems\n`;
            });
          }

          if (unsynced.length) {
            text += `\n⏳ _${unsynced.join(", ")} — syncing soon._`;
          }

          await reply(text.trim());
        }

        // ── // resources ─────────────────────────────────────────────────
        else if (command === "// resources" || command.startsWith("// resources ")) {
          const RESOURCES_QA = [
            {
              q: "How do I start Competitive Programming (CP)?",
              a: "Start with C++ (fast I/O, STL). Learn basic syntax, arrays, loops, functions. Then solve easy Codeforces problems (Div. 4 / Div. 3, rating 800–1200). Consistency beats everything — solve at least 1 problem daily. Don't skip problems; read editorials after a genuine attempt."
            },
            {
              q: "How do I start Data Structures and Algorithms (DSA)?",
              a: "Begin with arrays, strings, recursion, then move to linked lists, stacks, queues, trees, graphs, and dynamic programming. Follow a structured course or playlist (see Q3). Practice each topic on LeetCode or GFG immediately after learning."
            },
            {
              q: "Which is the best playlist for DSA?",
              a: "🎬 Top picks:\n• *Striver's A2Z DSA* (YouTube) — most complete, structured\n• *Abdul Bari* — best for algorithm concepts and intuition\n• *Aditya Verma* — best for DP and recursion\n• *Luv's CP Sheet* — for competitive programming specifically"
            },
            {
              q: "Which is the best book for CP?",
              a: "📚 Top picks:\n• *Competitive Programmer's Handbook* by Antti Laaksonen — free PDF, covers most CP topics\n• *CP3 (Competitive Programming 3)* by Steven Halim — great for ICPC level\n• *Introduction to Algorithms (CLRS)* — if you want deep theoretical understanding"
            },
            {
              q: "Where should I solve practice questions?",
              a: "🖥 Best platforms:\n• *Codeforces* — best for CP, rated contests, huge problem archive\n• *LeetCode* — best for DSA & interviews\n• *AtCoder* — excellent problem quality, great for beginners to advanced\n• *CSES Problem Set* — must-do structured CP problem set\n• *GeeksforGeeks* — good for DSA theory + practice"
            },
            {
              q: "Which topics do I need to know for campus placements?",
              a: "📋 Must-know for placements:\n• Arrays, Strings, Hashing\n• Linked Lists, Stacks, Queues\n• Trees (BST, traversals)\n• Graphs (BFS, DFS, shortest path)\n• Dynamic Programming (basic to medium)\n• Sorting & Searching\n• Recursion & Backtracking\n• OOPs concepts (for CS roles)"
            },
            {
              q: "Which topics are generally asked in technical interviews?",
              a: "💼 Most frequent interview topics:\n• Arrays / Two Pointers / Sliding Window\n• Binary Search\n• Trees & Graphs (BFS/DFS)\n• Dynamic Programming\n• Recursion & Backtracking\n• Hashmaps & Sets\n• System Design (for SDE-2+ roles)\nFocus on LeetCode Medium problems — that's the sweet spot."
            },
            {
              q: "Which is the best DSA question sheet?",
              a: "📝 Top sheets:\n• *Striver's SDE Sheet* — 191 must-do problems, most popular for placements\n• *Blind 75* — 75 curated LeetCode problems, great for FAANG prep\n• *NeetCode 150* — improved version of Blind 75 with video solutions\n• *Love Babbar's 450 DSA Sheet* — comprehensive, good for beginners"
            },
            {
              q: "Which is the best DSA book?",
              a: "📖 Top DSA books:\n• *Data Structures & Algorithms in Python/Java* by Goodrich — academic and thorough\n• *Cracking the Coding Interview* by Gayle McDowell — best for interview prep\n• *CLRS (Introduction to Algorithms)* — gold standard, theory-heavy\n• *The Algorithm Design Manual* by Skiena — great intuition-building"
            },
            {
              q: "Which is the best AI tool for learning new topics and debugging code?",
              a: "🤖 Top AI tools:\n• *Claude (Anthropic)* — best for deep explanations, debugging, and understanding concepts\n• *ChatGPT* — good all-rounder for coding help\n• *GitHub Copilot* — best for in-editor code suggestions\n• *Phind* — search engine built for developers\nFor CP specifically, use AI to understand editorial logic, not to get direct answers."
            },
            {
              q: "Where can I learn advanced and hard topics?",
              a: "🚀 For advanced CP topics:\n• *CP-Algorithms (cp-algorithms.com)* — best reference for advanced algorithms\n• *Codeforces Blogs* — community tutorials on niche topics\n• *USACO Guide* — structured roadmap from beginner to Platinum\n• *AtCoder Educational DP Contest* — 26 DP problems covering all DP types\n• *Errichto & tourist* on YouTube — high-level CP thinking"
            },
            {
              q: "How do I master DSA?",
              a: "🏆 The honest path to mastery:\n1. Learn a topic → immediately solve 5–10 problems on it\n2. Upsolve every contest problem you couldn't solve\n3. Read editorials to learn *how* to think, not just the solution\n4. Track your progress — revisit weak topics monthly\n5. Stay consistent — 6 months of daily practice beats 2 months of cramming\nThere's no shortcut. Volume + reflection = mastery."
            }
          ];

          const arg = body.slice(13).trim();

          if (!arg) {
            // Show list of all 12 questions
            let text = `📚 *CP & DSA Resources*
${"─".repeat(28)}

`;
            text += `_Type_ \`// resources <number>\` _for the answer_

`;
            RESOURCES_QA.forEach((item, i) => {
              text += `*${i + 1}.* ${item.q}
`;
            });
            text += `
${"─".repeat(28)}
_eg. \`// resources 3\` for DSA playlist_`;
            await reply(text.trim());
            continue;
          }

          const num = parseInt(arg);
          if (isNaN(num) || num < 1 || num > RESOURCES_QA.length) {
            await reply(`❌ Please enter a number between 1 and ${RESOURCES_QA.length}.
Example: \`// resources 5\``);
            continue;
          }

          const item = RESOURCES_QA[num - 1];
          let text = `📚 *Q${num}: ${item.q}*
${"─".repeat(28)}

`;
          text += `${item.a}`;
          await reply(text.trim());
        }

        // ── // help ──────────────────────────────────────────────────────
        else if (command === "// help") {
          await reply(
            `⚡ *CF GROUP BOT* ⚡\n` +
            `▰▰▰▰▰▰▰▰▰▰▰▰▰▰▰▰▰\n\n` +
            `🏷 *[ 01 ]  HANDLE MANAGEMENT*\n` +
            `╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌\n\n` +
            `➕ \`// add <cf_id>\`\n   _Register your CF handle_\n\n` +
            `➕ \`// add h1 h2 h3\`\n   _Add multiple handles at once_\n\n` +
            `▰▰▰▰▰▰▰▰▰▰▰▰▰▰▰▰▰\n\n` +
            `🏷 *[ 02 ]  LEADERBOARDS & STATS*\n` +
            `╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌\n\n` +
            `📊 \`// rating\`\n   _Group ranking by CF rating_\n\n` +
            `📈 \`// delta7\`\n   _Rolling 7-day points (Δ7)_\n\n` +
            `🧠 \`// totals\`\n   _All-time problems solved leaderboard_\n\n` +
            `🎯 \`// myrating\`\n   _Your current rating & rank_\n\n` +
            `🔥 \`// streak <cf_id>\`\n   _Current & max daily streak_\n\n` +
            `🧠 \`// info <cf_id>\`\n   _Full profile & solve stats_\n\n` +
            `⚔️ \`// compare <id1> <id2>\`\n   _Head-to-head comparison_\n\n` +
            `▰▰▰▰▰▰▰▰▰▰▰▰▰▰▰▰▰\n\n` +
            `🏷 *[ 03 ]  CONTESTS*\n` +
            `╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌\n\n` +
            `📅 \`// upcoming\`\n   _Next CF, LC, CC & AtCoder contests_\n\n` +
            `🧩 \`// solved\`\n   _Who solved what in last contest_\n\n` +
            `🏁 \`// contest <id>\`\n   _Group standings for any contest_\n   _eg. // contest 1790_\n\n` +
            `🎲 \`// suggest <rating>\`\n   _Random CF problem at that rating_\n   _eg. // suggest 1800_\n\n` +
            `▰▰▰▰▰▰▰▰▰▰▰▰▰▰▰▰▰\n\n` +
            `🏷 *[ 04 ]  DAILY TRACKING*\n` +
            `╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌\n\n` +
            `✅ \`// today <url>\`\n   _Who solved a problem today (IST)_\n\n` +
            `✅ \`// yesterday <url>\`\n   _Who solved a problem yesterday (IST)_\n\n` +
            `▰▰▰▰▰▰▰▰▰▰▰▰▰▰▰▰▰\n\n` +
            `🏷 *[ 05 ]  HELP*\n` +
            `╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌\n\n` +
            `📚 \`// resources\`\n   _CP & DSA learning resources_\n\n` +
            `📖 \`// help\`\n   _Show this menu anytime_\n\n` +
            `▰▰▰▰▰▰▰▰▰▰▰▰▰▰▰▰▰\n\n` +
            `✦ *AUTO FEATURES*\n` +
            `╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌╌\n\n` +
            `🥇 *Winner Alert*\n   _Announced live right after_\n   _every CF contest — automatic!_\n\n` +
            `🎉 *Promotion Alert*\n   _Congrats when you rank up!_\n\n` +
            `⏰ *Contest Reminder*\n   _Auto sent 1 day before &_\n   _1 hour before every contest!_\n\n` +
            `▰▰▰▰▰▰▰▰▰▰▰▰▰▰▰▰▰\n` +
            `✦  *Code hard. Rank higher.* 🚀\n` +
            `▰▰▰▰▰▰▰▰▰▰▰▰▰▰▰▰▰`
          );
        }

        // ── anything else starting with "//" ─────────────────────────────
        // No reply (so pasted code comments never spam the group) — just a log line
        // so typos like "// upcomig" or "//delta7" are visible in Render.
        else {
          console.log(`❓ [UNKNOWN] "${body.slice(0, 60)}" — not a recognised command (typo? commands need "// " with a space). No reply sent.`);
        }

      } catch (err) {
        cmdFailed = true;
        console.error(`❌ [ERROR] "${body.slice(0, 60)}" | group: ${groupLabel} | ${err.message}\n${err.stack}`);
        try {
          await reply("❌ Something went wrong. Try again.");
        } catch (replyErr) {
          console.error("❌ [ERROR] Failed to send error reply:", replyErr.message);
        }
      } finally {
        // Runs even when a command used `continue` (usage errors, empty data, etc.)
        console.log(`${cmdFailed ? "⚠️" : "✅"} [DONE] "${body.slice(0, 40)}" | group: ${groupLabel} | ${Date.now() - cmdStartedAt}ms${cmdFailed ? " | FAILED" : ""}`);
      }
    }
  });
}

startBot().catch(console.error);

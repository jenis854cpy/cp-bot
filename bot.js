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
    if (existing?.status === "blocked") return;       // explicitly blocked — stay silent
    if (existing?.status === "pending") return;        // already pending — don't spam-write on every message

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
  } catch (e) {
    console.error("handleUnapprovedGroup error:", e.message);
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
    }).lean();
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

// ─── LIVE RATING PREDICTION (Carrot-style) ───────────────────────────────────
// Uses Codeforces' published rating algorithm: expected rank (seed) from Elo
// win-probabilities, geometric mean with actual rank, binary-search the
// performance rating, then the two standard "sum ≈ 0" corrections.
// All numbers are ESTIMATES and move with every submission / hack.
const DEFAULT_RATING = 1400;                 // seed value for unrated newcomers
const RATED_LIST_TTL = 60 * 60 * 1000;       // refresh the big rating list hourly
const RATED_LIST_RETRY_MS = 3 * 60 * 1000;   // after a failure, wait before retrying
const MIN_PREDICT_PARTICIPANTS = 50;         // tiny contests: skip prediction
let ratedListCache = { map: null, fetchedAt: 0, failedAt: 0 };

async function getRatedListMap() {
  const now = Date.now();
  if (ratedListCache.map && now - ratedListCache.fetchedAt < RATED_LIST_TTL) return ratedListCache.map;
  if (now - ratedListCache.failedAt < RATED_LIST_RETRY_MS) return ratedListCache.map; // stale or null
  try {
    const res = await axios.get('https://codeforces.com/api/user.ratedList?activeOnly=true', {
      timeout: 60000,
      maxContentLength: 200 * 1024 * 1024,
      maxBodyLength: 200 * 1024 * 1024,
    });
    if (res.data?.status !== 'OK' || !Array.isArray(res.data.result)) {
      throw new Error(res.data?.comment || 'bad ratedList response');
    }
    const map = new Map();
    for (const u of res.data.result) {
      if (u && u.handle && typeof u.rating === 'number') map.set(u.handle.toLowerCase(), u.rating);
    }
    ratedListCache = { map, fetchedAt: now, failedAt: 0 };
    console.log(`📈 Rated list loaded: ${map.size} users`);
    return map;
  } catch (e) {
    console.warn(`⚠️ user.ratedList failed: ${e.message}`);
    ratedListCache.failedAt = now;
    return ratedListCache.map; // keep serving the old list if we have one
  }
}

// parts: [{ rating, rank }]  (rank = tie-averaged place, 1-based).
// Returns an array of integer rating deltas, same order as `parts`.
function computeRatingDeltas(parts) {
  const n = parts.length;
  const MIN_R = -1000, MAX_R = 5000, B_MAX = 4999;
  // pw[d + OFF] = 10^(d/400)
  const OFF = 7000;
  const pw = new Float64Array(2 * OFF + 1);
  for (let d = -OFF; d <= OFF; d++) pw[d + OFF] = Math.pow(10, d / 400);

  const clampR = (r) => Math.max(0, Math.min(B_MAX, Math.round(r)));
  const cnt = new Float64Array(B_MAX + 1);
  for (const p of parts) cnt[clampR(p.rating)]++;
  const buckets = [];
  for (let x = 0; x <= B_MAX; x++) if (cnt[x] > 0) buckets.push(x);

  // S[R - MIN_R] = sum over all players j of 1 / (1 + 10^((R - r_j)/400))
  const S = new Float64Array(MAX_R - MIN_R + 1);
  for (let R = MIN_R; R <= MAX_R; R++) {
    let acc = 0;
    for (const x of buckets) acc += cnt[x] / (1 + pw[R - x + OFF]);
    S[R - MIN_R] = acc;
  }

  const delta = new Float64Array(n);
  for (let i = 0; i < n; i++) {
    const ri = clampR(parts[i].rating);
    const seedI = 1 + S[ri - MIN_R] - 0.5;               // expected rank (self excluded)
    const m = Math.sqrt(parts[i].rank * seedI);
    // f(R) = expected rank if player i had rating R (decreasing in R)
    const f = (R) => 1 + S[R - MIN_R] - 1 / (1 + pw[R - ri + OFF]);
    let lo = MIN_R, hi = MAX_R;
    while (hi - lo > 1) {
      const mid = (lo + hi) >> 1;
      if (f(mid) < m) hi = mid; else lo = mid;
    }
    delta[i] = (lo - ri) / 2;
  }

  // Correction 1: make the total change slightly negative (-1 each)
  let sum = 0;
  for (let i = 0; i < n; i++) sum += delta[i];
  const inc1 = -sum / n - 1;
  for (let i = 0; i < n; i++) delta[i] += inc1;

  // Correction 2: top players should not lose too much
  const order = Array.from({ length: n }, (_, i) => i).sort((a, b) => parts[b].rating - parts[a].rating);
  const s = Math.min(n, Math.floor(4 * Math.round(Math.sqrt(n))));
  let sumTop = 0;
  for (let k = 0; k < s; k++) sumTop += delta[order[k]];
  const inc2 = Math.min(Math.max(-sumTop / s, -10), 0);

  return Array.from(delta, (d) => Math.round(d + inc2));
}

// allRows: [{ handle, rank }] for every official contestant (rank already tie-averaged).
// Returns { map, reason }:
//   map    = Map(lowercase handle -> { delta, oldRating, newRating }) for tracked handles
//   reason = short text explaining why no prediction could be made (map is null then)
async function predictRatings(allRows, trackedHandles) {
  if (!allRows) return { map: null, reason: 'full standings not available right now' };
  if (allRows.length < MIN_PREDICT_PARTICIPANTS) {
    return { map: null, reason: `only ${allRows.length} participants (need ${MIN_PREDICT_PARTICIPANTS}+)` };
  }
  const ratedMap = await getRatedListMap();
  if (!ratedMap) return { map: null, reason: "couldn't load Codeforces' rating list" };

  const parts = allRows.map((r) => {
    const known = ratedMap.has(r.handle.toLowerCase());
    return { handle: r.handle, rank: r.rank, rating: known ? ratedMap.get(r.handle.toLowerCase()) : DEFAULT_RATING, known };
  });
  const deltas = computeRatingDeltas(parts);

  const tracked = new Set(trackedHandles.map((h) => h.toLowerCase()));
  const out = new Map();
  parts.forEach((p, i) => {
    const key = p.handle.toLowerCase();
    if (!tracked.has(key) || !p.known) return; // unrated newcomers: no Δ shown
    out.set(key, { delta: deltas[i], oldRating: p.rating, newRating: p.rating + deltas[i] });
  });
  if (!out.size) return { map: null, reason: 'tracked members not found in the rating list (unrated?)' };
  return { map: out, reason: null };
}

// ─── REAL RATING CHANGES (finished contests) ─────────────────────────────────
const ratingChangesCache = new Map(); // contestId -> { ready, map, at }
const RC_READY_TTL = 60 * 60 * 1000;  // published changes are final
const RC_WAIT_TTL = 2 * 60 * 1000;    // not published yet: re-check every 2 min

async function fetchRatingChanges(contestId) {
  const key = String(contestId);
  const now = Date.now();
  const c = ratingChangesCache.get(key);
  if (c && now - c.at < (c.ready ? RC_READY_TTL : RC_WAIT_TTL)) return c;

  const out = { ready: false, map: new Map(), at: now };
  try {
    const res = await axios.get(
      `https://codeforces.com/api/contest.ratingChanges?contestId=${contestId}`,
      { timeout: 15000 }
    );
    const changes = (res.data?.status === 'OK' && Array.isArray(res.data.result)) ? res.data.result : [];
    if (changes.length) {
      out.ready = true;
      for (const e of changes) out.map.set(e.handle.toLowerCase(), e);
    }
  } catch (e) {
    // CF answers with an error for contests whose ratings aren't processed (or never will be)
    console.log(`Rating changes not available yet for contest ${contestId}: ${e.message}`);
  }
  ratingChangesCache.set(key, out);
  if (ratingChangesCache.size > 10) ratingChangesCache.delete(ratingChangesCache.keys().next().value);
  return out;
}

// Last prediction/estimate we showed per contest — compared with the real
// numbers the first time those arrive (accuracy log, console only).
const predictionStore = new Map(); // contestId -> Map(handle -> predicted delta)

function logPredictionAccuracy(contestId, realMap) {
  const key = String(contestId);
  const pred = predictionStore.get(key);
  if (!pred) return;
  predictionStore.delete(key);
  let n = 0, absSum = 0, worst = 0;
  const lines = [];
  for (const [h, pd] of pred) {
    const e = realMap.get(h);
    if (!e || e.oldRating === 0) continue;
    const real = e.newRating - e.oldRating;
    const err = Math.abs(pd - real);
    n++; absSum += err; worst = Math.max(worst, err);
    lines.push(`${h}: predicted ${pd >= 0 ? '+' : ''}${pd}, real ${real >= 0 ? '+' : ''}${real}`);
  }
  if (n) console.log(`📊 Prediction accuracy, contest ${contestId}: avg error ${(absSum / n).toFixed(1)}, worst ${worst} (n=${n})\n   ${lines.join('\n   ')}`);
}

const signed = (d) => `${d >= 0 ? '+' : ''}${d}`;

// Adds a `ratingTag` ({+47} / {~+47} / {→ 1450}) to each tracked entry, plus
// results.ratingKind ('predicted' | 'real' | 'estimate' | null) and
// results.ratingNote (a short reason when nothing could be shown).
async function attachRatingInfo(result, contestId, handles) {
  const results = result.results;
  results.ratingKind = null;
  results.ratingNote = null;
  results.forEach((r) => { r.ratingTag = null; });
  try {
    const phase = result.phase;
    if (!['CODING', 'PENDING_SYSTEM_TEST', 'SYSTEM_TEST', 'FINISHED'].includes(phase)) return;
    const isLive = phase === 'CODING';
    const anyRanked = results.some((r) => r.rank != null && r.rank > 0 && r.solved > 0);

    if (!isLive) {
      const rc = await fetchRatingChanges(contestId);
      if (rc.ready) {
        for (const r of results) {
          const e = rc.map.get(r.handle.toLowerCase());
          if (!e) continue;
          r.ratingTag = e.oldRating === 0 ? `{→ ${e.newRating}}` : `{${signed(e.newRating - e.oldRating)}}`;
        }
        results.ratingKind = 'real';
        logPredictionAccuracy(contestId, rc.map);
        return;
      }
      // Not published. A contest that ended long ago and still has no changes is probably unrated.
      const c = result.contest;
      const endSec = (c?.startTimeSeconds || 0) + (c?.durationSeconds || 0);
      if (endSec && Date.now() / 1000 - endSec > 48 * 3600) {
        if (anyRanked) results.ratingNote = 'No rating changes published (contest may be unrated)';
        return;
      }
    }

    // Live prediction, or an estimate while official ratings are still pending
    const { map, reason } = await predictRatings(result.allRows, handles);
    if (!map) {
      console.log(`ℹ️ Rating prediction skipped for contest ${contestId}: ${reason}`);
      if (anyRanked) results.ratingNote = `Rating prediction unavailable: ${reason}`;
      return;
    }
    const stored = new Map();
    for (const r of results) {
      const p = map.get(r.handle.toLowerCase());
      if (!p) continue;
      r.ratingTag = isLive ? `{${signed(p.delta)}}` : `{~${signed(p.delta)}}`;
      stored.set(r.handle.toLowerCase(), p.delta);
    }
    predictionStore.set(String(contestId), stored);
    if (predictionStore.size > 10) predictionStore.delete(predictionStore.keys().next().value);
    results.ratingKind = isLive ? 'predicted' : 'estimate';
  } catch (e) {
    console.warn(`⚠️ attachRatingInfo failed: ${e.message}`);
  }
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

    // Live contests only: keep every official contestant (tie-averaged rank)
    // so the rating predictor can see the whole field.
    let allRows = null;
    if (phase !== 'BEFORE') {
      const official = rows.filter(r => r.party?.participantType === 'CONTESTANT' && (r.rank ?? 0) > 0 && r.party.members?.[0]?.handle);
      allRows = [];
      for (let i = 0; i < official.length; ) {
        let j = i;
        while (j + 1 < official.length && official[j + 1].rank === official[i].rank) j++;
        const avgRank = (i + 1 + j + 1) / 2;
        for (let k = i; k <= j; k++) allRows.push({ handle: official[k].party.members[0].handle, rank: avgRank });
        i = j + 1;
      }
    }

    console.log(`✅ Tier 1: matched ${matchedResults.length - missing.length}/${handles.length} tracked handles in standings`);
    return { success: true, results: matchedResults, totalProblems, phase, contest, source: 'direct', allRows };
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
      let rankSuffix;
      if (isLive) {
        rankSuffix = '';
        if (r.rank != null && r.rank > 0) rankSuffix += ` [${r.rank}]`;
      } else {
        rankSuffix = ` | Rank ${r.rank != null ? `#${r.rank}` : 'N/A'}`;
      }
      if (r.ratingTag) rankSuffix += ` ${r.ratingTag}`;
      const qLabel = isLive ? '' : ' Q';
      text += `${medal} ${ordinal(i + 1)} *${r.handle}* (${r.solved}/${totalProblems}${qLabel})${rankSuffix}\n`;
    });
    text += '\n';
    if (results.ratingKind === 'predicted') {
      text += `_[ ] = rank  ·  { } = predicted rating change (rough estimate)_\n`;
    } else if (results.ratingKind === 'estimate') {
      text += `_{~ } = estimated rating change — official ratings aren't published yet_\n`;
    } else if (results.ratingKind === 'real') {
      text += `_{ } = official rating change_\n`;
    } else if (isLive) {
      text += `_[ ] = rank_\n`;
    }
    if (results.ratingNote) text += `_ℹ️ ${results.ratingNote}_\n`;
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
  const rc = await fetchRatingChanges(contestId);
  if (!rc.ready) return { ready: false, promoted: [] };

  const promoted = [];
  for (const handle of handles) {
    const entry = rc.map.get(handle.toLowerCase());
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
      );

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
        await SolveHistory.updateOne({ handle: u.handle }, { $set: setFields });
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

// ─── Background Solve-History Sync ─────────────────────────────────────────────
// Keeps SolveHistory (one doc per handle) up to date so `// delta7` can read
// straight from MongoDB with zero CF API calls in the command path.
//
// Always walks handles in batches of 2 with a 1.5s gap between batches —
// same pacing as the old live getDelta7 — whether this is the full periodic
// sweep, the one-off startup sweep, or a single-handle sync triggered by
// `// add`. Nothing here is incremental: every call re-fetches each handle's
// latest 100 submissions from CF and re-derives the 7-day window from their
// real `creationTimeSeconds`, so it's never "only what happened since the
// bot started watching" — it's always their true last 7 days.
async function syncSolveHistory(specificHandles) {
  const SEVEN_DAYS_SEC = 7 * 24 * 60 * 60;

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
  console.log(`🔄 syncSolveHistory: syncing ${handles.length} handle(s)...`);

  for (let i = 0; i < handles.length; i += 2) {
    const batch = handles.slice(i, i + 2);
    await Promise.all(batch.map(async (handle) => {
      try {
        const enc = encodeURIComponent(handle);
        // Submissions are required; profile + contest count are best-effort so a
        // failure there never blocks the solve-history sync.
        const [res, userRes, ratingRes] = await Promise.all([
          axios.get(
            `https://codeforces.com/api/user.status?handle=${enc}&from=1&count=10000`,
            { timeout: 30000 }
          ),
          axios.get(`https://codeforces.com/api/user.info?handles=${enc}`, { timeout: 10000 }).catch(() => null),
          axios.get(`https://codeforces.com/api/user.rating?handle=${enc}`, { timeout: 10000 }).catch(() => null),
        ]);
        const subs = res.data.result || [];

        let doc = await SolveHistory.findOne({ handle });
        if (!doc) doc = new SolveHistory({ handle, solves: [], totalSolved: 0 });

        // ── FIX: compute totalSolved from the FULL submission list each sync ──
        // The old approach incremented doc.totalSolved only for keys absent from
        // doc.solves[]. But doc.solves[] is pruned to 7 days, so any solve that
        // aged out of the window would be "missing" from existingKeys on the next
        // sync and counted again — causing runaway inflation (tourist: 13k+).
        //
        // Correct approach: build a deduplicated set of ALL unique AC keys from
        // the full user.status response (count=10000) on every sync. This is the
        // true lifetime unique-problem count and never double-counts.
        const allUniqueKeys = new Set();
        const sevenDaySolves = [];
        const nowSec = Math.floor(Date.now() / 1000);
        const curMonthKey = getISTMonthKey(nowSec);
        let monthSolved = 0;
        let monthPoints = 0;
        const ratingCounts = {};   // exact problem rating -> unique solved count
        let unratedSolved = 0;

        for (const s of subs) {
          if (s.verdict !== "OK" || !s.problem) continue;
          const key = `${s.problem.contestId}-${s.problem.index}`;
          if (allUniqueKeys.has(key)) continue; // dedupe: only first AC per problem
          allUniqueKeys.add(key);
          const rating = s.problem.rating || 0;
          if (rating) ratingCounts[rating] = (ratingCounts[rating] || 0) + 1;
          else unratedSolved++;
          // Monthly stats (IST calendar month) for the delta7 highlights
          if (getISTMonthKey(s.creationTimeSeconds) === curMonthKey) {
            monthSolved++;
            monthPoints += calculatePointsForRating(rating);
          }
          // Only keep in the rolling 7-day array if solved recently
          if (nowSec - s.creationTimeSeconds <= SEVEN_DAYS_SEC) {
            sevenDaySolves.push({
              key,
              rating,
              points: calculatePointsForRating(rating),
              solvedAt: s.creationTimeSeconds,
            });
          }
        }

        doc.totalSolved = allUniqueKeys.size; // always accurate — no incremental drift
        doc.solves = sevenDaySolves;           // only last-7-days solves for delta7
        doc.monthKey = curMonthKey;
        doc.monthSolved = monthSolved;
        doc.monthPoints = monthPoints;

        // ── Profile data for `// info` ──
        doc.ratingCounts = ratingCounts;
        doc.markModified("ratingCounts");
        doc.unratedSolved = unratedSolved;
        const streakStats = computeStreakFromSubs(subs);
        doc.maxStreak = streakStats.max;
        doc.currentStreak = streakStats.current;
        doc.lastAcDay = streakStats.lastAcDay;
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
        doc.infoSyncedAt = new Date();

        doc.lastSynced = new Date();
        await doc.save();
      } catch (e) {
        console.error(`⚠️ syncSolveHistory failed for ${handle}:`, e.message);
      }
    }));
    if (i + 2 < handles.length) await sleep(1500);
  }

  console.log(`✅ syncSolveHistory: done (${handles.length} handle(s))`);
}

// ─── Helpers ──────────────────────────────────────────────────────────────────
// Pass the rating as the 2nd argument when you have it. CF reports unrated
// users as "newbie", so rank alone can't tell "unrated" from "rated < 1200".
//   unrated (no rating)      → 🎀
//   rated but below 1200     → ♠️
function rankEmoji(rank, rating) {
  if (rating === null || rating === 0) return "🎀";          // explicitly unrated
  if (!rank) return "🎀";
  const r = rank.toLowerCase();
  if (r === "unrated") return "🎀";
  if (r.includes("legendary"))                                   return "👑";
  if (r.includes("international") && r.includes("grandmaster")) return "👑";
  if (r.includes("grandmaster"))                                 return "👑";
  if (r.includes("international") && r.includes("master"))      return "👑";
  if (r.includes("candidate"))                                   return "🦄";
  if (r.includes("master"))                                      return "👑";
  if (r.includes("expert"))                                      return "💙";
  if (r.includes("specialist"))                                  return "💦";
  if (r.includes("pupil"))                                       return "👾";
  return "♠️";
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
  setInterval(loadAllowedGroups, 2 * 60 * 1000); // re-read GroupAccess statuses from MongoDB every 2 min
  setInterval(() => { if (activeSock) checkAndSendReminders(activeSock); }, 10 * 60 * 1000);
  setInterval(() => { if (activeSock) checkAndAnnounceWinner(activeSock); }, 5 * 60 * 1000);
  setInterval(() => {
    syncSolveHistory(); // full sweep, batch-of-2 pacing, no sock needed
    if (activeSock) checkRatingChangesAndAnnounce(activeSock); // rating diff + promotion announce
  }, 12 * 60 * 1000);
}

async function startBot() {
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

      console.log("🚀 Running immediate solve-history sync (batch-of-2 pacing)...");
      syncSolveHistory();

      console.log("🚀 Running immediate rating-baseline check...");
      checkRatingChangesAndAnnounce(sock);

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
    if (type !== "notify") return;
    for (const msg of messages) {
      if (!msg.message) continue;
      const chatId = msg.key.remoteJid;
      if (!chatId) continue;

      // Since the bot number and owner number are the same WhatsApp account,
      // msg.key.fromMe is true for the owner's own messages too.
      // We must NOT skip fromMe entirely — instead only skip fromMe messages
      // that come from group chats (those are the bot's own outgoing replies).
      // Owner DMs (fromMe in a private chat) must always be processed.
      const isFromMe = msg.key.fromMe;
      const isGroup = chatId.endsWith("@g.us");

      const body = (msg.message.conversation || msg.message.extendedTextMessage?.text || "").trim();
      if (!body.startsWith("//")) continue; // not a command — ignore silently (normal chat)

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

      const groupLabel = await getGroupNameCached(sock, chatId);
      console.log(`📥 [CMD] "${body.slice(0, 80)}" | group: ${groupLabel} (${shortId(chatId)}) | from: ${shortId(senderId)} | ${istNow()}`);

      // ── Group access gate ──────────────────────────────────────────────────
      // Unapproved groups get no replies at all — just a "pending" record
      // written to MongoDB's `groupaccesses` collection. Access is granted or
      // blocked ONLY by editing the `status` field in MongoDB directly
      // (allowedGroupsCache re-syncs from Mongo every 2 min — see setInterval
      // in startCronJobs). No `// allow` / `// block` commands work anymore.
      if (!isGroupAllowed(chatId)) {
        console.log(`🚫 [BLOCKED] "${body.slice(0, 60)}" — group "${groupLabel}" (${chatId}) is not "allowed" in MongoDB groupaccesses. No reply sent.`);
        await handleUnapprovedGroup(sock, chatId, senderId);
        continue;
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
            results.push(`✅ ${rankEmoji(userInfo.rank, userInfo.rating)} *${userInfo.handle}* — ${userInfo.rating ?? "Unrated"} (${userInfo.rank})`);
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
            text += `${medal} ${rankEmoji(u.rank, u.rating)} *${u.handle}* — ${u.rating ?? "Unrated"}\n`;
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
            text += `${rankEmoji(u.rank, u.rating)} *${u.handle}*\n   📊 Rating: *${u.rating ?? "Unrated"}*\n   🏅 Rank: ${u.rank}\n   🚀 Max: ${u.maxRating ?? "N/A"} (${u.maxRank})\n\n`;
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
            await attachRatingInfo(result, contest.id, handles);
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
          await attachRatingInfo(result, contestId, handles);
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
          text += `${rankEmoji(rankName, info.rating)} Rank: *${rankName}*\n`;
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
          text += `  ${rankEmoji(rank1, info1.rating)} ${info1.handle}: *${info1.rating ?? "Unrated"}* (${rank1})\n`;
          text += `  ${rankEmoji(rank2, info2.rating)} ${info2.handle}: *${info2.rating ?? "Unrated"}* (${rank2})\n`;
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
          const docs = await SolveHistory.find({ handle: { $in: handles } }).lean();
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
          const docs = await SolveHistory.find({ handle: { $in: handles } }).lean();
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
              a: "Start with C++ (fast I/O + STL). Learn loops, arrays, functions, then solve easy problems daily.\n\n🔗 *Roadmap & practice:*\n• CP-31 Sheet (beginner → expert, by rating): https://www.tle-eliminators.com/cp-sheet\n• Codeforces EDU (free guided courses): https://codeforces.com/edu/courses\n• Start with Div. 4 / Div. 3 contests: https://codeforces.com/contests\n\nRule: try a problem for 30–40 min, then read the editorial, then re-solve it yourself. Aim for 1 problem a day."
            },
            {
              q: "How do I start Data Structures and Algorithms (DSA)?",
              a: "Order: arrays → strings → recursion → linked list → stack/queue → trees → graphs → DP.\n\n🔗 *Start here:*\n• Striver's A2Z DSA Course: https://takeuforward.org/strivers-a2z-dsa-course/strivers-a2z-dsa-course-sheet-2\n• NeetCode Roadmap (topic-wise order): https://neetcode.io/roadmap\n• Practice on LeetCode: https://leetcode.com/problemset/\n\nLearn one topic, then solve 5–10 problems on it right away."
            },
            {
              q: "Which is the best playlist for DSA?",
              a: "🎬 *Top picks:*\n• Striver's A2Z DSA (most complete, in order): https://www.youtube.com/@takeUforward\n• Apna College (beginner-friendly, Hindi): https://www.youtube.com/@ApnaCollegeOfficial\n• Love Babbar (DSA series, Hindi): https://www.youtube.com/@LoveBabbar\n• NeetCode (LeetCode problem explanations): https://www.youtube.com/@NeetCode\n• Abdul Bari (algorithm intuition): https://www.youtube.com/@abdul_bari\n• Errichto (CP-level thinking): https://www.youtube.com/@Errichto"
            },
            {
              q: "Which is the best book for CP?",
              a: "📚 *Top picks:*\n• Competitive Programmer's Handbook (free PDF): https://cses.fi/book/book.pdf\n• Guide to Competitive Programming by Antti Laaksonen (expanded version of the above)\n• CP-Algorithms (free online reference): https://cp-algorithms.com\n• CLRS, only if you want deep theory"
            },
            {
              q: "Where should I solve practice questions?",
              a: "🖥 *Best platforms:*\n• Codeforces (rated contests): https://codeforces.com\n• CSES Problem Set (must-do, topic-wise): https://cses.fi/problemset/\n• AtCoder (high-quality problems): https://atcoder.jp\n• LeetCode (DSA & interviews): https://leetcode.com\n• CodeChef (Starters, beginner-friendly): https://www.codechef.com"
            },
            {
              q: "Which topics do I need to know for campus placements?",
              a: "📋 *Must-know:*\n• Arrays, Strings, Hashing\n• Linked List, Stack, Queue\n• Trees (BST, traversals)\n• Graphs (BFS, DFS, shortest path)\n• Basic to medium DP\n• Sorting, Binary Search, Recursion, Backtracking\n• OOPs, DBMS, OS, CN basics\n\n🔗 Practice list: https://leetcode.com/studyplan/top-interview-150/"
            },
            {
              q: "Which topics are generally asked in technical interviews?",
              a: "💼 *Most frequent:*\n• Arrays / Two Pointers / Sliding Window\n• Binary Search\n• Trees & Graphs (BFS/DFS)\n• Dynamic Programming\n• Recursion & Backtracking\n• Hashmaps & Sets\n• System Design (for experienced roles)\n\n🔗 Top Interview 150: https://leetcode.com/studyplan/top-interview-150/\n🔗 System Design primer: https://github.com/donnemartin/system-design-primer\n\nFocus on LeetCode Medium problems."
            },
            {
              q: "Which is the best DSA question sheet?",
              a: "📝 *Top sheets:*\n• Striver's A2Z Sheet (beginner → advanced): https://takeuforward.org/strivers-a2z-dsa-course/strivers-a2z-dsa-course-sheet-2\n• NeetCode 150 (video solutions, updated Blind 75): https://neetcode.io/practice\n• LeetCode Top Interview 150: https://leetcode.com/studyplan/top-interview-150/"
            },
            {
              q: "Which is the best DSA book?",
              a: "📖 *Top picks:*\n• Cracking the Coding Interview (interview prep): https://www.crackingthecodinginterview.com\n• Grokking Algorithms (best for absolute beginners): https://www.manning.com/books/grokking-algorithms\n• The Algorithm Design Manual by Skiena (intuition): https://www.algorist.com\n• CLRS, Introduction to Algorithms (reference, theory-heavy): https://mitpress.mit.edu/9780262046305/introduction-to-algorithms/\n\n🔗 Free alternative: https://cp-algorithms.com"
            },
            {
              q: "Which is the best AI tool for learning new topics and debugging code?",
              a: "🤖 *Top picks:*\n• Claude: deep explanations and debugging\n• ChatGPT: good all-rounder\n• Gemini: good for quick explanations and examples\n• GitHub Copilot: in-editor code help\n\n⚠️ For CP: use AI to understand editorials and find bugs in your code, not to get the solution. Otherwise you won't improve."
            },
            {
              q: "Where can I learn advanced and hard topics?",
              a: "🚀 *Advanced topics:*\n• CP-Algorithms: https://cp-algorithms.com\n• USACO Guide (Bronze → Platinum): https://usaco.guide\n• AtCoder Educational DP Contest: https://atcoder.jp/contests/dp\n• Codeforces Catalog (blogs by topic): https://codeforces.com/catalog\n• Errichto's YouTube: https://www.youtube.com/@Errichto"
            },
            {
              q: "How do I master DSA?",
              a: "🏆 *The honest path:*\n1. Learn a topic, then solve 5–10 problems on it\n2. Upsolve every contest problem you couldn't solve\n3. Read editorials to learn how to think, not just the answer\n4. Revisit weak topics every month\n5. Stay consistent. 6 months of daily practice beats 2 months of cramming\n\n🔗 Track and compete: https://codeforces.com/contests"
            },
            {
              q: "How do I increase my Codeforces rating?",
              a: "📈 *What works:*\n1. Give every rated contest, even if you solve only 1–2 problems\n2. Upsolve all problems you couldn't solve after the contest\n3. Practice problems 200–300 rating above your current rating\n4. Fix weak topics using the tag filter on the problemset\n5. Review your wrong submissions to find careless mistakes\n\n🔗 Upcoming contests: https://codeforces.com/contests\n🔗 Problemset (filter by rating and tag): https://codeforces.com/problemset"
            },
            {
              q: "Where should I learn Dynamic Programming?",
              a: "🧩 *DP learning path:*\n• Striver's DP Series (YouTube): https://www.youtube.com/@takeUforward\n• AtCoder Educational DP Contest (26 classic problems): https://atcoder.jp/contests/dp\n• CSES DP section: https://cses.fi/problemset/\n• CP-Algorithms DP section: https://cp-algorithms.com\n\nTip: first learn to write the recursive solution, then memoize, then convert to tabulation."
            },
            {
              q: "Where can I learn OS, DBMS, and CN for interviews?",
              a: "🖥 *Core CS subjects:*\n• Gate Smashers (OS, DBMS, CN, in Hindi/English): https://www.youtube.com/@GateSmashers\n• GeeksforGeeks (quick revision notes): https://www.geeksforgeeks.org\n• ByteByteGo (system design basics): https://bytebytego.com\n\nPrepare these 4 for interviews: OS, DBMS, CN, OOPs."
            },
            {
              q: "How does the ICPC contest work (stages)?",
              a: "🏆 *ICPC path for Indian teams:*\n1️⃣ *Online preliminary round*: a common online contest (about 3 hours) shared by all India regional sites\n2️⃣ *Onsite regional*: at Amritapuri, Kanpur, Chennai, or Mathura. Teams of 3 share 1 computer and solve problems in 5 hours.\n3️⃣ *Asia West Continent Championship*: top teams from all regional sites in the Asia West region (India, Bangladesh, Pakistan, Iran)\n4️⃣ *ICPC World Finals*\n\n📊 *Ranking:* more problems solved wins; ties are broken by total time penalty.\n\nType `// resources 17` to see who gets selected for regionals, and `// resources 18` for Asia West.\n\n🔗 Official ICPC: https://icpc.global"
            },
            {
              q: "Who gets selected for ICPC India regionals (at what rank)?",
              a: "🎟 *Selection for the onsite regional:*\nYour rank in the common online prelim decides everything. There's no fixed rank cutoff. It depends on how many onsite slots your site has (2026 numbers, approximate):\n• Amritapuri: ~350–380 teams (Kollam, Bengaluru, Coimbatore, Mysuru)\n• Kanpur: ~240 teams (Kanpur, Gandhinagar, Pune)\n• Chennai: 120 teams\n• Mathura: 100 teams\n\nSo you need to land roughly in rank 1 to 150 in the prelim, and the higher you rank the safer you are.\n\n📌 *Other things to know:*\n• Sites usually pick a mix of top-ranked teams overall plus the best teams from each college (Chennai labels these \"Overall Topper\" and \"Institutional Topper\")\n• Each site reserves a few slots for all-female teams\n• You can register for at most 2 regional sites, paying separately for each\n• Selected teams must complete onsite registration before the deadline, or the slot goes to the next team\n\n🔗 Amritapuri: https://amritaicpc.in\n🔗 Kanpur: https://kanpur.indiaicpc.in\n🔗 Mathura: https://mathuraicpc.in"
            },
            {
              q: "Who qualifies for Asia West and the World Finals?",
              a: "🌏 *Asia West Continent Championship (AWC):*\n• Takes the top few teams from every regional site (India, Bangladesh, Pakistan, Iran)\n• Each site must send at least 5 teams, and the exact number depends on how many teams took part in that site's online and onsite rounds\n• The site's regional contest director picks them using the site's regional ranklist\n• The AWC is usually held in March (2026: at Mathura, Dhaka, Topi, and Tehran)\n\n🥇 *World Finals:*\n• The winning team (champion) of each regional site gets a World Finals slot, but must still play the AWC\n• The remaining World Finals spots for Asia West go to the best AWC teams. ICPC HQ decides the total number each year.\n\nSo realistically: top ~5 at your regional gets you to the AWC, and winning your regional or finishing near the top at the AWC gets you to the World Finals.\n\n🔗 https://icpcasiawest.vercel.app"
            },
            {
              q: "How do I prepare for ICPC?",
              a: "🎯 *ICPC preparation plan:*\n1. Reach a solid base first (Codeforces ~1600+ for most team members)\n2. Do virtual team contests weekly on one computer\n3. Practise ICPC-style problem sets (Gym and previous regionals)\n4. Learn fast input/output, graph algorithms, DP, number theory, and geometry basics\n5. Build a team reference notebook with templates and formulas\n6. Practise reading all problems early and splitting them among teammates\n\n🔗 Past ICPC-style contests: https://codeforces.com/gyms\n🔗 Kattis problem archive: https://open.kattis.com\n🔗 Algorithm reference: https://cp-algorithms.com"
            },
            {
              q: "How do IICPC contests work (Codefest / Quantfest)?",
              a: "🏁 *Typical structure:*\n1. *Prelims*: individual, offline, screen-proctored contest (no external IDEs)\n2. *Regionals*: in-person contest at IIT campuses; recent editions had 2 CP rounds + 1 CS fundamentals paper\n3. *Finals*: top ~75 Indian students (plus a few international finalists), hosted at an IIT\n\nThe format and cutoffs change each year, so check the event page before you register.\n\n🔗 https://codefest.iicpc.com\n🔗 https://quantfest.iicpc.com"
            },
            {
              q: "How is IICPC different from ICPC?",
              a: "🔍 *Quick comparison:*\n• *ICPC*: team of 3, official worldwide contest, ends at World Finals\n• *IICPC*: individual participation, India-based events organised by student communities, with an annual finals\n\nYou can do both. IICPC is good practice for individual speed, and ICPC for teamwork."
            },
            {
              q: "How do I prepare for IICPC prelims and regionals?",
              a: "📚 *Prep plan:*\n• Be comfortable solving Codeforces Div. 2 A–D within 2 hours\n• Practise on CSES and AtCoder Beginner/Regular contests\n• Get used to a basic editor with no auto-complete (prelims are screen-proctored)\n• Revise CS fundamentals (OS, DBMS, CN, OOPs) for the written paper at regionals\n• Watch IICPC's free lectures on their YouTube channel\n\n🔗 CSES: https://cses.fi/problemset/\n🔗 AtCoder: https://atcoder.jp"
            }
          ];

          const arg = body.slice(13).trim();

          if (!arg) {
            // Show list of all questions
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

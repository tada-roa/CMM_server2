"use strict";
/**
 * マリオメーカー風ゲーム クラウド変数サーバー v3
 * Scratch Cloud / TurboWarp Cloud ともに生WebSocketで直接接続する
 */

const WebSocket = require("ws");
const https     = require("https");
const http      = require("http");
const fs        = require("fs");
const path      = require("path");
const util      = require("util");
const crypto    = require("crypto");
const { AsyncLocalStorage } = require("async_hooks");

const db = require("./database");
const pwcrypt = require("./pwcrypt");
const {
  encodeNum, decodeNum,
  encodeLen, decodeLen,
  encodeLenLen, decodeLenLen,
  encodeAlphabet, decodeAlphabet,
  encodeText, decodeText,
  minutesToDateTimeInt,
} = require("./encode");

const USERNAME      = process.env.SCRATCH_USERNAME;
const PASSWORD      = process.env.SCRATCH_PASSWORD;
const PROJECT_ID    = parseInt(process.env.SCRATCH_PROJECT_ID, 10);
const PORT          = parseInt(process.env.PORT || "3000", 10);
const ADMIN_PASSWORD = process.env.ADMIN_PASSWORD || "";

const REQUEST_VARS = ["☁ request1", "☁ request2"];
const CLOUD_VARS   = [
  "☁ cloud1","☁ cloud2","☁ cloud3","☁ cloud4",
  "☁ cloud5","☁ cloud6","☁ cloud7","☁ cloud8",
];

// クラウド変数の使い分け:
//   cloud1〜4 … サーバーが通常の返信に使う
//   cloud5〜8 … オンライン対戦用。クライアント同士が情報を送り合うので、サーバーは原則書き込まない
//               （サーバーが書くと対戦中の通信を上書きして壊すおそれがある）
// どうしても5〜8を使う返信が必要になった場合のみ、randomCloud(CLOUD_VARS_ALL) のように明示的に指定する。
const CLOUD_VARS_SERVER = CLOUD_VARS.slice(0, 4);
const CLOUD_VARS_BATTLE = CLOUD_VARS.slice(4, 8);
const CLOUD_VARS_ALL    = CLOUD_VARS;

// 1つのクラウド変数に書き込む最大文字数（TurboWarpの上限は100000。以前は1000→5000）
const CLOUD_MAX_LEN = 20000;

const CMD = {
  UPLOAD:          1,
  DELETE_COURSE:   2,
  RECOMMENDED:     3,   // 運営おすすめコースの取得（リクエスト形式はCMD=10と同じ）
  RANDOM:         10,
  WEEKLY:         11,
  ALL_TIME:       12,
  SEARCH_ID:      13,
  SEARCH_AUTHOR:  14,
  NEW_ARRIVAL:    15,
  MAKER_RANK_WEEK:16,
  MAKER_RANK_ALL: 17,
  MAKER_INFO:     18,
  OFFICIAL_MAKER: 19,
  REGISTER_CHECK_AUTHOR:   50,
  REGISTER_CHECK_USERNAME: 51,
  REGISTER_SUBMIT:         52,
  REGISTER_STATUS:         53,
  REGISTER_LOGIN:          54,
  GET_NONCE:               55,   // パスワード暗号化用のノンスを発行する（基礎データのみ）
  GET_ONLINE_MAKER_INFO:   80,   // オンライン対戦(通信であそぶ)の職人のバトル情報
  START_COURSE_LOADING:    81,   // オンライン対戦: ルームホストの要求で、ルームのコースデータをルーム全員へ一斉送信する
  BATTLE_RANK_WEEK:        82,   // 週間バトルランキング（週間勝利回数順）
  BATTLE_RANK_ALL:         83,   // 全期間バトルランキング（レート順）
  GET_DETAILED_INFO:      111,   // get_detailed-information: 職人の詳細情報（コース・バトル・アカウントの実績）
  PLAYTIME_RANK:          110,   // playtimeRanking: 直近1週間のオンライン時間ランキング
  BATTLE_RESULT:           86,   // オンライン対戦の結果報告（ルーム全員が送る。最初の1件だけ処理）。返信も同じCMD=86（新しいレート）
  USER_AUTH:               87,   // user_authentication: ログイン中の職人名を認証済みにする。返信も同じCMD=87（データなし）
  GET_ONLINECOURSE_INFO:   84,   // 返信専用: CMD=81/85のコースデータ送信が終わった後に、コースの基本情報（タイトル・職人名・コースID）を自動送信する
  GET_COURSEDATA_INDIVIDUAL: 85, // get_coursedata_individual: CMD=81でコース取得に失敗したユーザーが、ルームのコースを個別に再取得する
  LIKE:           20,
  PLAY:           21,
  ATTEMPT:        22,
  CLEAR:          23,
  GET_COURSE:     30,
  GET_NOTIFY:     40,
  GET_STATS:      90,
  GET_ANNOUNCEMENT:91,
  BAN_USERNAME:  600,
  END_MARKER:   1000,
  DISABLED:     1001,   // 使用不可CMDを受信したときの返信
  NOT_ENCRYPTED: 409,   // 暗号化されていないと思われるパスワードを受信したときの返信
  BANNED:        400,   // 返信専用: BANされているユーザー名からのCMD=81/86を拒否したときの返信
  PING:           -11,  // ping測定: 基礎データのみ（userId + CMD）のリクエストに、同じ基礎データだけの返信をすぐ返す（返信もCMD=-11）
  SERVER_VERSION: -10,  // 返信専用（定期送信）: サーバーバージョンを5秒おきに全クライアントへ通知する（userId=-1固定）
};

// 管理ページで使用不可に設定できるCMD（返信専用コードは除外）
const KNOWN_CMDS = Object.fromEntries(
  Object.entries(CMD).filter(([k]) => k !== "END_MARKER" && k !== "DISABLED" && k !== "NOT_ENCRYPTED" && k !== "GET_ONLINECOURSE_INFO" && k !== "SERVER_VERSION" && k !== "PING")
);

const SEND_INTERVAL = 120;
function sleep(ms) { return new Promise(r => setTimeout(r, ms)); }
function randomCloud(pool = CLOUD_VARS_SERVER) { return pool[Math.floor(Math.random() * pool.length)]; }

// ── リアルタイム受信ログ（管理ページ /manage の「リアルタイム受信ログ」用）──
// 受信したリクエスト（request1/2 と、cloud変数経由の投稿）を直近 REQUEST_LOG_MAX 件だけメモリに保持し、
// 管理ページへ Server-Sent Events (GET /api/request-stream) で即時に流す。DBには保存しない（再起動で消える）。
// ※暗号化パスワード(CMD=52/54)の中身と、サーバーが返す返信の中身(ノンスなど)はログに載せない。
const REQUEST_LOG_MAX = 500;
const requestLog = [];
let requestLogSeq = 0;
const logStreams = new Set();
const LOG_SESSION = String(Date.now());          // サーバー起動ごとに変わる（再起動するとIDが1から振り直されるため）
const reqContext = new AsyncLocalStorage();      // 処理中のログエントリ（console出力をそのリクエストのメモとして拾う）
let getServerStatus = () => ({});                // start() で差し替える

const CMD_NAME_BY_CODE = {};
for (const [n, c] of Object.entries(CMD)) if (!(c in CMD_NAME_BY_CODE)) CMD_NAME_BY_CODE[c] = n;
const REPLY_LABELS = {
  100: "UPLOAD_OK", 101: "UPLOAD_FAIL", 102: "UPLOAD_DUPLICATE", 103: "UPLOAD_BANNED", 105: "UPLOAD_LIMIT",
  200: "LIKE_ALREADY", 201: "LIKE_OK", 202: "LIKE_RATE_LIMIT",
  300: "NOT_FOUND", 405: "BANNED", 407: "INVALID", 500: "NO_NOTIFICATION",
};
function logCmdLabel(code) { return CMD_NAME_BY_CODE[code] || REPLY_LABELS[code] || "UNKNOWN"; }

// 処理中に出た console.log/warn/error を、そのリクエストのメモとして記録する
for (const level of ["log", "warn", "error"]) {
  const orig = console[level].bind(console);
  console[level] = (...args) => {
    const entry = reqContext.getStore();
    if (entry && entry.notes.length < 30) {
      let text = util.format(...args);
      if (text.length > 400) text = text.slice(0, 400) + "…";
      entry.notes.push({ level, text });
    }
    orig(...args);
  };
}

function publishLog(payloadObj) {
  if (!logStreams.size) return;
  const chunk = `data: ${JSON.stringify(payloadObj)}\n\n`;
  for (const res of logStreams) {
    try { res.write(chunk); } catch (_) { logStreams.delete(res); }
  }
}

// リクエストの引数部分（username の後ろ）を人が読める文字列にする。解析できなければ読めたところまで。
function describeRequestArgs(cmd, s, pos) {
  const parts = [];
  let chunk = false;
  const alpha = () => { const r = decodeAlphabet(s, pos); pos = r.next; return r.value; };
  const len   = () => { const r = decodeLen(s, pos);      pos = r.next; return r.value; };
  const secret = () => {
    const c = alpha();
    return pwcrypt.isCipherFormat(c) ? "PW=(暗号化済み・非表示)" : "PW=⚠暗号化されていない疑い(非表示)";
  };
  try {
    switch (cmd) {
      case CMD.UPLOAD: {
        const total = len();
        const seq = len();
        if (seq === 0) {
          const t = decodeText(s, pos); pos = t.next;
          parts.push(`最終パケット(${total}分割)`, `title=${t.value}`, `author=${alpha()}`);
        } else {
          chunk = true;
          parts.push(`チャンク ${seq}/${total}`);
        }
        break;
      }
      case CMD.DELETE_COURSE: case CMD.SEARCH_ID: case CMD.LIKE: case CMD.PLAY:
      case CMD.ATTEMPT: case CMD.CLEAR: case CMD.GET_COURSE:
        parts.push(`courseId=${alpha()}`); break;
      case CMD.RANDOM: case CMD.WEEKLY: case CMD.ALL_TIME: case CMD.NEW_ARRIVAL: case CMD.RECOMMENDED:
      case CMD.MAKER_RANK_WEEK: case CMD.MAKER_RANK_ALL: case CMD.OFFICIAL_MAKER:
      case CMD.BATTLE_RANK_WEEK: case CMD.BATTLE_RANK_ALL: case CMD.PLAYTIME_RANK:
        parts.push(`limit=${len()}`); break;
      case CMD.SEARCH_AUTHOR:
        parts.push(`author=${alpha()}`); parts.push(`limit=${len()}`); break;
      case CMD.MAKER_INFO: case CMD.GET_ONLINE_MAKER_INFO: case CMD.REGISTER_CHECK_AUTHOR:
      case CMD.REGISTER_STATUS: case CMD.USER_AUTH: case CMD.GET_DETAILED_INFO:
        parts.push(`author=${alpha()}`); break;
      case CMD.REGISTER_CHECK_USERNAME:
        parts.push(`author=${alpha()}`); parts.push(`username=${alpha()}`); break;
      case CMD.REGISTER_SUBMIT:
        parts.push(`author=${alpha()}`); parts.push(secret());
        parts.push(`種別=${len() === 0 ? "本登録" : "仮登録"}`); break;
      case CMD.REGISTER_LOGIN:
        parts.push(`author=${alpha()}`); parts.push(secret()); break;
      case CMD.GET_COURSEDATA_INDIVIDUAL:
        parts.push(`room=${len()}`); break;
      case CMD.START_COURSE_LOADING: {
        parts.push(`room=${len()}`);
        const count = len();
        const names = [];
        for (let i = 0; i < count && i < 20; i++) names.push(alpha());
        parts.push(`参加者(${count})=[${names.join(", ")}]`);
        break;
      }
      case CMD.BATTLE_RESULT: {
        parts.push(`room=${len()}`);
        const results = [];
        while (pos < s.length && results.length < 20) {
          const before = pos;
          const name = alpha();
          const time = len();
          results.push(`${name}:${time}`);
          if (pos <= before) break;
        }
        parts.push(`結果=[${results.join(", ")}]`);
        break;
      }
      default: break; // GET_NONCE / GET_NOTIFY / GET_STATS / GET_ANNOUNCEMENT / BAN_USERNAME など（引数なし）
    }
  } catch (_) {
    parts.push("(引数を解析できません)");
  }
  return { args: parts.join("  "), chunk };
}

function beginRequestLog({ s, name, userId, cmd, pos, meta }) {
  let username = null, args = "", chunk = false;
  try {
    const { value, next } = decodeAlphabet(s, pos);
    if (isValidStr(value)) {
      username = value;
      ({ args, chunk } = describeRequestArgs(cmd, s, next));
    }
  } catch (_) {}
  const now = Date.now();
  const hideRaw = cmd === CMD.REGISTER_SUBMIT || cmd === CMD.REGISTER_LOGIN; // 暗号化パスワードを含むため生データは載せない
  const entry = {
    id: ++requestLogSeq,
    ts: meta.receivedAt || now,
    source: meta.source || "?",
    varName: name,
    userId,
    cmd,
    cmdName: logCmdLabel(cmd),
    username,
    args,
    chunk,
    rawLen: s.length,
    raw: hideRaw ? null : s.slice(0, 160),
    status: "processing",
    queueMs: now - (meta.receivedAt || now),
    ms: null,
    replies: [],
    notes: [],
    error: null,
    disabled: false,
    _startedAt: now,
  };
  requestLog.push(entry);
  if (requestLog.length > REQUEST_LOG_MAX) requestLog.splice(0, requestLog.length - REQUEST_LOG_MAX);
  publishLog({ t: "add", e: entry });
  return entry;
}

function finishRequestLog(entry) {
  entry.ms = Date.now() - entry._startedAt;
  if (entry.error || entry.notes.some(n => n.level === "error")) entry.status = "error";
  else if (entry.disabled) entry.status = "disabled";
  else if (entry.notes.some(n => n.level === "warn")) entry.status = "warn";
  else entry.status = "ok";
  publishLog({ t: "update", e: entry });
}

// サーバーが返信したクラウド変数への書き込みを、そのリクエストの返信として記録する（内容は載せず、CMDコードと長さだけ）
function wrapSetterForLog(entry, setter) {
  return (name, value) => {
    try {
      const v = String(value);
      const { next } = decodeLenLen(v, 0);
      const { value: rc } = decodeLen(v, next);
      const last = entry.replies[entry.replies.length - 1];
      if (last && last.cmd === rc) { last.count++; last.len += v.length; }
      else entry.replies.push({ cmd: rc, label: logCmdLabel(rc), count: 1, len: v.length });
    } catch (_) {}
    return setter(name, value);
  };
}

// ── パスワード暗号化用ノンス（CMD=55で発行 → CMD=52/54で1回だけ使える）──
// ユーザー名ごとに1つ。再発行すると前のノンスは無効になる。
const NONCE_TTL_MS = 60 * 1000;   // ノンスの有効時間（60秒）
const nonceStore = new Map();     // username -> { nonce, expires }

function issueNonce(username) {
  const nonce = pwcrypt.generateNonce();
  nonceStore.set(username, { nonce, expires: Date.now() + NONCE_TTL_MS });
  return nonce;
}

/**
 * そのユーザー名に発行済みのノンスで、暗号化されたパスワードを復号する。
 * ノンスは成功・失敗にかかわらず1回使ったら破棄する（盗み見た暗号文の再送を防ぐ）。
 * ノンスがない・期限切れ・復号できない場合は null。
 */
function decryptPasswordWithNonce(username, cipher) {
  const entry = nonceStore.get(username);
  if (!entry) return null;
  nonceStore.delete(username);
  if (Date.now() > entry.expires) return null;
  return pwcrypt.decryptPassword(cipher, entry.nonce);
}

setInterval(() => {
  const now = Date.now();
  for (const [u, e] of nonceStore) if (now > e.expires) nonceStore.delete(u);
}, 60 * 1000).unref();

// ── CMD=54 成功の記録（CMD=2の認可用）──
const LOGIN_VALID_MS = 5 * 60 * 1000;          // ログイン有効時間（5分）
const DELETE_REQUIRE_AUTHOR_MATCH = true;      // trueなら「ログインした職人名＝コースの作者」も要求
const loginVerified = new Map();               // username -> { author, at }

function recordLoginSuccess(username, author) {
  loginVerified.set(username, { author, at: Date.now() });
}
function getValidLogin(username) {
  const e = loginVerified.get(username);
  if (!e) return null;
  if (Date.now() - e.at > LOGIN_VALID_MS) { loginVerified.delete(username); return null; }
  return e;
}
setInterval(() => {
  const now = Date.now();
  for (const [u, e] of loginVerified) if (now - e.at > LOGIN_VALID_MS) loginVerified.delete(u);
}, 60 * 1000).unref();

function parseUserId(s, pos = 0) {
  const { value, next } = decodeLenLen(s, pos);
  return { userId: String(value), next };
}
function parseCmd(s, pos) {
  const { value, next } = decodeLen(s, pos);
  return { cmd: value, next };
}

async function sendCloud(setter, name, value) {
  await setter(name, String(value));
  await sleep(SEND_INTERVAL);
}

// CMD=10〜19のデータを全件送り終えたことをクライアントに知らせる（基礎データのみ）
async function sendEndMarker(setter, userId) {
  await sendCloud(setter, randomCloud(), encodeLenLen(parseInt(userId)) + encodeLen(CMD.END_MARKER));
}

async function sendEncodedItems(setter, userId, cmd, items) {
  const header = encodeLenLen(parseInt(userId)) + encodeLen(cmd);
  const maxLen = CLOUD_MAX_LEN;
  let buffer = "";
  for (const item of items) {
    if (buffer.length > 0 && (header + buffer + item).length > maxLen) {
      await sendCloud(setter, randomCloud(), header + buffer);
      buffer = "";
    }
    buffer += item;
  }
  if (buffer.length > 0) {
    await sendCloud(setter, randomCloud(), header + buffer);
  }
}

// ── 職人名の色（CMD=3,10〜19 の、職人名の後ろの「公式ユーザー」の値）──
//   0=通常 / 1=青(公式) / 2=緑 / 5=紫。優先順位は 公式(青) > 紫 > 緑。
//   公式: official_makers にいる職人
//   紫:   直近1週間のオンライン時間(onlineUsernames に載っていた時間)が最も長いユーザー名の職人
//         （投稿も職人登録もしていないユーザー名と、公式職人が紐づくユーザー名は飛ばして次の人）
//   緑:   コース/職人/バトルの各ランキング(週間・全期間)の1位の職人
//   紫・緑の対象は DB から求めて AUTHOR_COLOR_CACHE_MS の間キャッシュする（送信のたびには集計しない）
const AUTHOR_COLOR = { NORMAL: 0, OFFICIAL: 1, GREEN: 2, PURPLE: 5 };
const AUTHOR_COLOR_CACHE_MS = 60 * 1000;
let authorColorCache = { at: 0, purple: null, purpleInfo: null, green: new Set(), greenSources: {} };
let authorColorPromise = null;

async function getAuthorColors() {
  if (Date.now() - authorColorCache.at < AUTHOR_COLOR_CACHE_MS) return authorColorCache;
  if (!authorColorPromise) {
    authorColorPromise = db.computeAuthorColors()
      .then(c => {
        const before = `${authorColorCache.purple}|${[...authorColorCache.green].sort().join(",")}`;
        const purpleAuthor = c.purple ? c.purple.author : null;
        authorColorCache = { at: Date.now(), purple: purpleAuthor, purpleInfo: c.purple, green: c.green, greenSources: c.greenSources };
        const after = `${purpleAuthor}|${[...c.green].sort().join(",")}`;
        if (before !== after) {
          console.log(`🎨 職人名の色の対象を更新: 紫=${purpleAuthor ? `${purpleAuthor}(ユーザー名=${c.purple.username}, ${Math.round(c.purple.seconds / 60)}分)` : "なし"} / 緑=${JSON.stringify(c.greenSources)}`);
        }
      })
      .catch(e => {
        // 失敗したときは前回の対象をそのまま使い、次の呼び出しで再試行する
        console.error("職人名の色の対象の取得失敗:", e.message);
      })
      .finally(() => { authorColorPromise = null; });
  }
  await authorColorPromise;
  return authorColorCache;
}

function authorColorValue(author, isOfficial, colors) {
  if (isOfficial)                                return AUTHOR_COLOR.OFFICIAL;
  if (colors.purple && colors.purple === author) return AUTHOR_COLOR.PURPLE;
  if (colors.green.has(author))                  return AUTHOR_COLOR.GREEN;
  return AUTHOR_COLOR.NORMAL;
}

function encodeCourseInfo(row, index, ownerColor) {
  const clearRate = row.attempt_count > 0
    ? Math.round(row.clear_count / row.attempt_count * 10000) / 100
    : 0;
  const clearRateEncoded = Math.round(clearRate * 100);
  return encodeLen(index)
    + encodeLen(row.like_count)
    + encodeLen(row.play_count)
    + encodeLen(clearRateEncoded)
    + encodeText(row.title)
    + encodeAlphabet(row.id)
    + encodeAlphabet(row.author)
    + encodeLen(row.posted_at)
    + encodeLen(ownerColor)
    + encodeLen(row.red ? 1 : 0);
}

async function sendCourseList(setter, userId, cmd, rows) {
  const [officialRes, colors] = await Promise.all([
    db.pool.query("SELECT name FROM official_makers"),
    getAuthorColors(),
  ]);
  const officialSet = new Set(officialRes.rows.map(r => r.name));
  const items = rows.map((row, i) => encodeCourseInfo(row, i + 1, authorColorValue(row.author, officialSet.has(row.author), colors)));
  await sendEncodedItems(setter, userId, cmd, items);
}

// CMD=16,17,19共通: 何番目(Len) + author(alphabet) + 職人ポイント(Len)
//   + 直近投稿日(LenLen) + 職人名の色(Len, 0=通常/1=青(公式)/2=緑/5=紫)
// ※いいね数・プレイ数は送らない
function encodeMakerRankRow(row, index, colors) {
  return encodeLen(index)
    + encodeAlphabet(row.author)
    + encodeLen(Math.round(row.point))
    + encodeLenLen(minutesToDateTimeInt(row.latest_posted_at))
    + encodeLen(authorColorValue(row.author, row.is_official, colors));
}

// CMD=82,83共通: 順位(Len) + author(alphabet) + 勝利数(Len) + レート(Len) + 職人名の色(Len, 0=通常/1=青(公式)/2=緑/5=紫)
//   + バトルのプレイ回数(Len。CMD=82,83とも全期間) + 最終バトルプレイ時刻(LenLen、日本時間の年月日時分 例: 202607231230。一度もプレイしていなければ-1)
//   CMD=82の勝利数は週間の勝利数、CMD=83の勝利数は全期間の勝利数
function encodeBattleRankRow(row, index, ownerColor) {
  return encodeLen(index)
    + encodeAlphabet(row.author)
    + encodeLen(row.wins)
    + encodeLen(row.rating)
    + encodeLen(ownerColor)
    + encodeLen(row.playCount || 0)
    + encodeLenLen(row.lastPlayedAt > 0
      ? minutesToDateTimeInt(Math.floor((row.lastPlayedAt * 1000 - Date.UTC(2000, 0, 1)) / 60000))
      : -1);
}

async function sendBattleRankingList(setter, userId, cmd, rows) {
  const [officialRes, colors] = await Promise.all([
    db.pool.query("SELECT name FROM official_makers"),
    getAuthorColors(),
  ]);
  const officialSet = new Set(officialRes.rows.map(r => r.name));
  const items = rows.map((row, i) => encodeBattleRankRow(row, i + 1, authorColorValue(row.author, officialSet.has(row.author), colors)));
  await sendEncodedItems(setter, userId, cmd, items);
}

async function sendMakerRankingList(setter, userId, cmd, rows) {
  const colors = await getAuthorColors();
  const items = rows.map((row, i) => encodeMakerRankRow(row, i + 1, colors));
  await sendEncodedItems(setter, userId, cmd, items);
}

// CMD=18: author(alphabet) + 職人ポイント(全期間)(Len) + 総いいね数(Len) + 総プレイ数(Len)
//   + 全体順位(Len) + 週間順位(Len) + 直近投稿日(LenLen、未投稿の場合は-1) + 職人名の色(Len, 0=通常/1=青(公式)/2=緑/5=紫) + 投稿コース数(Len)
function encodeMakerInfo(row, colors) {
  const latestPostedEncoded = row.latest_posted_at > 0
    ? encodeLenLen(minutesToDateTimeInt(row.latest_posted_at))
    : encodeLenLen(-1);
  return encodeAlphabet(row.author)
    + encodeLen(row.maker_point)
    + encodeLen(row.total_likes)
    + encodeLen(row.total_plays)
    + encodeLen(row.all_time_rank)
    + encodeLen(row.weekly_rank)
    + latestPostedEncoded
    + encodeLen(authorColorValue(row.author, row.is_official, colors))
    + encodeLen(row.total_courses);
}

async function sendCourseData(setter, userId, stageData) {
  const headerBase = encodeLenLen(parseInt(userId)) + encodeLen(CMD.GET_COURSE);
  const maxLen = CLOUD_MAX_LEN;
  const overhead = headerBase.length + 2 + 2;
  const chunkSize = maxLen - overhead;
  const totalChunks = Math.ceil(stageData.length / chunkSize);
  const totalEnc = encodeLen(totalChunks);
  for (let i = 0; i < totalChunks; i++) {
    const seq = i + 1;
    const chunk = stageData.slice(i * chunkSize, (i + 1) * chunkSize);
    await sendCloud(setter, randomCloud(), headerBase + totalEnc + encodeLen(seq) + chunk);
  }
  await sendCloud(setter, randomCloud(), headerBase + totalEnc + encodeLen(0));
}

// オンライン対戦のコース送信（CMD=81/85共通）:
//   1) CMD=30と同じ形式のコースデータ → 2) 送り終えたらCMD=84(タイトル + 職人名 + コースID)
//   targetId は返信の userId の部分（CMD=81ではルームID、CMD=85では要求したユーザーのuserId）。
//   コースデータはcloud1〜4のみで送る（cloud5〜8はクライアント同士の対戦通信用）。
async function sendBattleCourse(setter, targetId, row) {
  await sendCourseData(setter, targetId, row.stage_data);
  await sendCloud(setter, randomCloud(CLOUD_VARS_SERVER),
    encodeLenLen(targetId) + encodeLen(CMD.GET_ONLINECOURSE_INFO) + encodeText(row.title) + encodeAlphabet(row.author) + encodeAlphabet(row.id));
}

function isValidNum(value) { return typeof value === "number" && !isNaN(value) && isFinite(value); }
function isValidStr(value) { return typeof value === "string" && value.length > 0; }

async function handleRequest(s, setter, getOnlineUsers) {
  let pos = 0;
  const { userId, next: p1 } = parseUserId(s, pos); pos = p1;
  if (!userId || isNaN(parseInt(userId))) { console.warn("⚠️ 不正なユーザーID:", userId); return; }
  const { cmd, next: p2 } = parseCmd(s, pos); pos = p2;
  if (!isValidNum(cmd)) { console.warn("⚠️ 不正なコマンドコード:", cmd); return; }

  let username;
  try {
    const { value, next } = decodeAlphabet(s, pos);
    username = value;
    pos = next;
  } catch (e) {
    if (cmd === CMD.GET_STATS) {
      await sendCloud(setter, randomCloud(), encodeLenLen(parseInt(userId)) + encodeLen(407));
      return;
    }
    console.warn("⚠️ usernameデコード失敗:", e.message); return;
  }
  if (!isValidStr(username)) {
    if (cmd === CMD.GET_STATS) {
      await sendCloud(setter, randomCloud(), encodeLenLen(parseInt(userId)) + encodeLen(407));
      return;
    }
    console.warn("⚠️ 不正なusername:", username); return;
  }

  // CMD=2: コース削除（CMD=54でログイン成功してから5分以内のみ有効）
  if (cmd === CMD.DELETE_COURSE) {
    const { value: courseId } = decodeAlphabet(s, pos);
    let success = false;
    const login = getValidLogin(username);
    if (!login) {
      console.warn(`⚠️ 削除拒否(CMD=54未認証/期限切れ): ${username}`);
    } else if (isValidStr(courseId)) {
      try {
        if (DELETE_REQUIRE_AUTHOR_MATCH) {
          const course = await db.getCourseById(courseId);
          if (course && course.author === login.author) {
            success = !!(await db.deleteCourse(courseId));
          } else {
            console.warn(`⚠️ 削除拒否(作者不一致): ${username} -> ${courseId}`);
          }
        } else {
          success = !!(await db.deleteCourse(courseId));
        }
      } catch (e) {
        console.error("コース削除失敗:", e.message);
        success = false;
      }
    }
    await sendCloud(setter, randomCloud(), encodeLenLen(parseInt(userId)) + encodeLen(CMD.DELETE_COURSE) + encodeLen(success ? 1 : 0));
    return;
  }

  if (cmd === CMD.RANDOM || cmd === CMD.WEEKLY || cmd === CMD.ALL_TIME || cmd === CMD.NEW_ARRIVAL || cmd === CMD.RECOMMENDED) {
    const { value: limit, next: p3 } = decodeLen(s, pos); pos = p3;
    if (!isValidNum(limit) || limit <= 0) { console.warn("⚠️ 不正なlimit:", limit); return; }
    let rows;
    if      (cmd === CMD.RANDOM)      rows = await db.getRandomCourses(limit);
    else if (cmd === CMD.WEEKLY)      rows = await db.getWeeklyRanking(limit);
    else if (cmd === CMD.NEW_ARRIVAL) rows = await db.getNewArrivalCourses(limit);
    else if (cmd === CMD.RECOMMENDED) rows = await db.getRecommendedCourses(limit);
    else                               rows = await db.getAllTimeRanking(limit);
    await sendCourseList(setter, userId, cmd, rows);
    await sendEndMarker(setter, userId);
    return;
  }

  if (cmd === CMD.SEARCH_ID) {
    const { value: courseId } = decodeAlphabet(s, pos);
    if (!isValidStr(courseId)) { console.warn("⚠️ 不正なcourseId:", courseId); return; }
    const rows = await db.searchByCourseId(courseId);
    if (!rows.length) {
      await sendCloud(setter, randomCloud(), encodeLenLen(parseInt(userId)) + encodeLen(300));
      return;
    }
    await sendCourseList(setter, userId, cmd, rows);
    await sendEndMarker(setter, userId);
    return;
  }

  if (cmd === CMD.SEARCH_AUTHOR) {
    const { value: author, next: p3 } = decodeAlphabet(s, pos); pos = p3;
    if (!isValidStr(author)) { console.warn("⚠️ 不正なauthor:", author); return; }
    const { value: limit } = decodeLen(s, pos);
    if (!isValidNum(limit) || limit <= 0) { console.warn("⚠️ 不正なlimit:", limit); return; }
    const rows = await db.searchByAuthor(author, limit);
    if (!rows.length) {
      await sendCloud(setter, randomCloud(), encodeLenLen(parseInt(userId)) + encodeLen(300));
      return;
    }
    await sendCourseList(setter, userId, cmd, rows);
    await sendEndMarker(setter, userId);
    return;
  }

  if (cmd === CMD.MAKER_RANK_WEEK || cmd === CMD.MAKER_RANK_ALL) {
    const { value: limit } = decodeLen(s, pos);
    if (!isValidNum(limit) || limit <= 0) { console.warn("⚠️ 不正なlimit:", limit); return; }
    const rows = cmd === CMD.MAKER_RANK_WEEK
      ? await db.getMakerRankingWeek(limit)
      : await db.getMakerRankingAllTime(limit);
    await sendMakerRankingList(setter, userId, cmd, rows);
    await sendEndMarker(setter, userId);
    return;
  }

  if (cmd === CMD.MAKER_INFO) {
    const { value: targetAuthor } = decodeAlphabet(s, pos);
    if (!isValidStr(targetAuthor)) { console.warn("⚠️ 不正なauthor:", targetAuthor); return; }
    const info = await db.getMakerInfo(targetAuthor);
    if (!info) {
      await sendCloud(setter, randomCloud(), encodeLenLen(parseInt(userId)) + encodeLen(300));
      return;
    }
    const payload = encodeLenLen(parseInt(userId)) + encodeLen(CMD.MAKER_INFO) + encodeMakerInfo(info, await getAuthorColors());
    await sendCloud(setter, randomCloud(), payload);
    await sendEndMarker(setter, userId);
    return;
  }

  // CMD=80: オンライン対戦の職人情報
  // リクエスト: 基礎データ(userId + cmd + username) + 職人名(alphabet)
  // 返信: userId(LenLen) + cmd(Len) + バトルレート(Len) + 週間バトルランキング順位(Len)
  //        + 全週間バトルランキング順位(Len) + 総試合数(Len) + 勝利回数(Len)
  //        + 職人名の色(Len, 0=通常/1=青(公式)/2=緑/5=紫) ← 一番最後
  // 対象の職人が存在しない場合は CMD=300 を返す（CMD=18と同じ）
  if (cmd === CMD.GET_ONLINE_MAKER_INFO) {
    const { value: targetAuthor } = decodeAlphabet(s, pos);
    if (!isValidStr(targetAuthor)) { console.warn("⚠️ 不正なauthor:", targetAuthor); return; }
    const info = await db.getOnlineMakerInfo(targetAuthor);
    if (!info) {
      await sendCloud(setter, randomCloud(), encodeLenLen(parseInt(userId)) + encodeLen(300));
      return;
    }
    const payload = encodeLenLen(parseInt(userId))
      + encodeLen(CMD.GET_ONLINE_MAKER_INFO)
      + encodeLen(info.rating)
      + encodeLen(info.weekly_rank)
      + encodeLen(info.all_rank)
      + encodeLen(info.matches)
      + encodeLen(info.wins)
      + encodeLen(authorColorValue(targetAuthor, await db.isOfficialMaker(targetAuthor), await getAuthorColors()));
    await sendCloud(setter, randomCloud(), payload);
    return;
  }

  // CMD=81 start_course-loading: ルームのコースデータと基本情報を、ルーム全員へ一斉送信する
  // リクエスト: 基礎データ(userId + cmd + username) + ルームID(Len)。ルームホスト（最初にルームを立ち上げたユーザー）が送る。
  // 返信（どちらも userId の部分を「ルームID」にして送る。ルームIDあてなので、ホスト以外の参加者も同時に受信できる）:
  //   1) CMD=30(GET_COURSE)と同じ形式のコースデータ
  //   2) 1)を全部送り終えた後に、CMD=84(GET_ONLINECOURSE_INFO)としてコースの基本情報を自動送信
  //      = roomId(LenLen) + cmd(Len) + コースのタイトル(text) + コースを作った職人名(alphabet) + コースID(alphabet)
  //      （CMD=84はクライアントから受け取らない。返信専用）
  // ※返信はcloud1〜4のみを使う（cloud5〜8はオンライン対戦のクライアント間通信用）。
  // コースは、ルームIDごとに世界のコースからランダムに選出して一定時間覚えておく。
  // 選出できるコースがない／コースが見つからない場合は、ルームIDあてに CMD=300 だけを送る。
  if (cmd === CMD.START_COURSE_LOADING) {
    if (await db.isUserBanned(username)) {
      console.warn(`⚠️ [battle] CMD=81 拒否: ${username} はBANされています → CMD=400を返信`);
      await sendCloud(setter, randomCloud(), encodeLenLen(parseInt(userId)) + encodeLen(CMD.BANNED));
      return;
    }
    const { value: roomId, next: r1 } = decodeLen(s, pos); pos = r1;
    if (!isValidNum(roomId)) { console.warn("⚠️ 不正なルームID:", roomId); return; }
    console.log(`📥 [battle] CMD=81 受信: 送信者=${username} ルーム=${roomId}`);

    // ルームIDの後に、参加人数(Len) + 参加者の職人名(alphabet)×人数 が続く。レート更新(CMD=86)のために保存しておく。
    // 読み取れなくてもコースの送信は続ける（その場合、このルームの結果(CMD=86)は無視される）。
    let unauthenticatedAuthors = null; // 参加者の読み取りに成功した場合だけ、未認証の職人名の配列が入る
    let playersToCount = [];           // コースのプレイ回数に数える参加者の職人名（ルームを初めて登録できた1回目だけ。再送では空）
    try {
      const { value: count, next: r2 } = decodeLen(s, pos); pos = r2;
      if (!isValidNum(count) || count < 1 || count > db.BATTLE_MAX_PLAYERS) throw new Error(`不正な参加人数: ${count}`);
      const names = [];
      for (let i = 0; i < count; i++) {
        const { value: name, next } = decodeAlphabet(s, pos); pos = next;
        if (!isValidStr(name)) throw new Error("不正な参加者名");
        names.push(name);
      }
      if (new Set(names).size !== names.length) throw new Error("参加者名が重複しています");
      console.log(`   [battle] ルーム ${roomId}: 参加人数=${count} 参加者=[${names.join(", ")}]` + (pos < s.length ? `（未使用の残りデータ ${s.length - pos}文字）` : ""));
      const registered = await db.startBattleRoom(roomId, names);
      if (registered) {
        console.log(`   [battle] ルーム ${roomId}: 参加者を保存しました（10分のカウント開始）`);
        playersToCount = names;
      }
      else console.log(`   [battle] ルーム ${roomId}: 精算前のルームが既にあるため、参加者・開始時刻は上書きしません（再送扱い）`);
      unauthenticatedAuthors = await db.getUnauthenticatedAuthors(names);
    } catch (e) {
      console.warn(`⚠️ [battle] ルーム ${roomId} の参加者を保存できません（残りデータ: "${s.slice(pos, pos + 60)}"）:`, e.message);
    }

    // CMD=87で認証されていない（または期限切れの）職人が参加者にいる場合は、コースを送信せずCMD=409を送る
    if (unauthenticatedAuthors && unauthenticatedAuthors.length) {
      console.warn(`⚠️ [battle] CMD=81: ルーム ${roomId} に未認証の職人がいるため、コースを送信せずCMD=409を送信します。未認証=[${unauthenticatedAuthors.join(", ")}]`);
      await sendCloud(setter, randomCloud(), encodeLenLen(roomId) + encodeLen(CMD.NOT_ENCRYPTED));
      return;
    }

    const courseId = await db.getBattleRoomCourse(roomId);
    const row = courseId ? await db.getCourseById(courseId) : null;
    if (!row) {
      await sendCloud(setter, randomCloud(), encodeLenLen(roomId) + encodeLen(300));
      return;
    }
    await sendBattleCourse(setter, roomId, row);
    // 選ばれたコースのプレイ回数を、参加人数ぶん増やす（再送の場合は増やさない）。
    // 通常のプレイと同じく、コースの作者（その職人名の参加者）の分は数えない
    const playCountToAdd = playersToCount.filter(n => n !== row.author).length;
    if (playCountToAdd > 0) {
      await db.incrementPlayBy(row.id, playCountToAdd);
      console.log(`   [battle] ルーム ${roomId}: コース ${row.id} のプレイ回数を ${playCountToAdd} 増やしました（参加${playersToCount.length}人、作者の分は除く）`);
    }
    return;
  }

  // CMD=86: オンライン対戦の結果報告（ルーム全員が送る。最初の1件だけ処理し、以降は無視）
  // リクエスト: 基礎データ + ルームID(Len) + (職人名(alphabet) + クリアタイム(Len)) × 参加人数
  //   参加人数と参加者はCMD=81で保存済みのものを使う。送信者(username)は確認しない（誰が送っても、最初の1件を処理する）。
  //   クリアタイム: クリアまでのtick数（最小が勝ち、同値は同時ゴールで全員勝ち）/ 0=切断して退出 / -1=クリアできず
  // 返信: userId の部分をルームIDにして、CMD=86 + (職人名(alphabet) + 新しいレート(Len)) × 参加人数
  //   （引き分け・タイムアウトでもレートを送る。レートの計算は database.js の finishBattleRoom を参照）
  // CMD=81から10分以上経ってから届いた場合は、結果なし（タイムアウト・レート変動なし）として精算される。
  if (cmd === CMD.BATTLE_RESULT) {
    if (await db.isUserBanned(username)) {
      console.warn(`⚠️ [battle] CMD=86 拒否: ${username} はBANされています → CMD=400を返信`);
      await sendCloud(setter, randomCloud(), encodeLenLen(parseInt(userId)) + encodeLen(CMD.BANNED));
      return;
    }
    const { value: roomId, next: r1 } = decodeLen(s, pos); pos = r1;
    if (!isValidNum(roomId)) { console.warn("⚠️ 不正なルームID:", roomId); return; }
    console.log(`📥 [battle] CMD=86 受信: 送信者=${username} ルーム=${roomId} データ長=${s.length}`);
    const info = await db.getBattleRoomInfo(roomId);
    if (!info) { console.warn(`⚠️ [battle] CMD=86 無視: ルーム ${roomId} はCMD=81で登録されていません（81の参加者保存に失敗した、またはルームIDが違う）`); return; }
    if (info.settled) { console.log(`   [battle] CMD=86 無視: ルーム ${roomId} は精算済みです（2件目以降の結果）`); return; }
    const participants = info.participants;
    console.log(`   [battle] ルーム ${roomId}: 登録済みの参加者=[${participants.join(", ")}]（${participants.length}人） CMD=81から${info.elapsedSec}秒`);

    // CMD=87で認証されていない（または期限切れの）職人が参加者にいる場合は、結果を処理せずCMD=409を送る
    const unauthenticatedAuthors = await db.getUnauthenticatedAuthors(participants);
    if (unauthenticatedAuthors.length) {
      console.warn(`⚠️ [battle] CMD=86: ルーム ${roomId} に未認証の職人がいるため、結果を処理せずCMD=409を送信します。未認証=[${unauthenticatedAuthors.join(", ")}]`);
      await sendCloud(setter, randomCloud(), encodeLenLen(roomId) + encodeLen(CMD.NOT_ENCRYPTED));
      return;
    }

    const results = [];
    try {
      for (let i = 0; i < participants.length; i++) {
        const { value: name, next: a } = decodeAlphabet(s, pos); pos = a;
        const { value: time, next: b } = decodeLen(s, pos); pos = b;
        if (!isValidStr(name) || !isValidNum(time)) throw new Error(`${i + 1}人目のデータが不正（name=${JSON.stringify(name)}, time=${time}）`);
        results.push({ author: name, time });
      }
    } catch (e) {
      console.warn(`⚠️ [battle] CMD=86 無視: ルーム ${roomId} の結果を読み取れません: ${e.message}`
        + ` / ここまでに読めた結果=[${results.map(r => `${r.author}:${r.time}`).join(", ")}] / 登録人数=${participants.length}`);
      return;
    }
    console.log(`   [battle] ルーム ${roomId}: 受信した結果=[${results.map(r => `${r.author}:${r.time}`).join(", ")}]`
      + (pos < s.length ? ` ⚠️ 読み取り後に未使用データが${s.length - pos}文字あります` : ""));
    const out = await db.finishBattleRoom(roomId, results);
    if (out.status === "invalid") {
      console.warn(`⚠️ [battle] CMD=86 無視: ルーム ${roomId} の職人名が参加者と一致しません（送信者=${username}）`
        + ` 登録=[${out.expected.join(", ")}] 受信=[${out.received.join(", ")}]`);
      return;
    }
    if (out.status === "ignored") {
      const why = {
        room_not_found: "ルームが未登録です",
        already_settled: "すでに精算済みです（先に届いた結果で処理されました）",
        not_expired: "対象外です",
      }[out.reason] || out.reason;
      console.log(`   [battle] CMD=86 無視: ルーム ${roomId} ${why}`);
      return;
    }
    const outcomeLabel = { normal: "通常", draw: "引き分け（レート変動なし）", timeout: "結果なし（タイムアウト・レート変動なし）" }[out.outcome] || out.outcome;
    console.log(`🏁 [battle] ルーム ${roomId} 精算: ${outcomeLabel}${out.lateResult ? " ※10分を過ぎてから結果が届いたため" : ""}（${out.elapsedSec}秒経過）`);
    if (out.winners.length) console.log(`   [battle] 勝者=[${out.winners.join(", ")}] 敗者=[${out.losers.join(", ")}]`);
    for (const p of out.players) {
      const t = results.find(r => r.author === p.author)?.time;
      const kind = t > 0 ? `${t}tick` : t === 0 ? "切断(0)" : `未クリア(${t})`;
      console.log(`   [battle]   ${p.author}: ${kind} → レート ${p.rating}（${p.delta >= 0 ? "+" : ""}${p.delta}）`);
    }
    const payload = encodeLenLen(roomId) + encodeLen(CMD.BATTLE_RESULT)
      + out.players.map(p => encodeAlphabet(p.author) + encodeLen(p.rating)).join("");
    await sendCloud(setter, randomCloud(), payload);
    console.log(`   [battle] ルーム ${roomId}: CMD=86 の返信を送信しました（${out.players.length}人分）`);
    return;
  }

  // CMD=85 get_coursedata_individual: CMD=81でコースの取得に失敗したユーザーが、ルームのコースを再取得する
  // リクエスト: CMD=81と同じ。基礎データ(userId + cmd + username) + ルームID(Len)
  // 返信（userId はそのまま要求したユーザーのもの。ルーム全員ではなく、そのユーザーだけに届く）:
  //   1) CMD=30と同じ形式のコースデータ
  //   2) 送り終えたらCMD=84（タイトル(text) + 職人名(alphabet)）
  // コースは「CMD=81でそのルームに選出済みのコース」を返す（再選出はしない。他の参加者と同じコースにするため）。
  // ルームのコースが未選出／期限切れ／コースが見つからない場合は、userIdあてに CMD=300 を返す。
  if (cmd === CMD.GET_COURSEDATA_INDIVIDUAL) {
    const { value: roomId } = decodeLen(s, pos);
    if (!isValidNum(roomId)) { console.warn("⚠️ 不正なルームID:", roomId); return; }
    console.log(`📥 [battle] CMD=85 受信: 送信者=${username} userId=${userId} ルーム=${roomId}`);

    // CMD=87で認証されていない（または期限切れの）職人が、このルームの参加者（CMD=81で保存済み）にいる場合は、
    // コースを送信せずCMD=409を送る。参加者情報が無い場合は確認できないので、これまで通り送信する。
    const roomInfo = await db.getBattleRoomInfo(roomId);
    if (roomInfo) {
      const unauthenticatedAuthors = await db.getUnauthenticatedAuthors(roomInfo.participants);
      if (unauthenticatedAuthors.length) {
        console.warn(`⚠️ [battle] CMD=85: ルーム ${roomId} に未認証の職人がいるため、コースを送信せずCMD=409を送信します。未認証=[${unauthenticatedAuthors.join(", ")}]`);
        await sendCloud(setter, randomCloud(), encodeLenLen(parseInt(userId)) + encodeLen(CMD.NOT_ENCRYPTED));
        return;
      }
    }

    const courseId = await db.peekBattleRoomCourse(roomId);
    const row = courseId ? await db.getCourseById(courseId) : null;
    if (!row) {
      console.warn(`⚠️ [battle] CMD=85: ルーム ${roomId} のコースが見つかりません（${courseId ? "コースが削除済み" : "未選出または期限切れ"}）→ CMD=300を返信`);
      await sendCloud(setter, randomCloud(), encodeLenLen(parseInt(userId)) + encodeLen(300));
      return;
    }
    console.log(`   [battle] CMD=85: ルーム ${roomId} のコース ${courseId}「${row.title}」を userId=${userId} に送信`);
    await sendBattleCourse(setter, parseInt(userId), row);
    return;
  }

  // CMD=87 user_authentication: クライアントから、ログイン中の職人名を知らせる。その職人名を認証済みにする（一定時間で失効）。
  //   usernameではなく職人名そのものに対する認証。CMD=81/85/86で、ルームの参加者にこの認証が無い（または失効した）職人がいた場合、
  //   その処理は行わず、代わりにCMD=409（アップデートしてください、の通知）を送る。
  // リクエスト: 基礎データ + ログイン中の職人名(alphabet)
  // 返信: userIdはそのまま + CMD=87 のみ（データなし。認証を受け付けたことの確認用）
  if (cmd === CMD.USER_AUTH) {
    let author;
    try {
      ({ value: author } = decodeAlphabet(s, pos));
      if (!isValidStr(author)) throw new Error("職人名が不正です");
    } catch (e) {
      console.warn(`⚠️ [battle] CMD=87 読み取り失敗（送信者=${username}）:`, e.message);
      return;
    }
    await db.recordAuthentication(author);
    console.log(`🔐 [battle] CMD=87 認証: 職人「${author}」（送信者=${username}）を認証済みにしました`);
    await sendCloud(setter, randomCloud(), encodeLenLen(parseInt(userId)) + encodeLen(CMD.USER_AUTH));
    return;
  }

  // CMD=82: 週間バトルランキング / CMD=83: 全期間バトルランキング
  // リクエスト: 基礎データ + 最大件数(Len)
  // 返信: CMD=16と同じく、1行ごとに 順位(Len) + 職人名(alphabet) + 勝利数(Len) + レート(Len) + 色(Len) + バトルのプレイ回数(Len) + 最終バトルプレイ時刻(LenLen) を並べて送り、最後にCMD=1000を送る
  if (cmd === CMD.BATTLE_RANK_WEEK || cmd === CMD.BATTLE_RANK_ALL) {
    const { value: limit } = decodeLen(s, pos);
    if (!isValidNum(limit) || limit <= 0) { console.warn("⚠️ 不正なlimit:", limit); return; }
    const rows = cmd === CMD.BATTLE_RANK_WEEK
      ? await db.getBattleRankingWeek(limit)
      : await db.getBattleRankingAll(limit);
    await sendBattleRankingList(setter, userId, cmd, rows);
    await sendEndMarker(setter, userId);
    return;
  }

  // CMD=111: 職人の詳細情報
  // リクエスト: 基礎データ(userId + cmd + username) + 職人名(alphabet)
  // 返信: userId(LenLen) + cmd(Len) + 下の順に並べる（日時はCMD=82と同じ年月日時分。なければ -1）
  //   [色]       職人の色(Len, 0=通常/1=青(公式)/2=緑/5=紫)
  //   [コース]   投稿コース数(Len) 職人ポイント(Len, 全期間。CMD=18と同じ) 総いいね数(Len) 総プレイ回数(Len) 総挑戦回数(Len) 最初の投稿日(LenLen) 最新の投稿日(LenLen)
  //   [バトル]   現在のレート(Len) 総バトル回数(Len) 総勝利回数(Len) 週間の勝利数(Len) 最終バトルプレイ時刻(LenLen)
  //   [アカウント] 職人登録の日時(LenLen) 最終ログイン(LenLen) 週間プレイ時間(分, Len)
  //   [不正検知] 不正いいね自動検知回数(Len)
  // 対象の職人が存在しない場合は CMD=300 を返す（CMD=18,80と同じ）
  if (cmd === CMD.GET_DETAILED_INFO) {
    const { value: targetAuthor } = decodeAlphabet(s, pos);
    if (!isValidStr(targetAuthor)) { console.warn("⚠️ 不正なauthor:", targetAuthor); return; }
    const d = await db.getMakerDetail(targetAuthor);
    if (!d) {
      await sendCloud(setter, randomCloud(), encodeLenLen(parseInt(userId)) + encodeLen(300));
      return;
    }
    const fromMin = m => m > 0 ? minutesToDateTimeInt(m) : -1;
    const fromSec = t => t > 0 ? minutesToDateTimeInt(Math.floor((t * 1000 - Date.UTC(2000, 0, 1)) / 60000)) : -1;
    const payload = encodeLenLen(parseInt(userId)) + encodeLen(CMD.GET_DETAILED_INFO)
      + encodeLen(authorColorValue(targetAuthor, await db.isOfficialMaker(targetAuthor), await getAuthorColors()))
      + encodeLen(d.courseCount) + encodeLen(d.makerPoint) + encodeLen(d.totalLikes) + encodeLen(d.totalPlays) + encodeLen(d.totalAttempts)
      + encodeLenLen(fromMin(d.firstPostedMin)) + encodeLenLen(fromMin(d.latestPostedMin))
      + encodeLen(d.rating) + encodeLen(d.matches) + encodeLen(d.wins) + encodeLen(d.weeklyWins)
      + encodeLenLen(fromSec(d.lastPlayedAtSec))
      + encodeLenLen(fromSec(d.registeredAtSec)) + encodeLenLen(fromSec(d.lastLoginAtSec)) + encodeLen(Math.floor(d.weeklyPlaySeconds / 60))
      + encodeLen(d.fraudDetections);
    await sendCloud(setter, randomCloud(), payload);
    return;
  }

  // CMD=110: プレイ時間ランキング（直近1週間のオンライン時間順）
  // リクエスト: 基礎データ + 最大件数(Len)
  // 返信: 1行ごとに 順位(Len) + 職人名(alphabet) + オンライン時間(分, Len。秒は切り捨て) + 職人名の色(Len) を並べて送り、最後にCMD=1000を送る
  if (cmd === CMD.PLAYTIME_RANK) {
    const { value: limit } = decodeLen(s, pos);
    if (!isValidNum(limit) || limit <= 0) { console.warn("⚠️ 不正なlimit:", limit); return; }
    const rows = await db.getPlaytimeRanking(limit);
    const [officialRes, colors] = await Promise.all([
      db.pool.query("SELECT name FROM official_makers"),
      getAuthorColors(),
    ]);
    const officialSet = new Set(officialRes.rows.map(r => r.name));
    const items = rows.map((row, i) => encodeLen(i + 1) + encodeAlphabet(row.author) + encodeLen(Math.floor(row.seconds / 60))
      + encodeLen(authorColorValue(row.author, officialSet.has(row.author), colors)));
    await sendEncodedItems(setter, userId, cmd, items);
    await sendEndMarker(setter, userId);
    return;
  }

  if (cmd === CMD.OFFICIAL_MAKER) {
    const { value: limit } = decodeLen(s, pos);
    if (!isValidNum(limit) || limit <= 0) { console.warn("⚠️ 不正なlimit:", limit); return; }
    const rows = await db.getOfficialMakers(limit);
    await sendMakerRankingList(setter, userId, cmd, rows);
    await sendEndMarker(setter, userId);
    return;
  }

  // CMD=55: パスワード暗号化用のノンスを発行して返す（リクエストは userId + cmd + username のみ）
  // 返信: userId(LenLen) + cmd(Len) + nonce(alphabet、0-9a-zの8文字)
  if (cmd === CMD.GET_NONCE) {
    const nonce = issueNonce(username);
    await sendCloud(setter, randomCloud(), encodeLenLen(parseInt(userId)) + encodeLen(CMD.GET_NONCE) + encodeAlphabet(nonce));
    return;
  }

  if (cmd === CMD.REGISTER_CHECK_AUTHOR) {
    const { value: targetAuthor } = decodeAlphabet(s, pos);
    if (!isValidStr(targetAuthor)) { console.warn("⚠️ 不正なauthor:", targetAuthor); return; }
    let result;
    if (await db.isAuthorConfirmed(targetAuthor)) result = 3;
    else if (await db.isAuthorUsedBeforeCutoff(targetAuthor)) result = 1;
    else result = 2;
    await sendCloud(setter, randomCloud(), encodeLenLen(parseInt(userId)) + encodeLen(CMD.REGISTER_CHECK_AUTHOR) + encodeLen(result));
    return;
  }

  if (cmd === CMD.REGISTER_CHECK_USERNAME) {
    const { value: targetAuthor, next: q1 } = decodeAlphabet(s, pos);
    const { value: targetUsername } = decodeAlphabet(s, q1);
    if (!isValidStr(targetAuthor) || !isValidStr(targetUsername)) {
      console.warn("⚠️ 不正な入力:", targetAuthor, targetUsername); return;
    }
    const used = await db.hasUsernameUsedAuthorBeforeCutoff(targetAuthor, targetUsername);
    await sendCloud(setter, randomCloud(), encodeLenLen(parseInt(userId)) + encodeLen(CMD.REGISTER_CHECK_USERNAME) + encodeLen(used ? 1 : 0));
    return;
  }

  if (cmd === CMD.REGISTER_SUBMIT) {
    const { value: targetAuthor, next: q1 } = decodeAlphabet(s, pos);
    const { value: encryptedPassword, next: q2 } = decodeAlphabet(s, q1);
    const { value: regType } = decodeLen(s, q2);
    if (!isValidStr(targetAuthor) || !isValidStr(encryptedPassword) || !isValidNum(regType)) {
      console.warn("⚠️ 不正な登録リクエスト"); return;
    }

    // BANされているユーザー名は職人登録できない（本登録・仮登録とも）。LIKEのBANと同じくCMD=405を返す
    if (await db.isUserBanned(username)) {
      console.warn(`⚠️ BAN中のユーザー名の職人登録を拒否: ${username}`);
      await sendCloud(setter, randomCloud(), encodeLenLen(parseInt(userId)) + encodeLen(405));
      return;
    }

    // 暗号文の形式(0-9a-zの48文字)でなければ、暗号化されていないパスワードとみなして409を返す
    if (!pwcrypt.isCipherFormat(encryptedPassword)) {
      console.warn(`⚠️ 暗号化されていないパスワード(登録): ${username}`);
      await sendCloud(setter, randomCloud(), encodeLenLen(parseInt(userId)) + encodeLen(CMD.NOT_ENCRYPTED));
      return;
    }

    // パスワードは暗号化されて届く。CMD=55で発行したノンス（1回限り）で復号する
    const password = decryptPasswordWithNonce(username, encryptedPassword);
    if (password === null) {
      console.warn(`⚠️ パスワード復号失敗(登録): ${username}`);
      await sendCloud(setter, randomCloud(), encodeLenLen(parseInt(userId)) + encodeLen(CMD.REGISTER_SUBMIT) + encodeLen(0));
      return;
    }

    // 同じユーザー名で直近30日に5個まで（それ以上は登録できない）
    if (await db.hasReachedMakerRegisterLimit(username)) {
      console.warn(`⚠️ 職人登録の上限(30日間で5個)に達しているため拒否: ${username}`);
      await sendCloud(setter, randomCloud(), encodeLenLen(parseInt(userId)) + encodeLen(CMD.REGISTER_SUBMIT) + encodeLen(0));
      return;
    }

    if (regType === 0) {
      if (await db.hasRegisteredToday(username)) {
        await sendCloud(setter, randomCloud(), encodeLenLen(parseInt(userId)) + encodeLen(CMD.REGISTER_SUBMIT) + encodeLen(0));
        return;
      }
      try {
        await db.registerMakerConfirmed(targetAuthor, username, password);
        await sendCloud(setter, randomCloud(), encodeLenLen(parseInt(userId)) + encodeLen(CMD.REGISTER_SUBMIT) + encodeLen(1));
      } catch (e) {
        await sendCloud(setter, randomCloud(), encodeLenLen(parseInt(userId)) + encodeLen(CMD.REGISTER_SUBMIT) + encodeLen(0));
      }
      return;
    } else {
      if (await db.hasRegisteredToday(username)) {
        await sendCloud(setter, randomCloud(), encodeLenLen(parseInt(userId)) + encodeLen(CMD.REGISTER_SUBMIT) + encodeLen(0));
        return;
      }
      const confirmed = await db.isAuthorConfirmed(targetAuthor);
      if (confirmed) {
        await sendCloud(setter, randomCloud(), encodeLenLen(parseInt(userId)) + encodeLen(CMD.REGISTER_SUBMIT) + encodeLen(0));
        return;
      }

      const hasUsed = await db.hasUsernameUsedAuthorBeforeCutoff(targetAuthor, username);
      if (hasUsed) {
        try {
          await db.registerMakerConfirmed(targetAuthor, username, password);
          await sendCloud(setter, randomCloud(), encodeLenLen(parseInt(userId)) + encodeLen(CMD.REGISTER_SUBMIT) + encodeLen(1));
        } catch (e) {
          await sendCloud(setter, randomCloud(), encodeLenLen(parseInt(userId)) + encodeLen(CMD.REGISTER_SUBMIT) + encodeLen(0));
        }
        return;
      }

      await db.registerMakerPending(targetAuthor, username, password);
      await sendCloud(setter, randomCloud(), encodeLenLen(parseInt(userId)) + encodeLen(CMD.REGISTER_SUBMIT) + encodeLen(2));
      return;
    }
  }

  if (cmd === CMD.REGISTER_STATUS) {
    const { value: targetAuthor } = decodeAlphabet(s, pos);
    if (!isValidStr(targetAuthor)) { console.warn("⚠️ 不正なauthor:", targetAuthor); return; }
    const status = await db.getMakerStatus(targetAuthor);
    const result = status === "confirmed" ? 1 : status === "pending" ? 2 : 3;
    await sendCloud(setter, randomCloud(), encodeLenLen(parseInt(userId)) + encodeLen(CMD.REGISTER_STATUS) + encodeLen(result));
    return;
  }

  if (cmd === CMD.REGISTER_LOGIN) {
    // BANされているユーザー名は、パスワードの確認もログインの記録もせずに拒否する
    if (await db.isUserBanned(username)) {
      console.warn(`⚠️ CMD=54 拒否: ${username} はBANされています → CMD=400を返信`);
      await sendCloud(setter, randomCloud(), encodeLenLen(parseInt(userId)) + encodeLen(CMD.BANNED));
      return;
    }
    const { value: targetAuthor, next: q1 } = decodeAlphabet(s, pos);
    const { value: encryptedPassword } = decodeAlphabet(s, q1);
    if (!isValidStr(targetAuthor) || !isValidStr(encryptedPassword)) { console.warn("⚠️ 不正なログイン要求"); return; }

    // 暗号文の形式(0-9a-zの48文字)でなければ、暗号化されていないパスワードとみなして409を返す
    if (!pwcrypt.isCipherFormat(encryptedPassword)) {
      console.warn(`⚠️ 暗号化されていないパスワード(ログイン): ${username}`);
      await sendCloud(setter, randomCloud(), encodeLenLen(parseInt(userId)) + encodeLen(CMD.NOT_ENCRYPTED));
      return;
    }

    // パスワードは暗号化されて届く。CMD=55で発行したノンス（1回限り）で復号してから照合する
    const password = decryptPasswordWithNonce(username, encryptedPassword);
    if (password === null) {
      console.warn(`⚠️ パスワード復号失敗(ログイン): ${username}`);
      await sendCloud(setter, randomCloud(), encodeLenLen(parseInt(userId)) + encodeLen(CMD.REGISTER_LOGIN) + encodeLen(0));
      return;
    }
    const ok = await db.verifyMakerPassword(targetAuthor, password);
    if (ok) {
      recordLoginSuccess(username, targetAuthor); // CMD=2の認可用に記録（5分間有効）
      // 「このユーザー名は、この職人のもの」をDBに記録する（紫の判定用。パスワード自体は保存しない）
      db.recordMakerLogin(username, targetAuthor).catch(e => console.error("ログイン記録の保存失敗:", e.message));
    }
    await sendCloud(setter, randomCloud(), encodeLenLen(parseInt(userId)) + encodeLen(CMD.REGISTER_LOGIN) + encodeLen(ok ? 1 : 0));
    return;
  }

  if (cmd === CMD.LIKE || cmd === CMD.PLAY || cmd === CMD.ATTEMPT || cmd === CMD.CLEAR) {
    const { value: courseId } = decodeAlphabet(s, pos);
    if (!isValidStr(courseId)) {
      console.warn("⚠️ 不正なcourseId:", courseId); return;
    }
    // 自作コース（コースの投稿ユーザー名＝リクエストのusername）は加算しない。返信もしない。
    // 判定はDB側のUPDATE条件(username <> 自分)で行うので、追加のクエリは発生しない。
    if (cmd === CMD.PLAY)    { await db.incrementPlay(courseId, username); await db.incrementAttempt(courseId, username); return; }
    if (cmd === CMD.ATTEMPT) { await db.incrementAttempt(courseId, username); return; }
    if (cmd === CMD.CLEAR)   { await db.incrementClear(courseId, username);   return; }
    if (cmd === CMD.LIKE) {
      const banned = await db.isUserBanned(username);
      if (banned) {
        await sendCloud(setter, randomCloud(), encodeLenLen(parseInt(userId)) + encodeLen(405));
        return;
      }
      const course = await db.getCourseById(courseId);
      if (course && course.username === username) {
        await sendCloud(setter, randomCloud(), encodeLenLen(parseInt(userId)) + encodeLen(200));
        return;
      }
      if (course) {
        const since = Math.floor(Date.now() / 1000) - 30 * 60;
        const recentCount = await db.countRecentLikesForAuthor(username, course.author, since);
        if (recentCount >= 3) {
          await sendCloud(setter, randomCloud(), encodeLenLen(parseInt(userId)) + encodeLen(202));
          return;
        }
      }
      const { alreadyLiked } = await db.addLike(username, courseId);
      if (alreadyLiked) {
        await sendCloud(setter, randomCloud(), encodeLenLen(parseInt(userId)) + encodeLen(200));
      } else {
        await sendCloud(setter, randomCloud(), encodeLenLen(parseInt(userId)) + encodeLen(201));
      }
      return;
    }
  }

  if (cmd === CMD.GET_COURSE) {
    const { value: courseId } = decodeAlphabet(s, pos);
    if (!isValidStr(courseId)) { console.warn("⚠️ 不正なcourseId:", courseId); return; }
    const row = await db.getCourseById(courseId);
    if (!row) return;
    await sendCourseData(setter, userId, row.stage_data);
    return;
  }

  if (cmd === CMD.GET_NOTIFY) {
    const notification = await db.getAndDeleteNotification(username);
    if (notification) {
      await sendCloud(setter, randomCloud(), encodeLenLen(parseInt(userId)) + encodeLen(notification.cmd));
    } else {
      await sendCloud(setter, randomCloud(), encodeLenLen(parseInt(userId)) + encodeLen(500));
    }
    return;
  }

  if (cmd === CMD.GET_STATS) {
    const stats = await db.getStats();
    const businessDay = db.getBusinessDayForDisplay();
    const dailyActiveUsers = await db.countDailyActiveUsers(businessDay).catch(() => 0);
    const onlineNow = getOnlineUsers();
    const peaks = await db.getOnlinePeaks().catch(() => ({ dayPeak: 0, allPeak: 0 }));
    const weeklyActiveUsers = await db.countWeeklyActiveUsers(businessDay).catch(() => 0);
    const registeredMakers = await db.countRegisteredMakers().catch(() => 0);
    const battleCounts = await db.getBattleCounts().catch(() => ({ weekly: 0, allTime: 0 }));
    // サーバーバージョン: CMD=-10の定期送信と同じ値（server_settingsのserver_version）。未設定・整数でないときは0
    const serverVersion = parseInt(await db.getServerSetting("server_version").catch(() => null), 10);
    const coursesTableSize = await db.getCoursesTableSize().catch(() => 0);
    const payload = encodeLenLen(parseInt(userId))
      + encodeLen(CMD.GET_STATS)
      + encodeLen(parseInt(stats.total_courses))
      + encodeLen(parseInt(stats.total_plays))
      + encodeLen(parseInt(stats.total_likes))
      + encodeLen(parseInt(stats.total_clears))
      + encodeLen(parseInt(stats.total_attempts))
      + encodeLen(parseInt(stats.weekly_courses))
      + encodeLen(getOnlineUsers())
      + encodeLen(dailyActiveUsers || 0)
      // ここから追加分（既存の項目の後ろに続けて送る）
      + encodeLen(Math.max(peaks.dayPeak || 0, onlineNow))   // 本日(営業日)の最大同接数
      + encodeLen(Math.max(peaks.allPeak || 0, onlineNow))   // 全期間の最大同接数
      + encodeLen(weeklyActiveUsers || 0)                     // 週間アクティブユーザー数（直近7営業日）
      + encodeLen(registeredMakers || 0)                      // 登録職人数
      + encodeLen(battleCounts.weekly || 0)                   // 週間バトル回数（直近7日間の試合数）
      + encodeLen(battleCounts.allTime || 0)                  // 全期間バトル回数
      + encodeLen(coursesTableSize)                           // coursesテーブルのデータサイズ（バイト数＝半角数字の文字数）
      + encodeLen(Number.isInteger(serverVersion) ? serverVersion : 0); // サーバーバージョン
    await sendCloud(setter, randomCloud(), payload);
    return;
  }

  if (cmd === CMD.GET_ANNOUNCEMENT) {
    const announcement = await db.getLatestAnnouncement();
    if (!announcement) {
      await sendCloud(setter, randomCloud(), encodeLenLen(parseInt(userId)) + encodeLen(300));
      return;
    }
    const payload = encodeLenLen(parseInt(userId))
      + encodeLen(CMD.GET_ANNOUNCEMENT)
      + encodeText(announcement.title)
      + encodeLenLen(minutesToDateTimeInt(announcement.created_at))
      + encodeText(announcement.body);
    await sendCloud(setter, randomCloud(), payload);
    return;
  }

  if (cmd === CMD.BAN_USERNAME) {
    const alreadyBanned = await db.isUserBanned(username);
    if (!alreadyBanned) {
      const expiresAt = Math.floor(Date.now() / 1000) + 15 * 60;
      await db.banUser(username, expiresAt);
      console.log(`🔨 自動BAN: ${username}`);
    }
    return;
  }

  console.warn("⚠️ 未知のコマンドコード:", cmd);
}

const uploadBuffers = new Map();
const UPLOAD_TIMEOUT = 60 * 1000;

async function handleUploadChunk(s, setter) {
  let pos = 0;
  const { userId, next: p1 } = parseUserId(s, pos); pos = p1;
  const { cmd, next: p2 } = parseCmd(s, pos); pos = p2;
  if (cmd !== CMD.UPLOAD) return;

  const { value: username, next: p3 } = decodeAlphabet(s, pos); pos = p3;
  if (!isValidStr(username)) { console.warn("⚠️ 不正なusername:", username); return; }

  const banned = await db.isUserBanned(username);
  if (banned) {
    await sendCloud(setter, randomCloud(), encodeLenLen(parseInt(userId)) + encodeLen(103));
    return;
  }

  const { value: totalChunks, next: p4 } = decodeLen(s, pos); pos = p4;
  const { value: seq, next: p5 } = decodeLen(s, pos); pos = p5;

  if (!uploadBuffers.has(userId)) {
    const timer = setTimeout(() => uploadBuffers.delete(userId), UPLOAD_TIMEOUT);
    uploadBuffers.set(userId, { totalChunks, chunks: new Map(), timer, username });
  }
  const buf = uploadBuffers.get(userId);
  buf.totalChunks = totalChunks;
  buf.username = username;

  if (seq === 0) {
    const { value: title, next: p6 } = decodeText(s, pos); pos = p6;
    const { value: author } = decodeAlphabet(s, pos);
    buf.title  = title;
    buf.author = author;

    let allPresent = true;
    for (let i = 1; i <= buf.totalChunks; i++) {
      if (!buf.chunks.has(i)) { allPresent = false; break; }
    }
    clearTimeout(buf.timer);
    uploadBuffers.delete(userId);

    if (allPresent) {
      let stageData = "";
      for (let i = 1; i <= totalChunks; i++) stageData += buf.chunks.get(i);
      try {
        const result = await db.saveCourse(buf.title, buf.author, buf.username, stageData);
        if (result.duplicate) {
          await sendCloud(setter, randomCloud(), encodeLenLen(parseInt(userId)) + encodeLen(102));
        } else if (result.tooSoon) {
          await sendCloud(setter, randomCloud(), encodeLenLen(parseInt(userId)) + encodeLen(101));
        } else if (result.limitReached) {
          await sendCloud(setter, randomCloud(), encodeLenLen(parseInt(userId)) + encodeLen(105));
        } else {
          await sendCloud(setter, randomCloud(), encodeLenLen(parseInt(userId)) + encodeLen(100) + encodeAlphabet(result.id));
        }
      } catch (e) {
        console.error("コース保存失敗:", e.message);
        await sendCloud(setter, randomCloud(), encodeLenLen(parseInt(userId)) + encodeLen(101));
      }
    } else {
      await sendCloud(setter, randomCloud(), encodeLenLen(parseInt(userId)) + encodeLen(101));
    }
  } else {
    buf.chunks.set(seq, s.slice(pos));
  }
}

// 使用不可CMDを受信したときにCMD=1001を返す
async function replyCmdDisabled(s, pos, cmd, userId, setter) {
  if (cmd === CMD.UPLOAD) {
    // 投稿は分割送信なので、最終パケット(seq=0)のときだけ1回返す
    try {
      const { next: a } = decodeAlphabet(s, pos);   // username
      const { next: b } = decodeLen(s, a);          // totalChunks
      const { value: seq } = decodeLen(s, b);       // seq
      if (seq !== 0) return;
    } catch (_) { return; }
  }
  await sendCloud(setter, randomCloud(), encodeLenLen(parseInt(userId)) + encodeLen(CMD.DISABLED));
}

// リクエスト内のusernameが、管理者が発行した特別ユーザー名かどうか
// （usernameはcmdの直後に必ず入っている。デコードに失敗したら特別ユーザーではない）
async function isBypassUser(s, pos) {
  try {
    const { value: username } = decodeAlphabet(s, pos);
    if (!isValidStr(username)) return false;
    const bypass = await db.getBypassUsername();
    return !!bypass && username === bypass;
  } catch (_) {
    return false;
  }
}

// CMD=-11 の連打対策: 同じuserIdからの受信を、この間隔(ms)より短いものは無視する
const PING_MIN_INTERVAL_MS = 200;
const lastPingAt = new Map(); // userId -> 最後に返信した時刻(ms)

async function onMessage(name, value, setter, getOnlineUsers, meta = {}) {
  const s = String(value);
  if (!s || s.length < 3) return;
  let entry = null;
  try {
    const { userId, next: p0 } = parseUserId(s, 0);
    const { cmd, next: p1 }    = parseCmd(s, p0);
    const isUpload = cmd === CMD.UPLOAD;
    if (!isUpload && !REQUEST_VARS.includes(name)) return;
    if (!userId || isNaN(parseInt(userId))) return;

    // CMD=-11（ping測定）: DB確認もログ記録もせず、基礎データだけをすぐ返す
    if (cmd === CMD.PING) {
      const now = Date.now();
      if (now - (lastPingAt.get(userId) || 0) < PING_MIN_INTERVAL_MS) return; // 連打は無視
      if (lastPingAt.size > 1000) for (const [u, t] of lastPingAt) if (now - t > 10000) lastPingAt.delete(u);
      lastPingAt.set(userId, now);
      await setter(randomCloud(), encodeLenLen(parseInt(userId)) + encodeLen(CMD.PING));
      return;
    }

    // 管理ページのリアルタイム受信ログに載せる（ここを通ったものだけ＝実際に処理するリクエスト）
    entry = beginRequestLog({ s, name, userId, cmd, pos: p1, meta });
    const loggedSetter = wrapSetterForLog(entry, setter);

    await reqContext.run(entry, async () => {
      // 使用不可CMDでも、特別ユーザー名(メンテナンス用)からのリクエストは通す
      if (await db.isCmdDisabled(cmd) && !(await isBypassUser(s, p1))) {
        entry.disabled = true;
        await replyCmdDisabled(s, p1, cmd, userId, loggedSetter);
        return;
      }

      if (isUpload) await handleUploadChunk(s, loggedSetter);
      else          await handleRequest(s, loggedSetter, getOnlineUsers);
    });
  } catch (e) {
    if (entry) entry.error = e.message;
    console.error(`❌ メッセージ処理エラー (${name}):`, e.message);
  } finally {
    if (entry) finishRequestLog(entry);
  }
}

// ─────────────────────────────────────────────
// おすすめコース申請サイト用API（/apply-api/...）
//   別のサイト（別オリジン）から呼ばれる。管理ページの認証(/api/)とは別で、職人名+パスワードでログインして
//   トークン(Bearer)を受け取り、以降のリクエストに付ける。
//   許可するサイトは環境変数 APPLY_ALLOWED_ORIGIN（カンマ区切り。例: https://apply.example.com）で指定する。
// ─────────────────────────────────────────────
// ブラウザが送る Origin は「https://ホスト名」だけ（パスや末尾の / は付かない）なので、
// 設定値にページのURL（https://neguchi-smm2.github.io/repo/ など）を書いても、オリジン部分だけを使って比較する
const APPLY_ALLOWED_ORIGINS = (process.env.APPLY_ALLOWED_ORIGIN || "").split(",").map(s => s.trim()).filter(Boolean)
  .map(s => { try { return new URL(s).origin; } catch (_) { return s.replace(/\/+$/, ""); } });
if (APPLY_ALLOWED_ORIGINS.length === 0) console.warn("⚠️ 環境変数 APPLY_ALLOWED_ORIGIN が未設定です。申請サイトからの通信はブラウザに拒否されます");
else console.log(`📝 申請サイトの許可オリジン: ${APPLY_ALLOWED_ORIGINS.join(", ")}`);
const APPLY_TOKEN_TTL_MS    = 12 * 60 * 60 * 1000;      // ログインの有効時間（12時間）
const APPLY_LOGIN_MAX_FAILS = 5;                         // この回数失敗したら一時的に受け付けない
const APPLY_LOGIN_WINDOW_MS = 15 * 60 * 1000;            // 失敗を数える期間
const APPLY_LOGIN_LOCK_MS   = 15 * 60 * 1000;            // 受け付けない時間
const APPLY_BODY_MAX        = parseInt(process.env.APPLY_MAX_STAGE_LENGTH || "1000000", 10) + 20000;
const applySessions = new Map();  // token -> { author, exp }（メモリのみ。サーバー再起動でログアウトになる）
const applyFailures = new Map();  // "a:職人名" / "i:IP" -> { count, first, lockedUntil }

const APPLY_ERRORS = {
  bad_credentials:     [401, "職人名またはパスワードが違います"],
  banned:              [403, "この職人は利用できません"],
  locked:              [429, "ログインに失敗した回数が多いため、しばらく待ってからやり直してください"],
  unauthorized:        [401, "ログインの有効期限が切れました。もう一度ログインしてください"],
  daily_limit:         [409, "今日はすでに申請しています。申請できるのは1日1コースです"],
  invalid_input:       [400, "入力内容が正しくありません"],
  title_required:      [400, "セーブデータで申請する場合は、コース名（%MAX%文字以内）を入力してください"],
  course_not_found:    [404, "そのコースIDのコースが見つかりません"],
  not_author:          [403, "自分が作ったコースだけ申請できます"],
  already_recommended: [409, "このコースはすでにおすすめコースに登録されています"],
  duplicate:           [409, "このコースはすでに申請されています"],
  duplicate_rejected:  [409, "このコースは却下されたため、同じデータでは再度申請できません"],
};

function applyCors(req, res) {
  const origin = req.headers["origin"];
  if (origin && APPLY_ALLOWED_ORIGINS.includes(origin)) {
    res.setHeader("Access-Control-Allow-Origin", origin);
    res.setHeader("Vary", "Origin");
    res.setHeader("Access-Control-Allow-Headers", "Content-Type, Authorization");
    res.setHeader("Access-Control-Allow-Methods", "GET, POST, OPTIONS");
    res.setHeader("Access-Control-Max-Age", "600");
  } else if (origin) {
    console.warn(`⚠️ 申請API: 許可されていないオリジンからのリクエストです: ${origin}（許可: ${APPLY_ALLOWED_ORIGINS.join(", ") || "なし"}）`);
  }
}

function applyJson(res, status, obj) {
  res.writeHead(status, { "Content-Type": "application/json; charset=utf-8", "Cache-Control": "no-store" });
  res.end(JSON.stringify(obj));
}

function applyError(res, code) {
  const [status, message] = APPLY_ERRORS[code] || [400, "エラーが発生しました"];
  applyJson(res, status, { ok: false, code, error: message.replace("%MAX%", db.APPLICATION_TITLE_MAX) });
}

function readApplyBody(req) {
  return new Promise((resolve, reject) => {
    let size = 0; const chunks = [];
    req.on("data", c => {
      size += c.length;
      if (size > APPLY_BODY_MAX) { reject(new Error("too_large")); req.destroy(); return; }
      chunks.push(c);
    });
    req.on("end", () => resolve(Buffer.concat(chunks).toString("utf8")));
    req.on("error", reject);
  });
}

function applyClientIp(req) {
  const xff = String(req.headers["x-forwarded-for"] || "").split(",")[0].trim();
  return xff || (req.socket && req.socket.remoteAddress) || "";
}

function applyLoginKeys(req, author) { return ["a:" + author, "i:" + applyClientIp(req)]; }
function applyIsLocked(keys) {
  const now = Date.now();
  return keys.some(k => { const f = applyFailures.get(k); return f && f.lockedUntil > now; });
}
function applyRecordFailure(keys) {
  const now = Date.now();
  for (const k of keys) {
    let f = applyFailures.get(k);
    if (!f || now - f.first > APPLY_LOGIN_WINDOW_MS) f = { count: 0, first: now, lockedUntil: 0 };
    f.count++;
    if (f.count >= APPLY_LOGIN_MAX_FAILS) f.lockedUntil = now + APPLY_LOGIN_LOCK_MS;
    applyFailures.set(k, f);
  }
  if (applyFailures.size > 5000) for (const [k, f] of applyFailures) if (now - f.first > APPLY_LOGIN_WINDOW_MS && f.lockedUntil < now) applyFailures.delete(k);
}

function applySessionOf(req) {
  const m = /^Bearer (.+)$/.exec(req.headers["authorization"] || "");
  if (!m) return null;
  const s = applySessions.get(m[1]);
  if (!s) return null;
  if (s.exp < Date.now()) { applySessions.delete(m[1]); return null; }
  return { token: m[1], author: s.author };
}

async function handleApplyAPI(req, res, url) {
  applyCors(req, res);
  if (req.method === "OPTIONS") { res.writeHead(204); res.end(); return; }
  const pathname = url.pathname;

  try {
    // POST /apply-api/login {author, password} → {ok, token, author, expiresAt}
    if (req.method === "POST" && pathname === "/apply-api/login") {
      let body; try { body = JSON.parse(await readApplyBody(req)); } catch (_) { return applyError(res, "invalid_input"); }
      const author = String(body.author || "").trim(), password = String(body.password || "");
      if (!author || author.length > 50 || !password || password.length > 100) return applyError(res, "bad_credentials");
      const keys = applyLoginKeys(req, author);
      if (applyIsLocked(keys)) return applyError(res, "locked");
      const r = await db.checkMakerLogin(author, password);
      if (r.error === "bad_credentials") { applyRecordFailure(keys); return applyError(res, "bad_credentials"); }
      if (r.error) return applyError(res, r.error);
      for (const k of keys) applyFailures.delete(k);
      const now = Date.now();
      for (const [t, s] of applySessions) if (s.exp < now) applySessions.delete(t);
      const token = crypto.randomBytes(24).toString("hex");
      applySessions.set(token, { author, exp: now + APPLY_TOKEN_TTL_MS });
      return applyJson(res, 200, { ok: true, token, author, expiresAt: now + APPLY_TOKEN_TTL_MS });
    }

    const session = applySessionOf(req);
    if (!session) return applyError(res, "unauthorized");
    if (await db.isMakerLocked(session.author)) { applySessions.delete(session.token); return applyError(res, "banned"); } // パスワードをリセットされた職人は使えない

    // POST /apply-api/logout
    if (req.method === "POST" && pathname === "/apply-api/logout") {
      applySessions.delete(session.token);
      return applyJson(res, 200, { ok: true });
    }

    // GET /apply-api/applications → {ok, appliedToday, applications:[...]}
    if (req.method === "GET" && pathname === "/apply-api/applications") {
      const [applications, appliedToday] = await Promise.all([db.listApplicationsByAuthor(session.author), db.hasAppliedToday(session.author)]);
      return applyJson(res, 200, { ok: true, author: session.author, appliedToday, applications });
    }

    // POST /apply-api/apply {input, title, comment}  input = コースID または セーブデータ
    if (req.method === "POST" && pathname === "/apply-api/apply") {
      let body; try { body = JSON.parse(await readApplyBody(req)); } catch (_) { return applyError(res, "invalid_input"); }
      const r = await db.submitCourseApplication(session.author, body.input, body.title, body.comment);
      if (r.error) return applyError(res, r.error);
      console.log(`📝 おすすめコース申請: #${r.id} 職人=${session.author}`);
      return applyJson(res, 200, { ok: true, id: r.id });
    }

    applyJson(res, 404, { ok: false, error: "not found" });
  } catch (e) {
    console.error("申請APIエラー:", e.message);
    applyJson(res, e.message === "too_large" ? 413 : 500, { ok: false, error: e.message === "too_large" ? "データが大きすぎます" : "サーバーでエラーが発生しました" });
  }
}

function checkAuth(req) {
  const auth = req.headers["authorization"] || "";
  const b64  = auth.replace(/^Basic /, "");
  const decoded = Buffer.from(b64, "base64").toString("utf8");
  const [, pass] = decoded.split(":");
  return pass === ADMIN_PASSWORD;
}

async function handleManageAPI(req, res) {
  if (!checkAuth(req)) {
    res.writeHead(401, { "WWW-Authenticate": 'Basic realm="manage"', "Content-Type": "application/json" });
    res.end(JSON.stringify({ error: "unauthorized" }));
    return;
  }

  const url = new URL(req.url, `http://localhost`);
  const pathname = url.pathname;

  // GET /api/request-stream?since=ID&session=S (リアルタイム受信ログ。Server-Sent Events)
  //   接続直後に直近のログ(hello)を送り、以降は新しい受信(add)・処理結果(update)・サーバー状態(status, 2秒おき)を送り続ける。
  if (req.method === "GET" && pathname === "/api/request-stream") {
    let since = parseInt(url.searchParams.get("since") || "0", 10) || 0;
    if (url.searchParams.get("session") !== LOG_SESSION) since = 0; // サーバー再起動後はIDが振り直されるので全件送る
    res.writeHead(200, {
      "Content-Type": "text/event-stream; charset=utf-8",
      "Cache-Control": "no-cache, no-transform",
      "Connection": "keep-alive",
      "X-Accel-Buffering": "no",
    });
    res.write("retry: 3000\n\n");
    const backlog = requestLog.filter(e => e.id > since).slice(-200);
    res.write(`data: ${JSON.stringify({ t: "hello", session: LOG_SESSION, entries: backlog })}\n\n`);
    const sendStatus = () => {
      try { res.write(`data: ${JSON.stringify({ t: "status", s: getServerStatus() })}\n\n`); } catch (_) {}
    };
    sendStatus();
    const timer = setInterval(sendStatus, 2000); // 状態表示と、プロキシに切られないための定期送信を兼ねる
    logStreams.add(res);
    req.on("close", () => { clearInterval(timer); logStreams.delete(res); });
    return;
  }

  if (req.method === "POST" && pathname === "/api/delete-course") {
    let body = "";
    req.on("data", d => body += d);
    req.on("end", async () => {
      try {
        const { courseId, reason } = JSON.parse(body);
        if (!courseId || !reason) {
          res.writeHead(400, { "Content-Type": "application/json" });
          res.end(JSON.stringify({ error: "courseId, reason は必須です" }));
          return;
        }
        const deleted = await db.deleteCourse(courseId);
        if (!deleted) {
          res.writeHead(404, { "Content-Type": "application/json" });
          res.end(JSON.stringify({ error: "コースが見つかりません" }));
          return;
        }
        await db.upsertNotification(deleted.username, reason);
        res.writeHead(200, { "Content-Type": "application/json" });
        res.end(JSON.stringify({ ok: true }));
      } catch (e) {
        res.writeHead(500, { "Content-Type": "application/json" });
        res.end(JSON.stringify({ error: e.message }));
      }
    });
    return;
  }

  if (req.method === "POST" && pathname === "/api/ban-user") {
    let body = "";
    req.on("data", d => body += d);
    req.on("end", async () => {
      try {
        const { username, duration } = JSON.parse(body);
        if (!username || !duration) {
          res.writeHead(400, { "Content-Type": "application/json" });
          res.end(JSON.stringify({ error: "username, duration は必須です" }));
          return;
        }
        const expiresAt = Math.floor(Date.now() / 1000) + parseInt(duration, 10);
        await db.banUser(username, expiresAt);
        await db.upsertNotification(username, 400);
        res.writeHead(200, { "Content-Type": "application/json" });
        res.end(JSON.stringify({ ok: true }));
      } catch (e) {
        res.writeHead(500, { "Content-Type": "application/json" });
        res.end(JSON.stringify({ error: e.message }));
      }
    });
    return;
  }

  if (req.method === "GET" && pathname === "/api/pending-makers") {
    try {
      const makers = await db.listPendingMakers();
      res.writeHead(200, { "Content-Type": "application/json" });
      res.end(JSON.stringify({ ok: true, makers }));
    } catch (e) {
      res.writeHead(500, { "Content-Type": "application/json" });
      res.end(JSON.stringify({ error: e.message }));
    }
    return;
  }

  if (req.method === "POST" && pathname === "/api/approve-maker") {
    let body = "";
    req.on("data", d => body += d);
    req.on("end", async () => {
      try {
        const { id } = JSON.parse(body);
        if (!id) {
          res.writeHead(400, { "Content-Type": "application/json" });
          res.end(JSON.stringify({ error: "id は必須です" }));
          return;
        }
        const ok = await db.approvePendingMaker(id);
        res.writeHead(200, { "Content-Type": "application/json" });
        res.end(JSON.stringify({ ok }));
      } catch (e) {
        res.writeHead(500, { "Content-Type": "application/json" });
        res.end(JSON.stringify({ error: e.message }));
      }
    });
    return;
  }

  if (req.method === "POST" && pathname === "/api/reject-maker") {
    let body = "";
    req.on("data", d => body += d);
    req.on("end", async () => {
      try {
        const { id } = JSON.parse(body);
        if (!id) {
          res.writeHead(400, { "Content-Type": "application/json" });
          res.end(JSON.stringify({ error: "id は必須です" }));
          return;
        }
        const ok = await db.rejectPendingMaker(id);
        res.writeHead(200, { "Content-Type": "application/json" });
        res.end(JSON.stringify({ ok }));
      } catch (e) {
        res.writeHead(500, { "Content-Type": "application/json" });
        res.end(JSON.stringify({ error: e.message }));
      }
    });
    return;
  }

  // おすすめコースの申請の 一覧(GET) / セーブデータの取得(GET stage-data) / 審査(POST review)
  if (req.method === "GET" && pathname === "/api/course-applications") {
    try {
      const status = url.searchParams.get("status");
      const items = await db.listCourseApplications(db.APPLICATION_STATUSES.includes(status) ? status : null);
      res.writeHead(200, { "Content-Type": "application/json" });
      res.end(JSON.stringify({ ok: true, items }));
    } catch (e) {
      res.writeHead(500, { "Content-Type": "application/json" });
      res.end(JSON.stringify({ error: e.message }));
    }
    return;
  }
  if (req.method === "GET" && pathname === "/api/course-applications/stage-data") {
    try {
      const data = await db.getApplicationStageData(parseInt(url.searchParams.get("id"), 10) || 0);
      res.writeHead(data === null ? 404 : 200, { "Content-Type": "application/json" });
      res.end(JSON.stringify(data === null ? { error: "申請が見つかりません" } : { ok: true, data }));
    } catch (e) {
      res.writeHead(500, { "Content-Type": "application/json" });
      res.end(JSON.stringify({ error: e.message }));
    }
    return;
  }
  if (req.method === "POST" && pathname === "/api/course-applications/review") {
    let body = "";
    req.on("data", chunk => { body += chunk; });
    req.on("end", async () => {
      try {
        const b = JSON.parse(body);
        const r = await db.reviewCourseApplication(parseInt(b.id, 10) || 0, String(b.status || ""), b.reviewComment);
        res.writeHead(r.error ? (r.error === "not_found" ? 404 : 400) : 200, { "Content-Type": "application/json" });
        res.end(JSON.stringify(r.error ? { error: r.error === "not_found" ? "申請が見つかりません" : "入力内容が正しくありません" } : { ok: true, courseId: r.courseId }));
      } catch (e) {
        res.writeHead(500, { "Content-Type": "application/json" });
        res.end(JSON.stringify({ error: e.message }));
      }
    });
    return;
  }

  // 職人・バトルランキングに載せない職人名の 一覧(GET) / 追加(POST) / 解除(POST -delete)
  if (req.method === "GET" && pathname === "/api/ranking-excluded") {
    try {
      const names = await db.getRankingExcludedMakers();
      res.writeHead(200, { "Content-Type": "application/json" });
      res.end(JSON.stringify({ ok: true, names }));
    } catch (e) {
      res.writeHead(500, { "Content-Type": "application/json" });
      res.end(JSON.stringify({ error: e.message }));
    }
    return;
  }
  if (req.method === "POST" && (pathname === "/api/ranking-excluded" || pathname === "/api/ranking-excluded-delete")) {
    let body = "";
    req.on("data", chunk => { body += chunk; });
    req.on("end", async () => {
      try {
        const name = String(JSON.parse(body).name || "").trim();
        if (!name) {
          res.writeHead(400, { "Content-Type": "application/json" });
          res.end(JSON.stringify({ error: "職人名は必須です" }));
          return;
        }
        const ok = pathname.endsWith("-delete")
          ? await db.removeRankingExcludedMaker(name)
          : await db.addRankingExcludedMaker(name);
        authorColorCache.at = 0; // ランキング1位(緑)をすぐに集計し直す
        res.writeHead(200, { "Content-Type": "application/json" });
        res.end(JSON.stringify({ ok }));
      } catch (e) {
        res.writeHead(500, { "Content-Type": "application/json" });
        res.end(JSON.stringify({ error: e.message }));
      }
    });
    return;
  }

  // GET /api/author-colors (色付き職人一覧: 公式(青)・紫・緑の職人と、紫の候補(直近1週間のオンライン時間の上位))
  //   紫・緑は、ゲームへ送っている色と同じキャッシュ(AUTHOR_COLOR_CACHE_MS)の内容。
  if (req.method === "GET" && pathname === "/api/author-colors") {
    try {
      const colors = await getAuthorColors();
      const [officialRes, candidates] = await Promise.all([
        db.pool.query("SELECT name FROM official_makers ORDER BY name"),
        db.analyzePurpleCandidates(20),
      ]);
      const official = officialRes.rows.map(r => r.name);
      const officialSet = new Set(official);
      // 実際に送られる色（公式 > 紫 > 緑）
      const effective = a => officialSet.has(a) ? "official" : (colors.purple === a ? "purple" : "green");

      const greenMap = new Map(); // author -> [ランキング名...]
      for (const [name, author] of Object.entries(colors.greenSources || {})) {
        if (!greenMap.has(author)) greenMap.set(author, []);
        greenMap.get(author).push(name);
      }
      const body = {
        ok: true,
        cachedAt: colors.at,
        ttlSeconds: AUTHOR_COLOR_CACHE_MS / 1000,
        official,
        purple: colors.purpleInfo
          ? { author: colors.purpleInfo.author, username: colors.purpleInfo.username, seconds: colors.purpleInfo.seconds, linkSource: colors.purpleInfo.linkSource, effective: officialSet.has(colors.purpleInfo.author) ? "official" : "purple" }
          : null,
        green: [...greenMap].map(([author, sources]) => ({ author, sources, effective: effective(author) })),
        candidates,
      };
      res.writeHead(200, { "Content-Type": "application/json" });
      res.end(JSON.stringify(body));
    } catch (e) {
      res.writeHead(500, { "Content-Type": "application/json" });
      res.end(JSON.stringify({ error: e.message }));
    }
    return;
  }

  // GET /api/like-fraud-incidents (不正いいね自動検知の履歴一覧)
  if (req.method === "GET" && pathname === "/api/like-fraud-incidents") {
    try {
      const incidents = await db.listLikeFraudIncidents(100);
      res.writeHead(200, { "Content-Type": "application/json" });
      res.end(JSON.stringify({ ok: true, incidents }));
    } catch (e) {
      res.writeHead(500, { "Content-Type": "application/json" });
      res.end(JSON.stringify({ error: e.message }));
    }
    return;
  }

  // POST /api/like-fraud-scan-now (不正いいね検知を今すぐ手動実行)
  if (req.method === "POST" && pathname === "/api/like-fraud-scan-now") {
    try {
      const results = await db.detectAndCleanSuspiciousLikes();
      res.writeHead(200, { "Content-Type": "application/json" });
      res.end(JSON.stringify({ ok: true, results }));
    } catch (e) {
      res.writeHead(500, { "Content-Type": "application/json" });
      res.end(JSON.stringify({ error: e.message }));
    }
    return;
  }

  // GET /api/disabled-cmds (使用不可CMD一覧)
  if (req.method === "GET" && pathname === "/api/disabled-cmds") {
    try {
      const cmds = await db.listDisabledCmds();
      res.writeHead(200, { "Content-Type": "application/json" });
      res.end(JSON.stringify({ ok: true, cmds, known: KNOWN_CMDS }));
    } catch (e) {
      res.writeHead(500, { "Content-Type": "application/json" });
      res.end(JSON.stringify({ error: e.message }));
    }
    return;
  }

  // POST /api/disabled-cmds (使用不可CMDを追加)
  if (req.method === "POST" && pathname === "/api/disabled-cmds") {
    let body = "";
    req.on("data", d => body += d);
    req.on("end", async () => {
      try {
        const { cmd } = JSON.parse(body);
        if (!Number.isInteger(cmd) || !Object.values(KNOWN_CMDS).includes(cmd)) {
          res.writeHead(400, { "Content-Type": "application/json" });
          res.end(JSON.stringify({ error: "不正なCMDです" }));
          return;
        }
        await db.addDisabledCmd(cmd);
        res.writeHead(200, { "Content-Type": "application/json" });
        res.end(JSON.stringify({ ok: true }));
      } catch (e) {
        res.writeHead(500, { "Content-Type": "application/json" });
        res.end(JSON.stringify({ error: e.message }));
      }
    });
    return;
  }

  // POST /api/disabled-cmds-delete (使用不可CMDを解除)
  if (req.method === "POST" && pathname === "/api/disabled-cmds-delete") {
    let body = "";
    req.on("data", d => body += d);
    req.on("end", async () => {
      try {
        const { cmd } = JSON.parse(body);
        if (!Number.isInteger(cmd)) {
          res.writeHead(400, { "Content-Type": "application/json" });
          res.end(JSON.stringify({ error: "cmd は必須です" }));
          return;
        }
        const ok = await db.removeDisabledCmd(cmd);
        res.writeHead(200, { "Content-Type": "application/json" });
        res.end(JSON.stringify({ ok }));
      } catch (e) {
        res.writeHead(500, { "Content-Type": "application/json" });
        res.end(JSON.stringify({ error: e.message }));
      }
    });
    return;
  }

  // GET /api/bypass-username (現在の特別ユーザー名)
  if (req.method === "GET" && pathname === "/api/bypass-username") {
    try {
      const info = await db.getBypassInfo();
      res.writeHead(200, { "Content-Type": "application/json" });
      res.end(JSON.stringify({ ok: true, username: info ? info.username : null, issued_at: info ? info.issued_at : null }));
    } catch (e) {
      res.writeHead(500, { "Content-Type": "application/json" });
      res.end(JSON.stringify({ error: e.message }));
    }
    return;
  }

  // POST /api/bypass-username (発行・再発行。前の特別ユーザー名は無効になる)
  if (req.method === "POST" && pathname === "/api/bypass-username") {
    try {
      const info = await db.issueBypassUsername();
      res.writeHead(200, { "Content-Type": "application/json" });
      res.end(JSON.stringify({ ok: true, username: info.username, issued_at: info.issued_at }));
    } catch (e) {
      res.writeHead(500, { "Content-Type": "application/json" });
      res.end(JSON.stringify({ error: e.message }));
    }
    return;
  }

  // POST /api/bypass-username-delete (特別ユーザー名を削除。メンテナンス終了時用)
  if (req.method === "POST" && pathname === "/api/bypass-username-delete") {
    try {
      const ok = await db.clearBypassUsername();
      res.writeHead(200, { "Content-Type": "application/json" });
      res.end(JSON.stringify({ ok }));
    } catch (e) {
      res.writeHead(500, { "Content-Type": "application/json" });
      res.end(JSON.stringify({ error: e.message }));
    }
    return;
  }

  // GET /api/disposable-like-courses?limit=50 (使い捨てユーザーからのいいねが多いコース一覧)
  if (req.method === "GET" && pathname === "/api/disposable-like-courses") {
    try {
      let limit = parseInt(url.searchParams.get("limit") || "50", 10);
      if (!Number.isInteger(limit) || limit <= 0) limit = 50;
      limit = Math.min(limit, 200);
      const courses = await db.listCoursesByDisposableLikers(limit);
      res.writeHead(200, { "Content-Type": "application/json" });
      res.end(JSON.stringify({ ok: true, courses }));
    } catch (e) {
      res.writeHead(500, { "Content-Type": "application/json" });
      res.end(JSON.stringify({ error: e.message }));
    }
    return;
  }

  // GET /api/author-likers?limit=50 (職人ごとの、いいねしたユーザー名の人数集計)
  if (req.method === "GET" && pathname === "/api/author-likers") {
    try {
      let limit = parseInt(url.searchParams.get("limit") || "50", 10);
      if (!Number.isInteger(limit) || limit <= 0) limit = 50;
      limit = Math.min(limit, 200);
      const summary = await db.listAuthorLikerSummary(limit);
      res.writeHead(200, { "Content-Type": "application/json" });
      res.end(JSON.stringify({ ok: true, ...summary }));
    } catch (e) {
      res.writeHead(500, { "Content-Type": "application/json" });
      res.end(JSON.stringify({ error: e.message }));
    }
    return;
  }

  // GET /api/author-likers-detail?author=xxx (指定した職人のコースにいいねしたユーザー名一覧)
  if (req.method === "GET" && pathname === "/api/author-likers-detail") {
    try {
      const author = url.searchParams.get("author");
      if (!isValidStr(author)) {
        res.writeHead(400, { "Content-Type": "application/json" });
        res.end(JSON.stringify({ error: "author は必須です" }));
        return;
      }
      const likers = await db.listLikersForAuthor(author);
      res.writeHead(200, { "Content-Type": "application/json" });
      res.end(JSON.stringify({ ok: true, author, likers }));
    } catch (e) {
      res.writeHead(500, { "Content-Type": "application/json" });
      res.end(JSON.stringify({ error: e.message }));
    }
    return;
  }

  // POST /api/purge-author-likes { author, dryRun, username? }
  // 指定職人のコースについた不正分いいね（その職人名で投稿したユーザー名 / 投稿履歴のないユーザー名）を削除する。
  // username を指定すると、そのユーザー名のいいねだけを対象にする（削除対象でなければ何も削除しない）。
  // dryRun=true のときは件数だけ返して何も削除しない。
  if (req.method === "POST" && pathname === "/api/purge-author-likes") {
    let body = "";
    req.on("data", d => body += d);
    req.on("end", async () => {
      try {
        const { author, dryRun, username } = JSON.parse(body);
        if (!isValidStr(author)) {
          res.writeHead(400, { "Content-Type": "application/json" });
          res.end(JSON.stringify({ error: "author は必須です" }));
          return;
        }
        if (username !== undefined && username !== null && !isValidStr(username)) {
          res.writeHead(400, { "Content-Type": "application/json" });
          res.end(JSON.stringify({ error: "username は文字列で指定してください" }));
          return;
        }
        const onlyUsername = isValidStr(username) ? username : null;
        const result = await db.purgeSuspiciousLikesForAuthor(author, dryRun === true, onlyUsername);
        if (!result.dry_run) {
          console.log(`🧹 手動で不正いいねを削除: author=${author}${onlyUsername ? " username=" + onlyUsername : ""} removed=${result.removed_count}`);
        }
        res.writeHead(200, { "Content-Type": "application/json" });
        res.end(JSON.stringify({ ok: true, result }));
      } catch (e) {
        res.writeHead(500, { "Content-Type": "application/json" });
        res.end(JSON.stringify({ error: e.message }));
      }
    });
    return;
  }

  // POST /api/reset-author-likes { author, dryRun }
  // 指定職人の全コースのいいね数を0にし、likesテーブルのいいねも全て削除する。
  // 削除したいいねはバックアップされ、「不正いいね自動検知履歴」(action=manual_reset)から復元できる。
  // dryRun=true のときは件数だけ返して何も変更しない。
  if (req.method === "POST" && pathname === "/api/reset-author-likes") {
    let body = "";
    req.on("data", d => body += d);
    req.on("end", async () => {
      try {
        const { author, dryRun } = JSON.parse(body);
        if (!isValidStr(author)) {
          res.writeHead(400, { "Content-Type": "application/json" });
          res.end(JSON.stringify({ error: "author は必須です" }));
          return;
        }
        const result = await db.resetAuthorLikes(author, dryRun === true);
        if (!result.dry_run && result.incident_id) {
          console.log(`🧽 職人のいいねを全てリセット: author=${author} courses=${result.course_count} likeCount=${result.total_like_count} likeRows=${result.like_rows} incident=${result.incident_id}`);
        }
        res.writeHead(200, { "Content-Type": "application/json" });
        res.end(JSON.stringify({ ok: true, result }));
      } catch (e) {
        res.writeHead(500, { "Content-Type": "application/json" });
        res.end(JSON.stringify({ error: e.message }));
      }
    });
    return;
  }

  // GET /api/like-fraud-incident-likes?id=N (検知履歴1件で削除したいいねの、ユーザー名ごとの内訳)
  if (req.method === "GET" && pathname === "/api/like-fraud-incident-likes") {
    try {
      const id = parseInt(url.searchParams.get("id") || "", 10);
      if (!Number.isInteger(id)) {
        res.writeHead(400, { "Content-Type": "application/json" });
        res.end(JSON.stringify({ error: "id は必須です" }));
        return;
      }
      const users = await db.listIncidentDeletedLikes(id);
      const base = await db.getIncidentBaseCounts(id); // 「職人のいいねを全てリセット」で戻す、7日より古いいいね数の分
      res.writeHead(200, { "Content-Type": "application/json" });
      res.end(JSON.stringify({ ok: true, users, base }));
    } catch (e) {
      res.writeHead(500, { "Content-Type": "application/json" });
      res.end(JSON.stringify({ error: e.message }));
    }
    return;
  }

  // POST /api/restore-likes { incidentId, username? }
  // 自動削除したいいねを復元する。username を指定するとそのユーザー名のぶんだけ復元する。
  if (req.method === "POST" && pathname === "/api/restore-likes") {
    let body = "";
    req.on("data", d => body += d);
    req.on("end", async () => {
      try {
        const { incidentId, username } = JSON.parse(body);
        if (!Number.isInteger(incidentId)) {
          res.writeHead(400, { "Content-Type": "application/json" });
          res.end(JSON.stringify({ error: "incidentId は必須です" }));
          return;
        }
        const onlyUsername = isValidStr(username) ? username : null;
        const result = await db.restoreDeletedLikes(incidentId, onlyUsername);
        console.log(`♻️ 自動削除したいいねを復元: incident=${incidentId}${onlyUsername ? " username=" + onlyUsername : ""} restored=${result.restored_count} base_restored=${result.base_restored_count}`);
        res.writeHead(200, { "Content-Type": "application/json" });
        res.end(JSON.stringify({ ok: true, result }));
      } catch (e) {
        res.writeHead(500, { "Content-Type": "application/json" });
        res.end(JSON.stringify({ error: e.message }));
      }
    });
    return;
  }

  res.writeHead(404, { "Content-Type": "application/json" });
  res.end(JSON.stringify({ error: "not found" }));
}

// ─────────────────────────────────────────────
// 職人チャット用 公開API（Basic認証不要、トークン認証）
// ─────────────────────────────────────────────

function sendJson(res, status, obj) {
  res.writeHead(status, { "Content-Type": "application/json" });
  res.end(JSON.stringify(obj));
}


function httpsRequest(options, body) {
  return new Promise((resolve, reject) => {
    const req = https.request(options, res => {
      let data = "";
      res.setEncoding("utf8");
      res.on("data", chunk => { data += chunk; });
      res.on("end", () => resolve({ statusCode: res.statusCode, headers: res.headers, body: data }));
    });
    req.on("error", reject);
    if (body) req.write(body);
    req.end();
  });
}

async function scratchLogin(username, password) {
  const csrfRes = await httpsRequest({
    hostname: "scratch.mit.edu",
    path: "/csrf_token/",
    method: "GET",
    headers: { "User-Agent": "MarioMakerServer/1.0" },
  });
  const csrfCookies = csrfRes.headers["set-cookie"] || [];
  const csrfMatch = csrfCookies.map(c => c.match(/scratchcsrftoken=([^;]+)/)).find(Boolean);
  if (!csrfMatch) throw new Error("CSRFトークン取得失敗");
  const csrfToken = csrfMatch[1];

  const bodyStr = JSON.stringify({ username, password });
  const loginRes = await httpsRequest({
    hostname: "scratch.mit.edu",
    path: "/login/",
    method: "POST",
    headers: {
      "Content-Type": "application/json",
      "Content-Length": Buffer.byteLength(bodyStr),
      "X-CSRFToken": csrfToken,
      "X-Requested-With": "XMLHttpRequest",
      "Cookie": `scratchcsrftoken=${csrfToken}; scratchlanguage=en;`,
      "Referer": "https://scratch.mit.edu",
      "User-Agent": "MarioMakerServer/1.0",
    },
  }, bodyStr);

  const loginCookies = loginRes.headers["set-cookie"] || [];
  const sessionMatch = loginCookies.map(c => c.match(/scratchsessionsid="?([^;"]+)"?/)).find(Boolean);
  if (!sessionMatch) {
    throw new Error(`ログイン失敗(status ${loginRes.statusCode}): ${loginRes.body.slice(0, 200)}`);
  }
  return sessionMatch[1];
}

function withTimeout(promise, ms, label) {
  return Promise.race([
    promise,
    new Promise((_, reject) => setTimeout(() => reject(new Error(`${label}タイムアウト`)), ms)),
  ]);
}

class CloudManager {
  constructor() {
    this.scratch    = { conn: null, isReconnecting: false, delay: 5000 };
    this.turbowarp  = { conn: null, isReconnecting: false, delay: 2000 };
    this.queue      = [];
    this.processing = false;
    this.recentUsers = new Map();
    // 営業日ごとに、既にDB記録済みのusernameを覚えておき、無駄なDB書き込みを減らす
    this.recordedBusinessDay = null;
    this.recordedUsernamesToday = new Set();
  }

  // 営業日(6:00〜翌1:00)に訪れたユーザーとしてusernameをDBに記録する（fire-and-forget）
  recordDailyVisit(username) {
    const businessDay = db.getBusinessDayForRecording();
    if (!businessDay) return; // 1:00〜5:59の空白時間は記録しない
    if (businessDay !== this.recordedBusinessDay) {
      // 営業日が切り替わったら、記録済みセットをリセットする
      this.recordedBusinessDay = businessDay;
      this.recordedUsernamesToday = new Set();
    }
    if (this.recordedUsernamesToday.has(username)) return; // このプロセス内では既に記録済み
    this.recordedUsernamesToday.add(username);
    db.recordDailyActiveUser(username, businessDay).catch(e => {
      console.error("訪問ユーザー記録失敗:", e.message);
    });
  }

  trackUser(s) {
    try {
      const { next: p1 } = parseUserId(s, 0);
      const { cmd, next: p2 } = parseCmd(s, p1);
      if (cmd === CMD.UPLOAD) {
        const { value: username } = decodeAlphabet(s, p2);
        if (isValidStr(username)) {
          this.recentUsers.set(username, Math.floor(Date.now() / 1000));
          this.recordDailyVisit(username);
          db.trackOnlinePeak(this.getOnlineUsers());
        }
        return;
      }
      const { value: username } = decodeAlphabet(s, p2);
      if (isValidStr(username)) {
        this.recentUsers.set(username, Math.floor(Date.now() / 1000));
        this.recordDailyVisit(username);
        db.trackOnlinePeak(this.getOnlineUsers());
      }
    } catch (_) {}
  }

  getOnlineUsers() {
    const cutoff = Math.floor(Date.now() / 1000) - 5 * 60;
    for (const [username, lastSeen] of this.recentUsers) {
      if (lastSeen < cutoff) this.recentUsers.delete(username);
    }
    return this.recentUsers.size;
  }

  getOnlineUsernames() {
    const cutoff = Math.floor(Date.now() / 1000) - 5 * 60;
    for (const [username, lastSeen] of this.recentUsers) {
      if (lastSeen < cutoff) this.recentUsers.delete(username);
    }
    return Array.from(this.recentUsers.keys());
  }

  // ── オンライン時間の記録（紫の職人名の判定用）──
  // 1分ごとに、そのとき onlineUsernames に載っているユーザー名全員へ経過秒数を足し、DB(online_time_hourly)へ保存する。
  // 保存に失敗したぶんは次回にまとめて再試行する。サーバー停止時(SIGTERM)にも残りを保存する。
  startOnlineTimeTracking() {
    this.onlineTimePending = new Map(); // bucket -> Map(username -> seconds)
    this.lastOnlineTick = Date.now();
    setInterval(async () => {
      const now = Date.now();
      const dt = Math.min(Math.round((now - this.lastOnlineTick) / 1000), 120);
      this.lastOnlineTick = now;
      if (dt > 0) {
        const bucket = Math.floor(now / 1000 / 3600);
        let m = this.onlineTimePending.get(bucket);
        if (!m) { m = new Map(); this.onlineTimePending.set(bucket, m); }
        for (const username of this.getOnlineUsernames()) m.set(username, (m.get(username) || 0) + dt);
      }
      await this.flushOnlineTime();
    }, 60 * 1000).unref();
    setInterval(() => {
      db.cleanupOldOnlineTime().catch(e => console.error("オンライン時間の古い記録の削除失敗:", e.message));
      db.cleanupOldLoginRecords().catch(e => console.error("古いログイン記録の削除失敗:", e.message));
    }, 60 * 60 * 1000).unref();
    db.cleanupOldOnlineTime().catch(() => {});
    db.cleanupOldLoginRecords().catch(() => {});
    console.log("📅 オンライン時間の記録: 1分ごと（直近1週間の合計が最長のユーザー名の職人を紫に）");
  }

  async flushOnlineTime() {
    if (!this.onlineTimePending || this.onlineTimePending.size === 0) return;
    const batch = this.onlineTimePending;
    this.onlineTimePending = new Map();
    const entries = [];
    for (const [bucket, m] of batch) for (const [username, sec] of m) entries.push([bucket, username, sec]);
    try {
      await db.addOnlineTime(entries);
    } catch (e) {
      console.error("オンライン時間の保存失敗（次回に再試行）:", e.message);
      for (const [bucket, m] of batch) {
        let cur = this.onlineTimePending.get(bucket);
        if (!cur) { cur = new Map(); this.onlineTimePending.set(bucket, cur); }
        for (const [username, sec] of m) cur.set(username, (cur.get(username) || 0) + sec);
      }
    }
  }

  enqueue(name, value, setter, source) {
    this.queue.push({ name, value, setter, source, receivedAt: Date.now() });
    if (!this.processing) this.processQueue();
  }

  async processQueue() {
    this.processing = true;
    while (this.queue.length > 0) {
      const { name, value, setter, source, receivedAt } = this.queue.shift();
      this.trackUser(String(value));
      await onMessage(name, value, setter, () => this.getOnlineUsers(), { source, receivedAt });
    }
    this.processing = false;
  }

  connectScratch() {
    if (this.scratch.conn?.readyState === WebSocket.OPEN || this.scratch.isReconnecting) return;
    this.scratch.isReconnecting = true;
    console.log("🔄 Scratch Cloud 接続中...");

    withTimeout(scratchLogin(USERNAME, PASSWORD), 15000, "Scratchログイン")
      .then(sessionId => {
        const ws = new WebSocket("wss://clouddata.scratch.mit.edu", {
          headers: {
            Cookie: `scratchsessionsid=${sessionId};`,
            Origin: "https://scratch.mit.edu",
            "User-Agent": "MarioMakerServer/1.0",
          },
        });

        const connectTimeout = setTimeout(() => {
          console.error("❌ Scratch WebSocket接続タイムアウト");
          ws.terminate();
        }, 15000);

        const setter = (name, value) => {
          if (ws.readyState !== WebSocket.OPEN) return Promise.reject(new Error("Scratch切断"));
          ws.send(JSON.stringify({ method: "set", name, value: String(value), user: USERNAME, project_id: PROJECT_ID }) + "\n");
          return Promise.resolve();
        };
        this.scratch.setter = setter; // サーバーバージョン通知など、受信とは無関係にこちらから送る処理で使う

        ws.on("open", async () => {
          clearTimeout(connectTimeout);
          ws.send(JSON.stringify({ method: "handshake", user: USERNAME, project_id: PROJECT_ID }) + "\n");
          this.scratch.conn  = ws;
          this.scratch.delay = 5000;
          this.scratch.isReconnecting = false;
          console.log("✅ Scratch Cloud 接続成功（直接接続）");
          console.log("🔄 Scratch クラウド変数を初期化中...");
          for (const v of [...REQUEST_VARS, ...CLOUD_VARS]) { await setter(v, "0"); await sleep(SEND_INTERVAL); }
          console.log("✅ Scratch クラウド変数初期化完了");
        });

        ws.on("message", raw => {
          try {
            const text = Buffer.isBuffer(raw) ? raw.toString("utf8") : raw;
            for (const line of text.trim().split("\n")) {
              if (!line) continue;
              const data = JSON.parse(line);
              if (data.method === "set" && [...REQUEST_VARS, ...CLOUD_VARS].includes(data.name)) {
                this.enqueue(data.name, data.value, setter, "scratch");
              }
            }
          } catch (e) { console.warn("⚠️ Scratch メッセージ解析失敗:", e.message); }
        });

        ws.on("close", () => {
          clearTimeout(connectTimeout);
          console.warn("⚠️ Scratch 切断");
          this.scratch.conn = null;
          this.scratch.isReconnecting = false;
          this.scheduleReconnect("scratch");
        });

        ws.on("error", e => {
          clearTimeout(connectTimeout);
          console.error("❌ Scratch エラー:", e.message);
          this.scratch.conn = null;
          this.scratch.isReconnecting = false;
          this.scheduleReconnect("scratch");
        });
      })
      .catch(e => {
        console.error("❌ Scratch 接続失敗:", e.message);
        this.scratch.conn = null;
        this.scratch.isReconnecting = false;
        this.scheduleReconnect("scratch");
      });
  }

  connectTurboWarp() {
    if (this.turbowarp.conn?.readyState === WebSocket.OPEN || this.turbowarp.isReconnecting) return;
    this.turbowarp.isReconnecting = true;
    try {
      const ws = new WebSocket("wss://clouddata.turbowarp.org", { headers: { "User-Agent": "MarioMakerServer/1.0" } });
      const setter = (name, value) => {
        if (ws.readyState !== WebSocket.OPEN) return Promise.reject(new Error("TW切断"));
        ws.send(JSON.stringify({ method: "set", name, value: String(value), user: "server-bot", project_id: PROJECT_ID }));
        return Promise.resolve();
      };
      this.turbowarp.setter = setter; // サーバーバージョン通知など、受信とは無関係にこちらから送る処理で使う
      ws.on("open", async () => {
        ws.send(JSON.stringify({ method: "handshake", user: "server-bot", project_id: PROJECT_ID }));
        this.turbowarp.conn  = ws;
        this.turbowarp.delay = 2000;
        this.turbowarp.isReconnecting = false;
        console.log("✅ TurboWarp Cloud 接続成功");
        console.log("🔄 TurboWarp クラウド変数を初期化中...");
        for (const v of [...REQUEST_VARS, ...CLOUD_VARS]) { await setter(v, "0"); await sleep(SEND_INTERVAL); }
        console.log("✅ TurboWarp クラウド変数初期化完了");
      });
      ws.on("message", raw => {
        try {
          const text = Buffer.isBuffer(raw) ? raw.toString("utf8") : raw;
          for (const line of text.trim().split("\n")) {
            if (!line) continue;
            const data = JSON.parse(line);
            if (data.method === "set" && [...REQUEST_VARS, ...CLOUD_VARS].includes(data.name)) {
              this.enqueue(data.name, data.value, setter, "turbowarp");
            }
          }
        } catch (e) { console.warn("⚠️ TW メッセージ解析失敗:", e.message); }
      });
      ws.on("close", () => { console.warn("⚠️ TurboWarp 切断"); this.turbowarp.conn = null; this.turbowarp.isReconnecting = false; this.scheduleReconnect("turbowarp"); });
      ws.on("error", e => { console.error("❌ TurboWarp エラー:", e.message); this.turbowarp.conn = null; this.turbowarp.isReconnecting = false; this.scheduleReconnect("turbowarp"); });
    } catch (e) {
      console.error("❌ TurboWarp 接続作成失敗:", e.message);
      this.turbowarp.isReconnecting = false;
      this.scheduleReconnect("turbowarp");
    }
  }

  scheduleReconnect(mode) {
    const data = this[mode];
    if (data.isReconnecting) return;
    const delay = Math.min(data.delay, 3600000);
    console.log(`⏰ ${mode} 再接続 ${delay}ms 後`);
    data.delay = Math.min(data.delay * 3, 3600000);
    setTimeout(() => { if (mode === "scratch") this.connectScratch(); else this.connectTurboWarp(); }, delay);
  }

  scheduleWeeklyReset() {
    setInterval(async () => {
      await db.deleteOldLikes().catch(e => console.error("いいねクリーンアップ失敗:", e));
      console.log("🗑️ いいねクリーンアップ実行");
    }, 60 * 60 * 1000);
    console.log("📅 いいねクリーンアップ: 1時間ごとに実行");
  }

  // オンライン対戦で選出できるコースの判定（未判定のコースだけを5分ごとに判定する）
  scheduleCourseSelectableJudging() {
    let running = false;
    const run = async () => {
      if (running) return;
      running = true;
      try {
        const { judged, selectable } = await db.judgeUnjudgedCourses();
        if (judged > 0) console.log(`🎯 選出可能コースを判定: ${judged}件（うち選出可能 ${selectable}件）`);
        db.pruneBattleRoomCourses();
      } catch (e) {
        console.error("選出可能コースの判定失敗:", e);
      } finally {
        running = false;
      }
    };
    // 起動直後に1回（すでにあるコースを判定）、その後は5分ごと
    db.applySelectableThreshold().catch(e => console.error("選出基準の反映失敗:", e)).finally(run);
    setInterval(run, 5 * 60 * 1000);
    console.log("📅 選出可能コースの判定: 5分ごとに実行（未判定のコースのみ）");
  }

  scheduleLikeFraudDetection() {
    setInterval(async () => {
      try {
        const results = await db.detectAndCleanSuspiciousLikes();
        for (const r of results) {
          console.log(`🚨 不正いいね検知: course=${r.courseId} author=${r.author} removed=${r.removedCount} action=${r.action}`);
        }
      } catch (e) {
        console.error("不正いいね検知処理失敗:", e);
      }

      // 職人別の不正分いいね自動削除（管理ページの「この職人の不正分いいねを削除」と同じ処理）
      try {
        const purged = await db.autoPurgeSuspiciousLikes();
        for (const r of purged) {
          console.log(`🧹 不正分いいね自動削除: author=${r.author} removed=${r.removedCount} (投稿履歴あり=${r.postedAsAuthorCount}, 関連ユーザー=${r.linkedCount}, 履歴なし=${r.noHistoryCount}, 不正判定ユーザー名数=${r.suspiciousUsernameCount}(投稿履歴あり${r.postedUsernameCount}+関連${r.linkedUsernameCount}), 不正判定ユーザーのいいね=${r.suspiciousLikeCount}, 検知回数=${r.incidentCount})`);
          if (r.escalated) {
            const parts = [];
            if (r.escalation.reset) parts.push(`全コースのいいね/プレイ数リセット(${r.escalation.reset.coursesReset}コース, いいね${r.escalation.reset.likesDeleted}件削除)`);
            if (r.escalation.locked) parts.push("パスワードをリセットしてログイン不可に");
            console.log(`⛔ 繰り返し検知(${r.incidentCount}回目)のため措置: author=${r.author} ${parts.join(" / ")}`);
          }
        }
      } catch (e) {
        console.error("不正分いいね自動削除失敗:", e);
      }

      // 重複いいね（共通の職人名で投稿しているユーザー名が、同じコースにいいね）の自動削除
      try {
        const dups = await db.autoPurgeDuplicateLikes();
        for (const r of dups) {
          console.log(`🧹 重複いいね自動削除: author=${r.author} removed=${r.removedCount} (${r.courseCount}コース / ${r.userCount}ユーザー名)`);
        }
      } catch (e) {
        console.error("重複いいね自動削除失敗:", e);
      }
    }, 10 * 60 * 1000);
    console.log("📅 不正いいね検知・不正分いいね自動削除: 10分ごとに実行");
  }

  scheduleDailyCleanup() {
    // DBの容量を圧迫しないよう、古くなった各種データを定期的に削除する（1日ごと）
    const DAU_RETENTION_DAYS  = 30; // 営業日ごとの訪問ユーザー記録の保存期間
    const DELETED_LIKES_RETENTION_DAYS = 30; // 自動削除したいいねのバックアップ（復元できる期間）
    setInterval(async () => {
      try {
        await db.cleanupOldDailyActiveUsers(DAU_RETENTION_DAYS);
        await db.cleanupOldDeletedLikes(DELETED_LIKES_RETENTION_DAYS);
        await db.cleanupOldOnlinePeaks(DAU_RETENTION_DAYS);
        await db.cleanupOldBattleMatches(30);
        await db.cleanupOldBattleRooms(1);
        await db.cleanupOldBattleAuth(1);
      } catch (e) {
        console.error("定期データクリーンアップ失敗:", e);
      }
    }, 24 * 60 * 60 * 1000);
    console.log("📅 定期データクリーンアップ: 1日ごとに実行");
  }

  scheduleBattleRoomSettle() {
    // CMD=81から10分以上CMD=86が来ないルームを、全員負けとして精算する（起動直後にも実行 → 再起動をまたいだルームも精算される）
    let running = false;
    const run = async () => {
      if (running) return;
      running = true;
      try {
        const n = await db.settleExpiredBattleRooms();
        if (n > 0) console.log(`⏱ バトルルーム ${n}件を、結果なし(タイムアウト)で精算しました`);
      } catch (e) {
        console.error("バトルルームのタイムアウト精算失敗:", e.message);
      } finally {
        running = false;
      }
    };
    run();
    setInterval(run, 30 * 1000).unref();
    console.log("📅 バトルルームのタイムアウト精算: 30秒ごとに確認（CMD=81から10分）");
  }

  /** 受信への返信ではなく、こちらから能動的に送るとき用。接続中の全クラウド接続（Scratch/TurboWarp）に同じ内容を送る */
  async broadcastCloud(payload) {
    const targets = [];
    if (this.scratch.conn?.readyState === WebSocket.OPEN && this.scratch.setter) targets.push(this.scratch.setter);
    if (this.turbowarp.conn?.readyState === WebSocket.OPEN && this.turbowarp.setter) targets.push(this.turbowarp.setter);
    for (const setter of targets) {
      try {
        await sendCloud(setter, randomCloud(), payload);
      } catch (e) {
        console.warn("⚠️ ブロードキャスト送信失敗:", e.message);
      }
    }
  }

  scheduleServerVersionBroadcast() {
    // CMD=-10: サーバーバージョンを、userId=-1固定で5秒おきに全クライアントへ通知する。
    // 内容データ: サーバーバージョン(Len) + 2000年1月1日(UTC)からの経過秒数・四捨五入(LenLen)
    // バージョンはDBのserver_settingsテーブル(key='server_version')から読む（Len形式のため整数で保存すること）。
    // Supabaseのテーブルエディタでそのvalueを直接書き換えれば、次の送信（最大5秒後）から反映される（サーバーの再起動は不要）。
    let running = false;
    const run = async () => {
      if (running) return;
      running = true;
      try {
        const version = await db.getServerSetting("server_version");
        if (version == null) { console.warn("⚠️ [server_version] DBに server_version が設定されていません（server_settingsテーブル）"); return; }
        const versionNum = parseInt(version, 10);
        if (!Number.isInteger(versionNum)) { console.warn(`⚠️ [server_version] server_version の値が整数ではありません: "${version}"（Len形式で送るため整数である必要があります）`); return; }
        const secondsSince2000 = Math.round((Date.now() - Date.UTC(2000, 0, 1)) / 1000);
        const payload = encodeLenLen(-1) + encodeLen(CMD.SERVER_VERSION) + encodeLen(versionNum) + encodeLenLen(secondsSince2000);
        await this.broadcastCloud(payload);
      } catch (e) {
        console.error("サーバーバージョン通知(CMD=-10)失敗:", e.message);
      } finally {
        running = false;
      }
    };
    run();
    setInterval(run, 5 * 1000).unref();
    console.log("📅 サーバーバージョン通知(CMD=-10): 5秒ごとに送信");
  }


  async start() {
    let lastUncaughtMsg = null;
    let uncaughtCount = 0;
    let uncaughtLogTimer = null;
    process.on("uncaughtException", e => {
      if (e.message === lastUncaughtMsg) {
        uncaughtCount++;
        if (!uncaughtLogTimer) {
          uncaughtLogTimer = setTimeout(() => {
            console.error(`❌ uncaughtException（直近30秒で同内容が${uncaughtCount}回発生）: ${lastUncaughtMsg}`);
            uncaughtCount = 0;
            uncaughtLogTimer = null;
          }, 30000);
        }
      } else {
        lastUncaughtMsg = e.message;
        uncaughtCount = 0;
        console.error("❌ uncaughtException:", e.message);
      }
    });
    process.on("unhandledRejection", e => {
      console.error("❌ unhandledRejection:", e);
    });
    pwcrypt.loadKey(); // 鍵がない/不正ならここで例外 → 起動失敗（CMD=52/54が黙って失敗するのを防ぐ）
    await db.initDB();
    await db.loadOnlinePeaks().catch(e => console.error("最大同接数の読み込み失敗:", e.message));
    await Promise.allSettled([this.connectScratch(), Promise.resolve(this.connectTurboWarp())]);
    this.scheduleWeeklyReset();
    this.scheduleLikeFraudDetection();
    this.scheduleCourseSelectableJudging();
    this.scheduleDailyCleanup();
    this.scheduleBattleRoomSettle();
    this.scheduleServerVersionBroadcast();
    this.startOnlineTimeTracking();
    getAuthorColors(); // 起動直後に紫・緑の対象を求めておく（失敗しても次の呼び出しで再試行される）

    getServerStatus = () => ({
      scratch:   this.scratch.conn?.readyState === WebSocket.OPEN ? "connected" : "disconnected",
      turbowarp: this.turbowarp.conn?.readyState === WebSocket.OPEN ? "connected" : "disconnected",
      queue:     this.queue.length,
      onlineUsers: this.getOnlineUsers(),
      onlineUsernames: this.getOnlineUsernames(),
      uptime:    process.uptime(),
      total:     requestLogSeq, // 起動後にログへ記録したリクエスト数
    });

    const server = http.createServer(async (req, res) => {
      const url = new URL(req.url, `http://localhost`);

      if (url.pathname === "/manage") {
        const html = fs.readFileSync(path.join(__dirname, "manage.html"), "utf8");
        res.writeHead(200, { "Content-Type": "text/html; charset=utf-8" });
        res.end(html);
        return;
      }

      if (url.pathname.startsWith("/apply-api/")) {
        await handleApplyAPI(req, res, url);
        return;
      }

      if (url.pathname.startsWith("/api/")) {
        await handleManageAPI(req, res);
        return;
      }

      res.writeHead(200, { "Content-Type": "application/json" });
      const businessDay = db.getBusinessDayForDisplay();
      const dailyActiveUsers = await db.countDailyActiveUsers(businessDay).catch(() => null);
      res.end(JSON.stringify({
        status:    "ok",
        scratch:   this.scratch.conn?.readyState === WebSocket.OPEN ? "connected" : "disconnected",
        turbowarp: this.turbowarp.conn?.readyState === WebSocket.OPEN ? "connected" : "disconnected",
        queue:     this.queue.length,
        onlineUsers: this.getOnlineUsers(),
        onlineUsernames: this.getOnlineUsernames(),
        businessDay: businessDay,          // 対象の営業日（6:00〜翌1:00）
        dailyActiveUsers: dailyActiveUsers, // その営業日に訪れたユニークユーザー数
        uptime:    process.uptime(),
      }));
    });
    server.listen(PORT, () => console.log(`🌐 ヘルスチェック: http://0.0.0.0:${PORT}`));
    setInterval(() => {
      const s = this.scratch.conn?.readyState === WebSocket.OPEN ? "✅" : "❌";
      const t = this.turbowarp.conn?.readyState === WebSocket.OPEN ? "✅" : "❌";
      console.log(`💡 Health - Scratch:${s} TurboWarp:${t} Queue:${this.queue.length} Online:${this.getOnlineUsers()}`);
    }, 5 * 60 * 1000);
    const shutdown = async () => {
      console.log("🛑 シャットダウン...");
      try { this.scratch.conn?.close();   } catch (_) {}
      try { this.turbowarp.conn?.close(); } catch (_) {}
      server.close();
      // 記録中のオンライン時間を保存してから終了する（最大3秒待つ）
      await Promise.race([this.flushOnlineTime().catch(() => {}), new Promise(r => setTimeout(r, 3000))]);
      db.pool.end();
      process.exit(0);
    };
    process.on("SIGTERM", shutdown);
    process.on("SIGINT",  shutdown);
    console.log("🚀 サーバー起動完了");
  }
}

if (require.main === module) {
  new CloudManager().start().catch(e => { console.error("❌ 起動失敗:", e); process.exit(1); });
}

module.exports = { CloudManager };

"use strict";
/**
 * DB層 - Supabase (PostgreSQL)
 * 環境変数: DATABASE_URL
 */

const { Pool } = require("pg");
const crypto   = require("crypto");
const bcrypt   = require("bcryptjs");
const zlib     = require("zlib");

const pool = new Pool({
  connectionString: process.env.DATABASE_URL,
  ssl: { rejectUnauthorized: false },
  max: 10,
  idleTimeoutMillis: 30000,
});

// ─────────────────────────────────────────────
// 初期化
// ─────────────────────────────────────────────
async function initDB() {
  await pool.query(`
    CREATE TABLE IF NOT EXISTS courses (
      id            TEXT    PRIMARY KEY,
      title         TEXT    NOT NULL,
      author        TEXT    NOT NULL,
      username      TEXT    NOT NULL DEFAULT '',
      stage_data    TEXT    NOT NULL,
      posted_at     BIGINT  NOT NULL,
      play_count    INT     NOT NULL DEFAULT 0,
      attempt_count INT     NOT NULL DEFAULT 0,
      clear_count   INT     NOT NULL DEFAULT 0,
      like_count    INT     NOT NULL DEFAULT 0
    );
    ALTER TABLE courses ADD COLUMN IF NOT EXISTS username TEXT NOT NULL DEFAULT '';
    ALTER TABLE courses ADD COLUMN IF NOT EXISTS ip_address TEXT;
    ALTER TABLE courses ADD COLUMN IF NOT EXISTS red INT NOT NULL DEFAULT 0;
    -- オンライン対戦で選出できるコースか（NULL=未判定 / TRUE=選出可能 / FALSE=選出不可）と、判定に使った空気以外のブロック数
    ALTER TABLE courses ADD COLUMN IF NOT EXISTS block_count INT;
    ALTER TABLE courses ADD COLUMN IF NOT EXISTS selectable BOOLEAN;
    CREATE INDEX IF NOT EXISTS idx_courses_unjudged   ON courses(posted_at) WHERE selectable IS NULL;
    CREATE INDEX IF NOT EXISTS idx_courses_selectable ON courses(id)        WHERE selectable;

    -- メダル機能は見送りになったため、course_daily_attempts(週間プレイ回数ランキング用)は作成しない。
    -- 既に作成済みの環境向けに、このテーブル自体も削除する。
    DROP TABLE IF EXISTS course_daily_attempts;

    CREATE TABLE IF NOT EXISTS likes (
      id         SERIAL  PRIMARY KEY,
      username   TEXT    NOT NULL,
      course_id  TEXT    NOT NULL REFERENCES courses(id) ON DELETE CASCADE,
      created_at BIGINT  NOT NULL DEFAULT EXTRACT(EPOCH FROM NOW())::BIGINT,
      UNIQUE (username, course_id)
    );
    ALTER TABLE likes ADD COLUMN IF NOT EXISTS
      created_at BIGINT NOT NULL DEFAULT EXTRACT(EPOCH FROM NOW())::BIGINT;
    -- 管理者が復元したいいね。自動検知・自動削除の対象から外す
    ALTER TABLE likes ADD COLUMN IF NOT EXISTS protected BOOLEAN NOT NULL DEFAULT FALSE;

    CREATE TABLE IF NOT EXISTS notifications (
      username   TEXT    PRIMARY KEY,
      cmd        INT     NOT NULL
    );

    CREATE TABLE IF NOT EXISTS bans (
      username   TEXT    PRIMARY KEY,
      expires_at BIGINT  NOT NULL
    );

    -- おすすめコースの申請（別サイトから職人がログインして申請する）
    --   status: pending=未審査 / reviewing=審査中 / approved=承認 / rejected=却下
    CREATE TABLE IF NOT EXISTS course_applications (
      id                SERIAL  PRIMARY KEY,
      author            TEXT    NOT NULL,
      course_id         TEXT,
      title             TEXT    NOT NULL,
      comment           TEXT    NOT NULL DEFAULT '',
      stage_data        TEXT    NOT NULL,
      data_hash         TEXT    NOT NULL,
      status            TEXT    NOT NULL DEFAULT 'pending',
      review_comment    TEXT    NOT NULL DEFAULT '',
      created_at        BIGINT  NOT NULL,
      reviewed_at       BIGINT,
      recommended_added BOOLEAN NOT NULL DEFAULT FALSE
    );
    -- 同じセーブデータは、状態に関係なく1回しか申請できない
    CREATE UNIQUE INDEX IF NOT EXISTS idx_course_applications_hash ON course_applications(data_hash);
    CREATE INDEX IF NOT EXISTS idx_course_applications_author ON course_applications(author, created_at DESC);
    CREATE INDEX IF NOT EXISTS idx_course_applications_status ON course_applications(status, created_at DESC);

    CREATE TABLE IF NOT EXISTS ranking_excluded_makers (
      name       TEXT    PRIMARY KEY,
      added_at   BIGINT  NOT NULL DEFAULT EXTRACT(EPOCH FROM NOW())::BIGINT
    );

    CREATE TABLE IF NOT EXISTS official_makers (
      name       TEXT    PRIMARY KEY,
      added_at   BIGINT  NOT NULL DEFAULT EXTRACT(EPOCH FROM NOW())::BIGINT
    );

    CREATE TABLE IF NOT EXISTS announcements (
      id         SERIAL  PRIMARY KEY,
      title      TEXT    NOT NULL,
      body       TEXT    NOT NULL,
      created_at BIGINT  NOT NULL DEFAULT FLOOR(
        (EXTRACT(EPOCH FROM NOW()) - EXTRACT(EPOCH FROM TIMESTAMP '2000-01-01 00:00:00 UTC')) / 60
      )
    );

    CREATE TABLE IF NOT EXISTS maker_accounts (
      id            SERIAL  PRIMARY KEY,
      author        TEXT    NOT NULL,
      username      TEXT    NOT NULL,
      password_hash TEXT    NOT NULL,
      status        TEXT    NOT NULL DEFAULT 'pending',
      created_at    BIGINT  NOT NULL DEFAULT EXTRACT(EPOCH FROM NOW())::BIGINT
    );
    ALTER TABLE maker_accounts ADD COLUMN IF NOT EXISTS password_locked_at BIGINT;

    -- 不正分いいね自動削除の措置（3回以上でリセット・5回以上でロック）に切り替えた時刻。切り替え前に3回以上検知済みの職人は、リセットの対象外にする
    CREATE TABLE IF NOT EXISTS auto_purge_policy (id INT PRIMARY KEY, started_at BIGINT NOT NULL);
    INSERT INTO auto_purge_policy (id, started_at) VALUES (1, EXTRACT(EPOCH FROM NOW())::BIGINT) ON CONFLICT DO NOTHING;

    CREATE UNIQUE INDEX IF NOT EXISTS idx_maker_accounts_confirmed_author
      ON maker_accounts(author) WHERE status = 'confirmed';
    CREATE INDEX IF NOT EXISTS idx_maker_accounts_author ON maker_accounts(author);

    -- チャット機能は2026年10月20日にサービスを終了し、関連コードを撤去したため、
    -- 使っていたテーブルも削除する（既に作成済みの環境向け）。
    DROP TABLE IF EXISTS chat_sessions;
    DROP TABLE IF EXISTS chat_messages;
    DROP TABLE IF EXISTS chat_dm;
    DROP TABLE IF EXISTS chat_bans;
    DROP TABLE IF EXISTS chat_reports;
    DROP TABLE IF EXISTS chat_blocks;
    DROP TABLE IF EXISTS chat_banned_words;
    DROP TABLE IF EXISTS chat_dm_reads;
    DROP TABLE IF EXISTS chat_daily_usage;

    CREATE TABLE IF NOT EXISTS daily_active_users (
      username     TEXT    NOT NULL,
      business_day TEXT    NOT NULL,
      first_seen_at BIGINT NOT NULL DEFAULT EXTRACT(EPOCH FROM NOW())::BIGINT,
      PRIMARY KEY (username, business_day)
    );
    CREATE INDEX IF NOT EXISTS idx_dau_business_day ON daily_active_users(business_day);

    -- オンライン対戦（通信であそぶ）の職人ごとの成績
    CREATE TABLE IF NOT EXISTS battle_stats (
      author         TEXT    PRIMARY KEY,
      rating         INT     NOT NULL DEFAULT 0,
      matches        INT     NOT NULL DEFAULT 0,
      wins           INT     NOT NULL DEFAULT 0,
      last_played_at BIGINT  NOT NULL DEFAULT 0
    );
    ALTER TABLE battle_stats ALTER COLUMN rating SET DEFAULT 0;

    -- 1試合ごとの結果（週間バトルランキングの「週間勝利回数」を数えるために使う）
    CREATE TABLE IF NOT EXISTS battle_matches (
      id            SERIAL  PRIMARY KEY,
      winner        TEXT    NOT NULL,
      loser         TEXT    NOT NULL,
      winner_rating INT     NOT NULL,
      loser_rating  INT     NOT NULL,
      played_at     BIGINT  NOT NULL DEFAULT EXTRACT(EPOCH FROM NOW())::BIGINT
    );
    CREATE INDEX IF NOT EXISTS idx_battle_matches_played ON battle_matches(played_at DESC);
    CREATE INDEX IF NOT EXISTS idx_battle_rating ON battle_stats(rating DESC);

    -- 廃止したテーブル（週間プレイ回数用）。作成済みの環境では削除する
    DROP TABLE IF EXISTS battle_plays;

    -- オンライン対戦のルーム（CMD=81で参加者を保存 → CMD=86の結果でレート更新。10分以内に結果が来なければ全員負け）
    -- オンライン対戦(CMD=81)で、一度選出したコースを記録しておき、出尽くすまで選ばれないようにする
    CREATE TABLE IF NOT EXISTS battle_course_history (
      course_id   TEXT    PRIMARY KEY,  -- courses.id は TEXT なので型を合わせる
      selected_at BIGINT  NOT NULL
    );
    -- 修正前はcourse_idをBIGINTで作っていたため、既に作成済みの環境向けにTEXTへ直す
    ALTER TABLE battle_course_history ALTER COLUMN course_id TYPE TEXT USING course_id::TEXT;

    -- オンライン対戦(CMD=87)のユーザー認証: 「職人名」ごとに、最後にCMD=87を受け取った時刻を覚えておく。
    -- 一定時間(BATTLE_AUTH_VALID_SECONDS)が経つと失効する。usernameではなく職人名に対する認証。
    CREATE TABLE IF NOT EXISTS battle_auth (
      author           TEXT   PRIMARY KEY,
      authenticated_at BIGINT NOT NULL
    );

    CREATE TABLE IF NOT EXISTS battle_rooms (
      room_id      TEXT    PRIMARY KEY,
      participants TEXT    NOT NULL,                 -- 参加者の職人名のJSON配列
      started_at   BIGINT  NOT NULL,                 -- CMD=81を受け取った時刻(秒)
      settled      BOOLEAN NOT NULL DEFAULT FALSE    -- レート更新済みか
    );
    CREATE INDEX IF NOT EXISTS idx_battle_rooms_open ON battle_rooms(started_at) WHERE NOT settled;

    -- 最大同接数（scope='all' が全期間、営業日の文字列 'YYYY-MM-DD' がその営業日の最大）
    CREATE TABLE IF NOT EXISTS online_peaks (
      scope   TEXT    PRIMARY KEY,
      peak    INT     NOT NULL,
      peak_at BIGINT  NOT NULL DEFAULT EXTRACT(EPOCH FROM NOW())::BIGINT
    );

    CREATE INDEX IF NOT EXISTS idx_courses_likes   ON courses(like_count DESC);
    CREATE INDEX IF NOT EXISTS idx_courses_posted  ON courses(posted_at DESC);
    CREATE INDEX IF NOT EXISTS idx_courses_author  ON courses(author);
    CREATE INDEX IF NOT EXISTS idx_courses_title   ON courses(title);
    CREATE INDEX IF NOT EXISTS idx_likes_course    ON likes(course_id);
    CREATE INDEX IF NOT EXISTS idx_likes_created   ON likes(created_at DESC);

    CREATE TABLE IF NOT EXISTS like_fraud_incidents (
      id                   SERIAL  PRIMARY KEY,
      course_id            TEXT    NOT NULL,
      author               TEXT    NOT NULL,
      removed_count        INT     NOT NULL,
      action               TEXT    NOT NULL,
      disposable_ratio     REAL,
      prior_incident_count INT     NOT NULL DEFAULT 0,
      ban_days             INT,
      detected_at          BIGINT  NOT NULL DEFAULT EXTRACT(EPOCH FROM NOW())::BIGINT
    );
    ALTER TABLE like_fraud_incidents ADD COLUMN IF NOT EXISTS disposable_ratio REAL;
    ALTER TABLE like_fraud_incidents ADD COLUMN IF NOT EXISTS prior_incident_count INT NOT NULL DEFAULT 0;
    ALTER TABLE like_fraud_incidents ADD COLUMN IF NOT EXISTS ban_days INT;
    CREATE INDEX IF NOT EXISTS idx_fraud_detected ON like_fraud_incidents(detected_at DESC);

    -- 自動削除したいいねのバックアップ（管理ページから復元できるようにする）
    CREATE TABLE IF NOT EXISTS deleted_likes (
      id          SERIAL  PRIMARY KEY,
      incident_id INT,
      author      TEXT    NOT NULL,
      course_id   TEXT    NOT NULL,
      username    TEXT    NOT NULL,
      liked_at    BIGINT  NOT NULL,
      deleted_at  BIGINT  NOT NULL DEFAULT EXTRACT(EPOCH FROM NOW())::BIGINT,
      source      TEXT    NOT NULL,
      restored    BOOLEAN NOT NULL DEFAULT FALSE,
      restored_at BIGINT
    );
    CREATE INDEX IF NOT EXISTS idx_deleted_likes_incident ON deleted_likes(incident_id);
    CREATE INDEX IF NOT EXISTS idx_deleted_likes_deleted_at ON deleted_likes(deleted_at);

    -- 「職人のいいねを全てリセット」で0に戻した、コースごとのいいね数のうち、likesテーブルに行がなかった分
    -- （likesは約7日分しか保持されないため、それより古いいいね数）。検知履歴の「すべて復元」で、このぶんも戻す
    CREATE TABLE IF NOT EXISTS deleted_like_counts (
      id          SERIAL  PRIMARY KEY,
      incident_id INT     NOT NULL,
      course_id   TEXT    NOT NULL,
      base_count  INT     NOT NULL,
      deleted_at  BIGINT  NOT NULL DEFAULT EXTRACT(EPOCH FROM NOW())::BIGINT,
      restored    BOOLEAN NOT NULL DEFAULT FALSE,
      restored_at BIGINT
    );
    CREATE INDEX IF NOT EXISTS idx_deleted_like_counts_incident ON deleted_like_counts(incident_id);
    CREATE INDEX IF NOT EXISTS idx_deleted_like_counts_deleted_at ON deleted_like_counts(deleted_at);

    -- ユーザー名ごとの「オンライン(onlineUsernames)に載っていた時間」。1時間ごとの区切り(bucket)に秒数を足していく。
    -- 直近1週間(168区切り)の合計が最も長いユーザー名に紐づく職人の名前を紫にする(getOnlineTimeRanking / findPurpleAuthor)
    CREATE TABLE IF NOT EXISTS online_time_hourly (
      bucket   BIGINT NOT NULL,   -- UNIX秒 / 3600 (1時間ごと)
      username TEXT   NOT NULL,
      seconds  INT    NOT NULL DEFAULT 0,
      PRIMARY KEY (bucket, username)
    );

    -- パスワードログイン(CMD=54)に成功した「ユーザー名」と「職人名」の組。紫の判定で、今そのユーザー名を使っている職人を
    -- 確実に知るために使う（パスワードで本人確認済みの記録）。パスワード自体は保存しない
    CREATE TABLE IF NOT EXISTS maker_login_records (
      username      TEXT   NOT NULL,
      author        TEXT   NOT NULL,
      last_login_at BIGINT NOT NULL,            -- 最後にログインに成功したUNIX秒
      login_count   INT    NOT NULL DEFAULT 1,
      PRIMARY KEY (username, author)
    );
    CREATE INDEX IF NOT EXISTS idx_maker_login_records_username ON maker_login_records(username, last_login_at DESC);

    -- ユーザー名と職人名の紐づけ（不正いいね・重複いいねの検知用）。
    -- コースの投稿記録と、パスワードログインの記録(maker_login_records)の両方から作る
    CREATE OR REPLACE VIEW username_author_links AS
      SELECT username, author FROM courses
      UNION ALL
      SELECT username, author FROM maker_login_records;

    -- 管理ページで設定する「使用不可CMD」
    CREATE TABLE IF NOT EXISTS disabled_cmds (
      cmd        INT     PRIMARY KEY,
      created_at BIGINT  NOT NULL DEFAULT EXTRACT(EPOCH FROM NOW())::BIGINT
    );

    -- 運営おすすめコース（CMD=3で返す）。コースが削除されたら自動で外れる
    CREATE TABLE IF NOT EXISTS recommended_courses (
      course_id  TEXT    PRIMARY KEY REFERENCES courses(id) ON DELETE CASCADE,
      added_at   BIGINT  NOT NULL DEFAULT EXTRACT(EPOCH FROM NOW())::BIGINT
    );
    CREATE INDEX IF NOT EXISTS idx_recommended_added ON recommended_courses(added_at DESC);

    -- メンテナンス用の特別ユーザー名（id=1の1行しか持てない＝常に最大1つ）
    -- 汎用のサーバー設定（key-value）。CMD=-10で5秒ごとに通知する「サーバーバージョン」はここに保存する。
    -- Supabaseのテーブルエディタから直接 value を書き換えれば、そのまま反映される（サーバーの再起動は不要）。
    CREATE TABLE IF NOT EXISTS server_settings (
      key   TEXT PRIMARY KEY,
      value TEXT NOT NULL
    );
    INSERT INTO server_settings (key, value) VALUES ('server_version', '1000') ON CONFLICT (key) DO NOTHING;

    CREATE TABLE IF NOT EXISTS bypass_username (
      id         INT     PRIMARY KEY CHECK (id = 1),
      username   TEXT    NOT NULL,
      issued_at  BIGINT  NOT NULL DEFAULT EXTRACT(EPOCH FROM NOW())::BIGINT
    );
  `);

  // Supabaseの自動REST API(PostgREST)経由でのアクセスを塞ぐため、
  // publicスキーマの全テーブルでRLSを有効化する（ポリシーは追加しない=全面拒否）。
  // このアプリはDATABASE_URL経由の直接接続のみを使用しており、テーブル所有者ロールは
  // RLSを自動的にバイパスするため、サーバー自身の動作には影響しない。
  await pool.query(`
    DO $$
    DECLARE r RECORD;
    BEGIN
      FOR r IN SELECT tablename FROM pg_tables WHERE schemaname = 'public'
      LOOP
        EXECUTE format('ALTER TABLE public.%I ENABLE ROW LEVEL SECURITY;', r.tablename);
      END LOOP;
    END $$;
  `);

  console.log("✅ DB初期化完了");
}

// ─────────────────────────────────────────────
// コースID生成（a〜z, 0〜9の3文字×3ブロック）
// ─────────────────────────────────────────────
const COURSE_ID_CHARS = "abcdefghijklmnopqrstuvwxyz0123456789";

function generateCourseId() {
  const seg = () => Array.from(
    { length: 3 },
    () => COURSE_ID_CHARS[Math.floor(Math.random() * COURSE_ID_CHARS.length)]
  ).join("");
  return `${seg()}-${seg()}-${seg()}`;
}

// 2000年1月1日からの分数
function minutesSince2000() {
  const epoch2000 = Date.UTC(2000, 0, 1, 0, 0, 0);
  return Math.floor((Date.now() - epoch2000) / 60000);
}

// ─────────────────────────────────────────────
// 公式ユーザー
// ─────────────────────────────────────────────

async function isOfficialMaker(name) {
  const { rows } = await pool.query(
    "SELECT 1 FROM official_makers WHERE name=$1", [name]
  );
  return rows.length > 0;
}

// ─────────────────────────────────────────────
// コース保存
// ─────────────────────────────────────────────
async function saveCourse(title, author, username, stageData, ipAddress = null) {
  const { rows: dupRows } = await pool.query(
    "SELECT 1 FROM courses WHERE stage_data=$1", [stageData]
  );
  if (dupRows.length) return { duplicate: true };

  // 1職人あたり最大100コースまで
  const MAX_COURSES_PER_AUTHOR = 100;
  const { rows: authorCountRows } = await pool.query(
    "SELECT COUNT(*) FROM courses WHERE author=$1", [author]
  );
  if (parseInt(authorCountRows[0].count, 10) >= MAX_COURSES_PER_AUTHOR) {
    return { limitReached: true };
  }

  const postedAt = minutesSince2000();

  const { rows: lastRows } = await pool.query(
    "SELECT posted_at FROM courses WHERE author=$1 ORDER BY posted_at DESC LIMIT 1",
    [author]
  );
  if (lastRows.length && (postedAt - lastRows[0].posted_at) < 10) {
    return { tooSoon: true };
  }

  let id = generateCourseId();
  for (let i = 0; i < 5; i++) {
    const { rows } = await pool.query("SELECT 1 FROM courses WHERE id=$1", [id]);
    if (!rows.length) break;
    id = generateCourseId();
  }

  // このコースが何番目の投稿になるか（累計コース数+1）を求め、500の倍数ならred=1
  const { rows: countRows } = await pool.query("SELECT COUNT(*) FROM courses");
  const courseNumber = parseInt(countRows[0].count, 10) + 1;
  const red = courseNumber % 500 === 0 ? 1 : 0;

  await pool.query(
    `INSERT INTO courses (id, title, author, username, stage_data, posted_at, ip_address, red)
     VALUES ($1, $2, $3, $4, $5, $6, $7, $8)`,
    [id, title, author, username, stageData, postedAt, ipAddress || null, red]
  );
  return { id };
}

// ─────────────────────────────────────────────
// コース取得
// ─────────────────────────────────────────────
async function getCourseById(id) {
  const { rows } = await pool.query("SELECT * FROM courses WHERE id=$1", [id]);
  return rows[0] || null;
}

// ─────────────────────────────────────────────
// ランキング・検索
// ─────────────────────────────────────────────
const INFO_COLS = `id, title, author, like_count, play_count, attempt_count, clear_count, posted_at, red`;

async function getRandomCourses(limit) {
  const { rows } = await pool.query(
    `SELECT ${INFO_COLS} FROM courses ORDER BY RANDOM() LIMIT $1`, [limit]
  );
  return rows;
}

// 職人ランキング・バトルランキングに載せない職人名（管理ページで設定。コースランキングには載る）。col はSQL内の職人名の列
const notExcluded = col => `NOT EXISTS (SELECT 1 FROM ranking_excluded_makers x WHERE x.name = ${col})`;

// ─────────────────────────────────────────────
// おすすめコースの申請
// ─────────────────────────────────────────────
const APPLICATION_STATUSES = ["pending", "reviewing", "approved", "rejected"];
const APPLICATION_COMMENT_MAX = 500;
const APPLICATION_TITLE_MAX   = 50;
const APPLICATION_REVIEW_COMMENT_MAX = 1000;
const APPLICATION_STAGE_MAX   = parseInt(process.env.APPLY_MAX_STAGE_LENGTH || "1000000", 10);
const COURSE_ID_PATTERN = /^[a-z0-9]{3}-[a-z0-9]{3}-[a-z0-9]{3}$/;

function jstDayStartSec() {
  const jstNow = new Date(Date.now() + 9 * 60 * 60 * 1000);
  return Math.floor((Date.UTC(jstNow.getUTCFullYear(), jstNow.getUTCMonth(), jstNow.getUTCDate()) - 9 * 60 * 60 * 1000) / 1000);
}

/** 職人名とパスワードを確認する。成功したら { username }（職人登録したユーザー名）を返す。失敗・BAN中は { error } */
async function checkMakerLogin(author, password) {
  if (!(await verifyMakerPassword(author, password))) return { error: "bad_credentials" };
  const { rows } = await pool.query("SELECT username FROM maker_accounts WHERE author=$1 AND status='confirmed'", [author]);
  if (rows.length && await isUserBanned(rows[0].username)) return { error: "banned" };
  return { username: rows[0] ? rows[0].username : "" };
}

/**
 * 申請する。input はコースID（xxx-xxx-xxx）またはセーブデータ。
 * 戻り値: { ok: true, id } / { error: コード }
 *   コード: daily_limit / invalid_input / title_required / course_not_found / not_author /
 *           already_recommended / duplicate / duplicate_rejected
 */
async function submitCourseApplication(author, input, title, comment) {
  input = String(input || "").replace(/\s+/g, "");
  title = String(title || "").trim();
  comment = String(comment || "").trim();
  if (!input || input.length > APPLICATION_STAGE_MAX) return { error: "invalid_input" };
  if (comment.length > APPLICATION_COMMENT_MAX) return { error: "invalid_input" };

  const client = await pool.connect();
  try {
    await client.query("BEGIN");
    await client.query("SELECT pg_advisory_xact_lock(hashtext($1))", ["course_application:" + author]);

    const { rows: today } = await client.query(
      "SELECT 1 FROM course_applications WHERE author=$1 AND created_at >= $2 LIMIT 1", [author, jstDayStartSec()]
    );
    if (today.length) { await client.query("ROLLBACK"); return { error: "daily_limit" }; }

    // コースIDなら、サーバーのコースを探す。セーブデータなら、同じデータのコースがサーバーにあるか探す
    let course = null;
    const idLike = input.toLowerCase();
    if (COURSE_ID_PATTERN.test(idLike)) {
      const { rows } = await client.query("SELECT id, title, author, stage_data FROM courses WHERE id=$1", [idLike]);
      if (!rows.length) { await client.query("ROLLBACK"); return { error: "course_not_found" }; }
      course = rows[0];
    } else {
      const { rows } = await client.query("SELECT id, title, author, stage_data FROM courses WHERE stage_data=$1 LIMIT 1", [input]);
      course = rows[0] || null;
    }
    if (course && course.author !== author) { await client.query("ROLLBACK"); return { error: "not_author" }; }

    let stageData, courseTitle;
    if (course) {
      stageData = course.stage_data; courseTitle = course.title;
      const { rows: rec } = await client.query("SELECT 1 FROM recommended_courses WHERE course_id=$1", [course.id]);
      if (rec.length) { await client.query("ROLLBACK"); return { error: "already_recommended" }; }
    } else {
      if (!title || title.length > APPLICATION_TITLE_MAX) { await client.query("ROLLBACK"); return { error: "title_required" }; }
      stageData = input; courseTitle = title;
    }

    const hash = crypto.createHash("sha256").update(stageData).digest("hex");
    const { rows: dup } = await client.query("SELECT status FROM course_applications WHERE data_hash=$1", [hash]);
    if (dup.length) {
      await client.query("ROLLBACK");
      return { error: dup[0].status === "rejected" ? "duplicate_rejected" : "duplicate" };
    }

    const { rows } = await client.query(
      `INSERT INTO course_applications (author, course_id, title, comment, stage_data, data_hash, created_at)
       VALUES ($1,$2,$3,$4,$5,$6,$7) RETURNING id`,
      [author, course ? course.id : null, courseTitle, comment, stageData, hash, Math.floor(Date.now() / 1000)]
    );
    await client.query("COMMIT");
    return { ok: true, id: rows[0].id };
  } catch (e) {
    await client.query("ROLLBACK").catch(() => {});
    throw e;
  } finally {
    client.release();
  }
}

/** 職人自身の申請一覧（新しい順）。審査コメントは審査が終わったものだけ返す */
async function listApplicationsByAuthor(author) {
  const { rows } = await pool.query(
    `SELECT id, course_id, title, comment, status, review_comment, created_at, reviewed_at
     FROM course_applications WHERE author=$1 ORDER BY created_at DESC, id DESC LIMIT 200`, [author]
  );
  const finished = s => s === "approved" || s === "rejected";
  return rows.map(r => ({
    id: r.id, courseId: r.course_id, title: r.title, comment: r.comment, status: r.status,
    reviewComment: finished(r.status) ? r.review_comment : "",
    createdAt: parseInt(r.created_at, 10), reviewedAt: r.reviewed_at === null ? null : parseInt(r.reviewed_at, 10),
  }));
}

async function hasAppliedToday(author) {
  const { rows } = await pool.query("SELECT 1 FROM course_applications WHERE author=$1 AND created_at >= $2 LIMIT 1", [author, jstDayStartSec()]);
  return rows.length > 0;
}

/** 管理ページ用の一覧（セーブデータは含めない）。status を指定すると絞り込む */
async function listCourseApplications(status = null) {
  const { rows } = await pool.query(
    `SELECT id, author, course_id, title, comment, status, review_comment, created_at, reviewed_at,
            recommended_added, LENGTH(stage_data) AS data_length
     FROM course_applications
     WHERE ($1::text IS NULL OR status = $1)
     ORDER BY created_at DESC, id DESC LIMIT 300`, [status]
  );
  return rows.map(r => ({
    id: r.id, author: r.author, courseId: r.course_id, title: r.title, comment: r.comment, status: r.status,
    reviewComment: r.review_comment, createdAt: parseInt(r.created_at, 10),
    reviewedAt: r.reviewed_at === null ? null : parseInt(r.reviewed_at, 10),
    recommendedAdded: r.recommended_added, dataLength: parseInt(r.data_length, 10),
  }));
}

async function getApplicationStageData(id) {
  const { rows } = await pool.query("SELECT stage_data FROM course_applications WHERE id=$1", [id]);
  return rows.length ? rows[0].stage_data : null;
}

/**
 * 審査状況とコメントを更新する。承認になったら、コースをおすすめに追加する
 * （サーバーにまだないコースは、申請した職人のコースとして投稿してから追加する）。
 * 承認から別の状態に戻したら、承認で追加したおすすめを外す。
 * 戻り値: { ok: true, courseId } / { error: "not_found" | "invalid" }
 */
async function reviewCourseApplication(id, status, reviewComment) {
  if (!APPLICATION_STATUSES.includes(status)) return { error: "invalid" };
  reviewComment = String(reviewComment || "").trim();
  if (reviewComment.length > APPLICATION_REVIEW_COMMENT_MAX) return { error: "invalid" };

  const client = await pool.connect();
  try {
    await client.query("BEGIN");
    const { rows } = await client.query("SELECT * FROM course_applications WHERE id=$1 FOR UPDATE", [id]);
    if (!rows.length) { await client.query("ROLLBACK"); return { error: "not_found" }; }
    const app = rows[0];
    let courseId = app.course_id;
    let added = app.recommended_added;

    if (status === "approved" && !added) {
      // 申請のコースが今もサーバーにあるか → なければ同じデータのコース → それもなければ投稿する
      let course = null;
      if (courseId) course = (await client.query("SELECT id FROM courses WHERE id=$1", [courseId])).rows[0] || null;
      if (!course) course = (await client.query("SELECT id FROM courses WHERE stage_data=$1 LIMIT 1", [app.stage_data])).rows[0] || null;
      if (!course) {
        const acc = (await client.query("SELECT username FROM maker_accounts WHERE author=$1 AND status='confirmed'", [app.author])).rows[0];
        let newId = generateCourseId();
        for (let i = 0; i < 5; i++) {
          if (!(await client.query("SELECT 1 FROM courses WHERE id=$1", [newId])).rows.length) break;
          newId = generateCourseId();
        }
        await client.query(
          `INSERT INTO courses (id, title, author, username, stage_data, posted_at, red) VALUES ($1,$2,$3,$4,$5,$6,0)`,
          [newId, app.title, app.author, acc ? acc.username : "", app.stage_data, minutesSince2000()]
        );
        course = { id: newId };
      }
      courseId = course.id;
      const ins = await client.query("INSERT INTO recommended_courses (course_id) VALUES ($1) ON CONFLICT DO NOTHING", [courseId]);
      added = ins.rowCount > 0; // すでにおすすめだったコースは、取り消しのときに外さない
    } else if (status !== "approved" && added) {
      await client.query("DELETE FROM recommended_courses WHERE course_id=$1", [courseId]);
      added = false;
    }

    const finished = status === "approved" || status === "rejected";
    await client.query(
      `UPDATE course_applications SET status=$2, review_comment=$3, course_id=$4, recommended_added=$5, reviewed_at=$6 WHERE id=$1`,
      [id, status, reviewComment, courseId, added, finished ? Math.floor(Date.now() / 1000) : null]
    );
    await client.query("COMMIT");
    return { ok: true, courseId };
  } catch (e) {
    await client.query("ROLLBACK").catch(() => {});
    throw e;
  } finally {
    client.release();
  }
}

async function getRankingExcludedMakers() {
  const { rows } = await pool.query("SELECT name FROM ranking_excluded_makers ORDER BY added_at, name");
  return rows.map(r => r.name);
}
async function addRankingExcludedMaker(name) {
  const { rowCount } = await pool.query("INSERT INTO ranking_excluded_makers (name) VALUES ($1) ON CONFLICT (name) DO NOTHING", [name]);
  return rowCount > 0;
}
async function removeRankingExcludedMaker(name) {
  const { rowCount } = await pool.query("DELETE FROM ranking_excluded_makers WHERE name = $1", [name]);
  return rowCount > 0;
}

async function getWeeklyRanking(limit) {
  const since = Math.floor(Date.now() / 1000) - 7 * 24 * 60 * 60;
  const { rows } = await pool.query(
    `SELECT c.id, c.title, c.author, c.like_count, c.play_count,
            c.attempt_count, c.clear_count, c.posted_at, c.red,
            COUNT(l.id) AS weekly_count
     FROM courses c
     LEFT JOIN likes l ON l.course_id = c.id AND l.created_at >= $1
     GROUP BY c.id
     ORDER BY weekly_count DESC, c.like_count DESC, c.play_count DESC
     LIMIT $2`,
    [since, limit]
  );
  return rows.map(r => ({ ...r, like_count: parseInt(r.weekly_count), total_like_count: parseInt(r.like_count) }));
}

async function getAllTimeRanking(limit) {
  const { rows } = await pool.query(
    `SELECT ${INFO_COLS} FROM courses ORDER BY like_count DESC, play_count DESC LIMIT $1`, [limit]
  );
  return rows;
}

async function searchByCourseId(courseId) {
  const { rows } = await pool.query(
    `SELECT ${INFO_COLS} FROM courses WHERE id=$1`, [courseId]
  );
  return rows;
}

async function searchByAuthor(author, limit) {
  const { rows } = await pool.query(
    `SELECT ${INFO_COLS} FROM courses WHERE author=$1 ORDER BY posted_at DESC LIMIT $2`,
    [author, limit]
  );
  return rows;
}

async function getNewArrivalCourses(limit) {
  const { rows } = await pool.query(
    `SELECT ${INFO_COLS} FROM courses ORDER BY posted_at DESC LIMIT $1`, [limit]
  );
  return rows;
}

// CMD=3: 運営おすすめコース（おすすめに追加した日時が新しい順）
async function getRecommendedCourses(limit) {
  const { rows } = await pool.query(
    `SELECT c.id, c.title, c.author, c.like_count, c.play_count,
            c.attempt_count, c.clear_count, c.posted_at, c.red
     FROM recommended_courses r
     JOIN courses c ON c.id = r.course_id
     ORDER BY r.added_at ASC
     LIMIT $1`,
    [limit]
  );
  return rows;
}

// ─────────────────────────────────────────────
// 職人（メーカー）ランキング・情報
// ─────────────────────────────────────────────

// 職人ポイント計算のパラメータ
const MAKER_POINT_LIKE_WEIGHT = 65;
const MAKER_POINT_PLAY_WEIGHT = 6.5;
const MAKER_POINT_EXPONENT    = 0.3;

/**
 * 職人ポイント計算（全期間）
 * (総いいね数 × 65 + 総プレイ数 × 6.5) / (投稿数 + 1)^0.3
 */
function calcMakerPointAllTime(totalLikes, totalPlays, courseCount) {
  if (courseCount === 0) return 0;
  const base  = totalLikes * MAKER_POINT_LIKE_WEIGHT + totalPlays * MAKER_POINT_PLAY_WEIGHT;
  const bonus = Math.pow(courseCount + 1, MAKER_POINT_EXPONENT);
  return base / bonus;
}

/**
 * 職人ポイント計算（週間）
 * (週間いいね数 × 65 + 週間投稿コースのプレイ数合計 × 6.5) ÷ (週間投稿数 + 1)^0.3
 * ただし全期間ポイントを超えない
 */
function calcMakerPointWeekly(weeklyLikes, weeklyPlays, weeklyCourseCount, allTimePoint) {
  if (weeklyCourseCount === 0) return 0;
  const base  = weeklyLikes * MAKER_POINT_LIKE_WEIGHT + weeklyPlays * MAKER_POINT_PLAY_WEIGHT;
  const bonus = Math.pow(weeklyCourseCount + 1, MAKER_POINT_EXPONENT);
  const raw = base / bonus;
  return Math.min(raw, allTimePoint);
}

// CMD=16: 職人ランキング（週間）
// パフォーマンス改善: N+1クエリを排除し、official_makersを1回だけ取得してSetで判定する
async function getMakerRankingWeek(limit) {
  const since = Math.floor(Date.now() / 1000) - 7 * 24 * 60 * 60;
  const sinceMinutes = minutesSince2000() - 7 * 24 * 60;

  const [allTimeResult, weeklyLikeResult, weeklyCourseResult, officialResult] = await Promise.all([
    pool.query(
      `SELECT author,
              COALESCE(SUM(like_count), 0) AS total_likes,
              COALESCE(SUM(play_count), 0) AS total_plays,
              COUNT(*)                     AS total_courses,
              MAX(posted_at)               AS latest_posted_at
       FROM courses
       GROUP BY author`
    ),
    pool.query(
      `SELECT c.author, COUNT(l.id) AS weekly_likes
       FROM courses c
       JOIN likes l ON l.course_id = c.id AND l.created_at >= $1
       WHERE ${notExcluded("c.author")}
       GROUP BY c.author`,
      [since]
    ),
    pool.query(
      `SELECT author, COUNT(*) AS weekly_courses, COALESCE(SUM(play_count), 0) AS weekly_plays
       FROM courses
       WHERE posted_at >= $1 AND ${notExcluded("courses.author")}
       GROUP BY author`,
      [sinceMinutes]
    ),
    pool.query(`SELECT name FROM official_makers`),
  ]);

  const officialSet = new Set(officialResult.rows.map(r => r.name));
  const allTimeMap = new Map();
  const latestMap  = new Map();
  for (const r of allTimeResult.rows) {
    const point = calcMakerPointAllTime(
      parseInt(r.total_likes, 10), parseInt(r.total_plays, 10), parseInt(r.total_courses, 10)
    );
    allTimeMap.set(r.author, point);
    latestMap.set(r.author, parseInt(r.latest_posted_at, 10));
  }
  const weeklyLikeMap   = new Map(weeklyLikeResult.rows.map(r => [r.author, parseInt(r.weekly_likes, 10)]));
  const weeklyCourseMap = new Map(weeklyCourseResult.rows.map(r => [r.author, parseInt(r.weekly_courses, 10)]));
  const weeklyPlayMap   = new Map(weeklyCourseResult.rows.map(r => [r.author, parseInt(r.weekly_plays, 10)]));

  const authors = new Set([...weeklyLikeMap.keys(), ...weeklyCourseMap.keys()]);

  const results = [];
  for (const author of authors) {
    const weeklyLikes = weeklyLikeMap.get(author) || 0;
    const weeklyCourses = weeklyCourseMap.get(author) || 0;
    const weeklyPlays = weeklyPlayMap.get(author) || 0;
    const allTimePoint = allTimeMap.get(author) || 0;
    const effectiveWeeklyCourses = weeklyCourses > 0 ? weeklyCourses : (weeklyLikes > 0 ? 1 : 0);
    const point = calcMakerPointWeekly(weeklyLikes, weeklyPlays, effectiveWeeklyCourses, allTimePoint);
    if (point <= 0) continue;

    results.push({
      author,
      point,
      latest_posted_at: latestMap.get(author) || 0,
      is_official: officialSet.has(author),
    });
  }

  results.sort((a, b) => b.point - a.point);
  return results.slice(0, limit);
}

// CMD=17: 職人ランキング（累計）
// パフォーマンス改善: official_makersを1回だけ取得してSetで判定する（N+1クエリ排除）
async function getMakerRankingAllTime(limit) {
  const [courseResult, officialResult] = await Promise.all([
    pool.query(
      `SELECT author,
              COALESCE(SUM(like_count), 0) AS like_count,
              COALESCE(SUM(play_count), 0) AS play_count,
              COUNT(*)                     AS course_count,
              MAX(posted_at)                AS latest_posted_at
       FROM courses
       WHERE ${notExcluded("courses.author")}
       GROUP BY author`
    ),
    pool.query(`SELECT name FROM official_makers`),
  ]);

  const officialSet = new Set(officialResult.rows.map(r => r.name));

  const results = courseResult.rows.map(r => {
    const totalLikes  = parseInt(r.like_count, 10);
    const totalPlays  = parseInt(r.play_count, 10);
    const courseCount = parseInt(r.course_count, 10);
    const point = calcMakerPointAllTime(totalLikes, totalPlays, courseCount);
    return {
      author: r.author,
      point,
      latest_posted_at: parseInt(r.latest_posted_at, 10),
      is_official: officialSet.has(r.author),
    };
  });

  results.sort((a, b) => b.point - a.point);
  return results.slice(0, limit);
}

// CMD=18: 職人情報（author指定）
// 送信するのは 職人ポイント(全期間) + 総いいね数 + 総プレイ数 + 全体順位 + 週間順位 + 公式フラグ
// コース投稿実績がなくても、職人登録(maker_accounts)されていれば0実績として情報を返す
async function getMakerInfo(author) {
  const [courseAggResult, officialRow, registeredRow] = await Promise.all([
    pool.query(
      `SELECT author,
              COALESCE(SUM(like_count), 0) AS total_likes,
              COALESCE(SUM(play_count), 0) AS total_plays,
              COUNT(*)                     AS total_courses,
              MAX(posted_at)               AS latest_posted_at
       FROM courses
       WHERE author = $1
       GROUP BY author`,
      [author]
    ),
    pool.query(`SELECT 1 FROM official_makers WHERE name=$1`, [author]),
    pool.query(
      `SELECT 1 FROM maker_accounts WHERE author=$1 AND status='confirmed' LIMIT 1`,
      [author]
    ),
  ]);

  const hasCourses = courseAggResult.rows.length > 0;
  const isRegistered = registeredRow.rows.length > 0;

  // コース投稿実績がなく、職人登録もされていない場合のみnullを返す
  if (!hasCourses && !isRegistered) return null;

  const r = hasCourses ? courseAggResult.rows[0] : null;
  const totalLikes   = r ? parseInt(r.total_likes, 10) : 0;
  const totalPlays   = r ? parseInt(r.total_plays, 10) : 0;
  const totalCourses = r ? parseInt(r.total_courses, 10) : 0;
  const latestPostedAt = r ? parseInt(r.latest_posted_at, 10) : 0;
  const allTimePoint = calcMakerPointAllTime(totalLikes, totalPlays, totalCourses);

  const allTimeRanking = await getMakerRankingAllTime(Number.MAX_SAFE_INTEGER);
  const allTimeIdx = allTimeRanking.findIndex(x => x.author === author);
  const allTimeRank = allTimeIdx >= 0 ? allTimeIdx + 1 : allTimeRanking.length + 1;

  const weeklyRanking = await getMakerRankingWeek(Number.MAX_SAFE_INTEGER);
  const weeklyIdx = weeklyRanking.findIndex(x => x.author === author);
  const weeklyRank = weeklyIdx >= 0 ? weeklyIdx + 1 : weeklyRanking.length + 1;

  return {
    author,
    maker_point: Math.round(allTimePoint),
    total_likes: totalLikes,
    total_plays: totalPlays,
    total_courses: totalCourses,
    all_time_rank: allTimeRank,
    weekly_rank: weeklyRank,
    is_official: !!officialRow.rows.length,
    latest_posted_at: latestPostedAt,
  };
}

// CMD=19: 公式職人一覧（ソートなし・登録順、CMD=16,17と同じフィールド構成）
async function getOfficialMakers(limit) {
  const { rows } = await pool.query(
    `SELECT om.name                              AS author,
            COALESCE(SUM(c.like_count), 0)        AS like_count,
            COALESCE(SUM(c.play_count), 0)        AS play_count,
            COUNT(c.id)                           AS course_count,
            COALESCE(MAX(c.posted_at), 0)         AS latest_posted_at
     FROM official_makers om
     LEFT JOIN courses c ON c.author = om.name
     GROUP BY om.name, om.added_at
     ORDER BY om.added_at ASC
     LIMIT $1`,
    [limit]
  );
  return rows.map(r => {
    const totalLikes  = parseInt(r.like_count, 10);
    const totalPlays  = parseInt(r.play_count, 10);
    const courseCount = parseInt(r.course_count, 10);
    const point = calcMakerPointAllTime(totalLikes, totalPlays, courseCount);
    return {
      author: r.author,
      point,
      latest_posted_at: parseInt(r.latest_posted_at, 10),
      is_official: true,
    };
  });
}

// CMD=91: 公式お知らせ（最新1件）
async function getLatestAnnouncement() {
  const { rows } = await pool.query(
    "SELECT title, body, created_at FROM announcements ORDER BY created_at DESC LIMIT 1"
  );
  return rows[0] || null;
}

// ─────────────────────────────────────────────
// 職人名アカウント（なりすまし対策: author名にパスワードを紐付ける）
// ─────────────────────────────────────────────

const CUTOFF_POSTED_AT = (() => {
  const epoch2000 = Date.UTC(2000, 0, 1, 0, 0, 0);
  const cutoffUtcMs = Date.UTC(2026, 7, 13, 0, 0, 0) - 9 * 60 * 60 * 1000;
  return Math.floor((cutoffUtcMs - epoch2000) / 60000);
})();

async function isAuthorConfirmed(author) {
  const { rows } = await pool.query(
    "SELECT 1 FROM maker_accounts WHERE author=$1 AND status='confirmed'", [author]
  );
  return rows.length > 0;
}

async function isAuthorUsedBeforeCutoff(author) {
  const { rows } = await pool.query(
    "SELECT 1 FROM courses WHERE author=$1 AND posted_at < $2 LIMIT 1",
    [author, CUTOFF_POSTED_AT]
  );
  return rows.length > 0;
}

async function hasUsernameUsedAuthorBeforeCutoff(author, username) {
  const { rows } = await pool.query(
    "SELECT 1 FROM courses WHERE author=$1 AND username=$2 AND posted_at < $3 LIMIT 1",
    [author, username, CUTOFF_POSTED_AT]
  );
  return rows.length > 0;
}

async function getMakerStatus(author) {
  const { rows } = await pool.query(
    `SELECT status FROM maker_accounts WHERE author=$1
     ORDER BY (status='confirmed') DESC, created_at DESC LIMIT 1`,
    [author]
  );
  return rows[0]?.status || null;
}

async function registerMakerConfirmed(author, username, password) {
  const passwordHash = await bcrypt.hash(password, 10);
  await pool.query(
    "INSERT INTO maker_accounts (author, username, password_hash, status) VALUES ($1,$2,$3,'confirmed')",
    [author, username, passwordHash]
  );
  await pool.query(
    "DELETE FROM maker_accounts WHERE author=$1 AND status='pending'", [author]
  );
}

async function registerMakerPending(author, username, password) {
  const passwordHash = await bcrypt.hash(password, 10);
  await pool.query(
    "INSERT INTO maker_accounts (author, username, password_hash, status) VALUES ($1,$2,$3,'pending')",
    [author, username, passwordHash]
  );
}

async function verifyMakerPassword(author, password) {
  const { rows } = await pool.query(
    "SELECT password_hash FROM maker_accounts WHERE author=$1 AND status='confirmed' AND password_locked_at IS NULL", [author]
  );
  if (!rows.length) return false;
  return bcrypt.compare(password, rows[0].password_hash);
}

async function hasRegisteredToday(username) {
  const now = new Date();
  const jstNow = new Date(now.getTime() + 9 * 60 * 60 * 1000);
  const y = jstNow.getUTCFullYear(), mo = jstNow.getUTCMonth(), d = jstNow.getUTCDate();
  const startOfDayJstMs = Date.UTC(y, mo, d, 0, 0, 0) - 9 * 60 * 60 * 1000;
  const startOfDaySec = Math.floor(startOfDayJstMs / 1000);
  const { rows } = await pool.query(
    "SELECT 1 FROM maker_accounts WHERE username=$1 AND created_at >= $2 LIMIT 1",
    [username, startOfDaySec]
  );
  return rows.length > 0;
}

// 同じユーザー名で職人登録できる数の上限（直近 MAKER_REGISTER_WINDOW_DAYS 日間。仮登録・本登録の両方を数える）
const MAKER_REGISTER_LIMIT       = 5;
const MAKER_REGISTER_WINDOW_DAYS = 30;

/** 直近30日間に、このユーザー名で職人登録（仮登録・本登録）された数 */
async function countRecentMakerRegistrations(username) {
  const since = Math.floor(Date.now() / 1000) - MAKER_REGISTER_WINDOW_DAYS * 24 * 60 * 60;
  const { rows } = await pool.query(
    "SELECT COUNT(*) AS cnt FROM maker_accounts WHERE username = $1 AND created_at >= $2",
    [username, since]
  );
  return parseInt(rows[0].cnt, 10);
}

/** 上限に達していて、これ以上このユーザー名で職人登録できないか */
async function hasReachedMakerRegisterLimit(username) {
  return (await countRecentMakerRegistrations(username)) >= MAKER_REGISTER_LIMIT;
}

async function listPendingMakers() {
  const { rows } = await pool.query(
    "SELECT id, author, username, created_at FROM maker_accounts WHERE status='pending' ORDER BY created_at ASC"
  );
  const enriched = await Promise.all(rows.map(async r => {
    const { rows: courseRows } = await pool.query(
      "SELECT title FROM courses WHERE author=$1 AND username=$2 ORDER BY posted_at DESC LIMIT 1",
      [r.author, r.username]
    );
    return {
      ...r,
      hasPosted: courseRows.length > 0,
      latestTitle: courseRows.length > 0 ? courseRows[0].title : null,
    };
  }));
  return enriched;
}

async function approvePendingMaker(id) {
  const { rows } = await pool.query(
    "SELECT author FROM maker_accounts WHERE id=$1 AND status='pending'", [id]
  );
  if (!rows.length) return false;
  const author = rows[0].author;
  try {
    await pool.query("UPDATE maker_accounts SET status='confirmed' WHERE id=$1", [id]);
  } catch (e) {
    return false;
  }
  await pool.query(
    "DELETE FROM maker_accounts WHERE author=$1 AND status='pending' AND id<>$2", [author, id]
  );
  return true;
}

async function rejectPendingMaker(id) {
  const { rowCount } = await pool.query(
    "DELETE FROM maker_accounts WHERE id=$1 AND status='pending'", [id]
  );
  return rowCount > 0;
}

// ─────────────────────────────────────────────
// 統計更新
// ─────────────────────────────────────────────
// excludeUsername を渡すと、そのユーザー名が投稿したコース（courses.username が一致）には加算しない。
// （自作コースを自分で遊んだぶんをカウントしないため。判定は1回のUPDATEで行う）
async function incrementPlay(courseId, excludeUsername = null) {
  await pool.query(
    "UPDATE courses SET play_count=play_count+1 WHERE id=$1 AND ($2::text IS NULL OR username <> $2::text)",
    [courseId, excludeUsername]
  );
}

// プレイ回数を n 回ぶん増やす（オンライン対戦: 参加人数ぶん）
async function incrementPlayBy(courseId, n) {
  if (!Number.isInteger(n) || n < 1) return;
  await pool.query("UPDATE courses SET play_count = play_count + $2 WHERE id = $1", [courseId, n]);
}

async function incrementAttempt(courseId, excludeUsername = null) {
  await pool.query(
    "UPDATE courses SET attempt_count=attempt_count+1 WHERE id=$1 AND ($2::text IS NULL OR username <> $2::text)",
    [courseId, excludeUsername]
  );
}

async function incrementClear(courseId, excludeUsername = null) {
  await pool.query(
    "UPDATE courses SET clear_count=clear_count+1 WHERE id=$1 AND ($2::text IS NULL OR username <> $2::text)",
    [courseId, excludeUsername]
  );
}

const LIKES_MAX = 50000;

async function addLike(username, courseId) {
  const { rows } = await pool.query(
    "SELECT 1 FROM likes WHERE username=$1 AND course_id=$2", [username, courseId]
  );
  if (rows.length) return { alreadyLiked: true };

  const now = Math.floor(Date.now() / 1000);
  await pool.query(
    "INSERT INTO likes (username, course_id, created_at) VALUES ($1,$2,$3)",
    [username, courseId, now]
  );
  await pool.query(
    "UPDATE courses SET like_count=like_count+1 WHERE id=$1", [courseId]
  );

  const { rows: countRows } = await pool.query("SELECT COUNT(*) FROM likes");
  const count = parseInt(countRows[0].count, 10);
  if (count > LIKES_MAX) {
    const excess = count - LIKES_MAX;
    await pool.query(
      `DELETE FROM likes WHERE id IN (
         SELECT id FROM likes ORDER BY id ASC LIMIT $1
       )`, [excess]
    );
    console.log(`🗑️ 古いいいねを ${excess} 件削除しました`);
  }

  return { alreadyLiked: false };
}

async function deleteOldLikes() {
  const cutoff = Math.floor(Date.now() / 1000) - 7 * 24 * 60 * 60;
  const { rowCount } = await pool.query(
    "DELETE FROM likes WHERE created_at < $1", [cutoff]
  );
  if (rowCount > 0) console.log(`🗑️ 古いいいねを ${rowCount} 件削除しました`);
}

async function countRecentLikesForAuthor(username, author, sinceTimestamp) {
  const { rows } = await pool.query(
    `SELECT COUNT(*) FROM likes l
     JOIN courses c ON c.id = l.course_id
     WHERE l.username = $1 AND c.author = $2 AND l.created_at >= $3`,
    [username, author, sinceTimestamp]
  );
  return parseInt(rows[0].count, 10);
}

async function resetWeeklyLikes() {
  await deleteOldLikes();
}

// ─────────────────────────────────────────────
// 不正いいね検知・自動修復
// ─────────────────────────────────────────────

const LIKE_FRAUD_BURST_GAP_SECONDS       = 300;  // この秒数以内の間隔で連続していれば同じ"塊(バースト)"とみなす
const LIKE_FRAUD_MIN_BURST_SIZE          = 12;    // 通常、1つの塊がこの件数以上なら不正とみなす
const LIKE_FRAUD_SUSPICIOUS_MIN_SIZE     = 6;    // 使い捨てユーザー名比率が高い場合、この件数まで閾値を下げる
const LIKE_FRAUD_DISPOSABLE_RATIO_THRESHOLD = 0.7; // 塊の中でこの割合以上が「使い捨てユーザー名」なら閾値緩和の対象にする
const LIKE_FRAUD_LOOKBACK_HOURS          = 6;    // 直近何時間分のいいねを対象に検査するか
const LIKE_FRAUD_REPEAT_WINDOW_DAYS      = 30;   // 常習犯判定に使う「過去何日以内の検知件数」

// 常習犯エスカレーション設定（今回が何回目の検知かによって、重大判定の基準と対応を厳しくする）
// priorCount: このコース作者が過去LIKE_FRAUD_REPEAT_WINDOW_DAYS日以内に検知された回数
const LIKE_FRAUD_ESCALATION_LEVELS = [
  { minPriorCount: 0, extremeSize: 50, banDays: 7,  alwaysBan: false }, // 1回目
  { minPriorCount: 1, extremeSize: 20, banDays: 14, alwaysBan: false }, // 2回目
  { minPriorCount: 2, extremeSize: 10, banDays: 30, alwaysBan: true  }, // 3回目以降: 小規模でも即BAN
];

function getEscalationLevel(priorCount) {
  let level = LIKE_FRAUD_ESCALATION_LEVELS[0];
  for (const l of LIKE_FRAUD_ESCALATION_LEVELS) {
    if (priorCount >= l.minPriorCount) level = l;
  }
  return level;
}

/** 過去LIKE_FRAUD_REPEAT_WINDOW_DAYS日以内に、その職人が検知された回数を取得する */
async function countRecentFraudIncidents(author) {
  const since = Math.floor(Date.now() / 1000) - LIKE_FRAUD_REPEAT_WINDOW_DAYS * 24 * 60 * 60;
  const { rows } = await pool.query(
    "SELECT COUNT(*) FROM like_fraud_incidents WHERE author=$1 AND detected_at >= $2 AND action IN ('trim','reset_and_ban')",
    [author, since]
  );
  return parseInt(rows[0].count, 10);
}

/**
 * 塊(cluster)内のユーザー名のうち、「そのいいね以外に一度も他のいいね履歴がない」
 * ＝使い捨てユーザー名とみなせる割合を計算する
 */
async function calcDisposableUsernameRatio(cluster) {
  const usernames = [...new Set(cluster.map(r => r.username))];
  const ids = cluster.map(r => r.id);
  if (!usernames.length) return 0;

  const { rows } = await pool.query(
    `SELECT username, COUNT(*) AS other_count
     FROM likes
     WHERE username = ANY($1::text[]) AND id <> ALL($2::int[])
     GROUP BY username`,
    [usernames, ids]
  );
  const hasOtherHistory = new Set(rows.filter(r => parseInt(r.other_count, 10) > 0).map(r => r.username));
  const disposableCount = usernames.filter(u => !hasOtherHistory.has(u)).length;
  return disposableCount / usernames.length;
}

/**
 * 「同じコースに、短時間で・複数の異なるユーザー名から・連続していいねが押される」パターン
 * （＝ユーザー名を変えながらの自作自演いいね連打）を検知し、自動で修復する。
 *
 * - 検知した不正いいねの塊はlikesテーブルから削除し、courses.like_countも実態に合わせて補正する。
 * - 塊のサイズが基準（常習度に応じて変動）以上という重大な規模だった場合は、
 *   該当コースのいいね数を実カウントにリセットし、投稿者(職人)のチャットログインを一定期間停止する。
 * - 塊が使い捨てユーザー名ばかりで構成されている場合、通常より小さい塊でも不正と判定する。
 * - 過去に何度も検知されている職人（常習犯）ほど、判定基準を厳しくする。
 */
async function detectAndCleanSuspiciousLikes() {
  const since = Math.floor(Date.now() / 1000) - LIKE_FRAUD_LOOKBACK_HOURS * 3600;
  const { rows } = await pool.query(
    `SELECT id, username, course_id, created_at FROM likes
     WHERE created_at >= $1 AND NOT protected
     ORDER BY course_id, created_at ASC`,
    [since]
  );

  // コースごとにグループ化する
  const byCourse = new Map();
  for (const r of rows) {
    if (!byCourse.has(r.course_id)) byCourse.set(r.course_id, []);
    byCourse.get(r.course_id).push(r);
  }

  // 時系列順に並んだいいねを、間隔がLIKE_FRAUD_BURST_GAP_SECONDS以内なら同じ塊としてまとめる
  const candidateClusters = [];
  for (const [courseId, likeRows] of byCourse) {
    let clusterStart = 0;
    for (let i = 1; i <= likeRows.length; i++) {
      const prev = likeRows[i - 1];
      const cur = likeRows[i];
      const isBoundary = !cur || (cur.created_at - prev.created_at) > LIKE_FRAUD_BURST_GAP_SECONDS;
      if (isBoundary) {
        const cluster = likeRows.slice(clusterStart, i);
        if (cluster.length >= LIKE_FRAUD_SUSPICIOUS_MIN_SIZE) {
          candidateClusters.push({ courseId, cluster });
        }
        clusterStart = i;
      }
    }
  }

  // ② 使い捨てユーザー名比率をもとに、不正とみなす塊を確定する
  const incidents = [];
  for (const { courseId, cluster } of candidateClusters) {
    const size = cluster.length;
    if (size >= LIKE_FRAUD_MIN_BURST_SIZE) {
      // 通常の基準を満たしていれば、比率を見るまでもなく不正
      incidents.push({ courseId, cluster, disposableRatio: null });
      continue;
    }
    // 通常基準未満(3〜5件)は、使い捨てユーザー名の比率が高い場合のみ不正とみなす
    const disposableRatio = await calcDisposableUsernameRatio(cluster);
    if (disposableRatio >= LIKE_FRAUD_DISPOSABLE_RATIO_THRESHOLD) {
      incidents.push({ courseId, cluster, disposableRatio });
    }
  }

  const results = [];
  for (const { courseId, cluster, disposableRatio } of incidents) {
    const ids = cluster.map(r => r.id);
    const size = ids.length;

    const { rows: courseRows } = await pool.query(
      "SELECT author FROM courses WHERE id=$1", [courseId]
    );
    if (!courseRows.length) continue; // 既に削除済みのコースなどはスキップ
    const author = courseRows[0].author;

    // ③ 常習犯エスカレーション: 過去の検知回数から今回の判定基準を決める
    const priorCount = await countRecentFraudIncidents(author);
    const escalation = getEscalationLevel(priorCount);
    const isExtreme = size >= escalation.extremeSize || escalation.alwaysBan;

    // 不正と判定したいいねを削除する
    const backupIds = (await backupLikes(pool, ids, "burst")).map(b => b.id);
    await pool.query("DELETE FROM likes WHERE id = ANY($1::int[])", [ids]);

    // ②のため未計算だった場合（通常基準で確定した塊）も、記録用に比率を算出しておく
    const finalDisposableRatio = disposableRatio !== null ? disposableRatio : await calcDisposableUsernameRatio(cluster);

    if (isExtreme) {
      // 重大な不正: いいね数を実カウントにリセットし、職人のチャットログインを停止する
      const { rows: countRows } = await pool.query(
        "SELECT COUNT(*) FROM likes WHERE course_id=$1", [courseId]
      );
      const actualCount = parseInt(countRows[0].count, 10);
      await pool.query("UPDATE courses SET like_count=$1 WHERE id=$2", [actualCount, courseId]);

      // チャット機能は終了したため、以前はここでチャットBANも行っていたが、その処理は撤去した。
      // ban_days・action="reset_and_ban" は、エスカレーション判定（通算検知回数での重さの決定）の記録として引き続き使う。
      const banDays = escalation.banDays;

      const { rows: incRows } = await pool.query(
        `INSERT INTO like_fraud_incidents
           (course_id, author, removed_count, action, disposable_ratio, prior_incident_count, ban_days)
         VALUES ($1, $2, $3, $4, $5, $6, $7)
         RETURNING id`,
        [courseId, author, size, "reset_and_ban", finalDisposableRatio, priorCount, banDays]
      );
      await linkBackupsToIncident(incRows[0].id, backupIds);
      results.push({ courseId, author, removedCount: size, action: "reset_and_ban", priorCount, banDays });
    } else {
      // 通常の不正: 不正分だけ差し引く
      await pool.query(
        "UPDATE courses SET like_count = GREATEST(like_count - $1, 0) WHERE id=$2",
        [size, courseId]
      );
      const { rows: incRows } = await pool.query(
        `INSERT INTO like_fraud_incidents
           (course_id, author, removed_count, action, disposable_ratio, prior_incident_count)
         VALUES ($1, $2, $3, $4, $5, $6)
         RETURNING id`,
        [courseId, author, size, "trim", finalDisposableRatio, priorCount]
      );
      await linkBackupsToIncident(incRows[0].id, backupIds);
      results.push({ courseId, author, removedCount: size, action: "trim", priorCount, banDays: null });
    }
  }

  return results;
}

/** 不正いいね検知の履歴一覧（管理ページ表示用） */
async function listLikeFraudIncidents(limit = 100) {
  const { rows } = await pool.query(
    `SELECT i.id, i.course_id, i.author, i.removed_count, i.action, i.disposable_ratio, i.prior_incident_count, i.ban_days, i.detected_at,
            (SELECT COUNT(*) FROM deleted_likes d WHERE d.incident_id = i.id)                  AS backup_count,
            (SELECT COUNT(*) FROM deleted_likes d WHERE d.incident_id = i.id AND d.restored)   AS restored_count,
            (SELECT COUNT(*) FROM deleted_like_counts s WHERE s.incident_id = i.id)            AS base_backup_count,
            (SELECT COUNT(*) FROM deleted_like_counts s WHERE s.incident_id = i.id AND s.restored) AS base_restored_count
     FROM like_fraud_incidents i ORDER BY i.detected_at DESC LIMIT $1`,
    [limit]
  );
  return rows;
}

// ─────────────────────────────────────────────
// 通知
// ─────────────────────────────────────────────
async function upsertNotification(username, cmd) {
  await pool.query(
    `INSERT INTO notifications (username, cmd) VALUES ($1, $2)
     ON CONFLICT (username) DO UPDATE SET cmd = EXCLUDED.cmd`,
    [username, cmd]
  );
}

async function getAndDeleteNotification(username) {
  const { rows } = await pool.query(
    "DELETE FROM notifications WHERE username=$1 RETURNING cmd", [username]
  );
  return rows[0] || null;
}

// ─────────────────────────────────────────────
// BAN
// ─────────────────────────────────────────────
async function banUser(username, expiresAt) {
  await pool.query(
    `INSERT INTO bans (username, expires_at) VALUES ($1, $2)
     ON CONFLICT (username) DO UPDATE SET expires_at = EXCLUDED.expires_at`,
    [username, expiresAt]
  );
  const { rows: ipRows } = await pool.query(
    "SELECT DISTINCT ip_address FROM courses WHERE username=$1 AND ip_address IS NOT NULL",
    [username]
  );
  for (const { ip_address } of ipRows) {
    await pool.query(
      `INSERT INTO bans (username, expires_at) VALUES ($1, $2)
       ON CONFLICT (username) DO UPDATE SET expires_at = EXCLUDED.expires_at`,
      [ip_address, expiresAt]
    );
  }
}

async function isUserBanned(username, ipAddress = null) {
  const now = Math.floor(Date.now() / 1000);
  const { rows } = await pool.query(
    "SELECT 1 FROM bans WHERE username=$1 AND expires_at > $2", [username, now]
  );
  if (rows.length > 0) return true;
  if (ipAddress) {
    const { rows: ipRows } = await pool.query(
      "SELECT 1 FROM bans WHERE username=$1 AND expires_at > $2", [ipAddress, now]
    );
    if (ipRows.length > 0) return true;
  }
  return false;
}

async function deleteCourse(courseId) {
  const { rows } = await pool.query(
    "DELETE FROM courses WHERE id=$1 RETURNING username", [courseId]
  );
  return rows[0] || null;
}

async function getStats() {
  const weekAgo = minutesSince2000() - 10080;
  const { rows } = await pool.query(`
    SELECT
      COUNT(*)                                          AS total_courses,
      COALESCE(SUM(play_count), 0)                      AS total_plays,
      COALESCE(SUM(like_count), 0)                      AS total_likes,
      COALESCE(SUM(clear_count), 0)                     AS total_clears,
      COALESCE(SUM(attempt_count), 0)                   AS total_attempts,
      COUNT(*) FILTER (WHERE posted_at >= $1)           AS weekly_courses
    FROM courses
  `, [weekAgo]);
  return rows[0];
}

/**
 * coursesテーブルのデータサイズ（バイト数）。テーブル本体とTOAST（長いstage_dataの保存領域）を含み、インデックスは含まない
 * （psqlの \dt+ のSizeと同じ）。半角数字は1文字=1バイトなので、そのまま「半角数字の文字数」として使える。
 */
async function getCoursesTableSize() {
  const { rows } = await pool.query("SELECT pg_table_size('courses') AS bytes");
  return parseInt(rows[0].bytes, 10);
}

// ─────────────────────────────────────────────
// 職人チャット
// ─────────────────────────────────────────────

// 保存形式: 先頭1バイトをフラグとして使う
//   0x00 = 無圧縮（以降がUTF-8のテキストそのもの）
//   0x01 = gzip圧縮（以降がgzipデータ）
// 短いメッセージはgzipのヘッダー/フッターの固定コストで逆に肥大化するため、
// 圧縮した方が実際に小さくなる場合だけgzipを使う。
const RAW_FLAG  = Buffer.from([0x00]);
const GZIP_FLAG = Buffer.from([0x01]);

function compressText(text) {
  const raw = Buffer.from(text, "utf8");
  const gzipped = zlib.gzipSync(raw);
  if (gzipped.length + GZIP_FLAG.length < raw.length + RAW_FLAG.length) {
    return Buffer.concat([GZIP_FLAG, gzipped]);
  }
  return Buffer.concat([RAW_FLAG, raw]);
}

function decompressText(buf) {
  // 後方互換: 以前のバージョンはフラグなしで常にgzip保存していたため、
  // gzipのマジックナンバー(0x1f 0x8b)で始まる場合はフラグなしの旧形式とみなす
  if (buf.length >= 2 && buf[0] === 0x1f && buf[1] === 0x8b) {
    return zlib.gunzipSync(buf).toString("utf8");
  }
  const flag = buf[0];
  const body = buf.subarray(1);
  if (flag === GZIP_FLAG[0]) {
    return zlib.gunzipSync(body).toString("utf8");
  }
  return body.toString("utf8");
}

// ─────────────────────────────────────────────
// 営業日（6:00〜翌1:00）ごとの訪問ユーザー記録
// ─────────────────────────────────────────────

function pad2(n) { return String(n).padStart(2, "0"); }
function jstDateToString(y, m, d) { return `${y}-${pad2(m + 1)}-${pad2(d)}`; }

/**
 * 現在時刻(JST)がどの営業日(6:00〜翌1:00)に属するかを返す。
 * 1:00〜5:59の間は営業日と営業日の間の「空白時間」のため null を返す（記録対象外）。
 */
function getBusinessDayForRecording() {
  const jst = new Date(Date.now() + 9 * 60 * 60 * 1000);
  const hour = jst.getUTCHours();
  const y = jst.getUTCFullYear(), m = jst.getUTCMonth(), d = jst.getUTCDate();

  if (hour >= 6) {
    // 今日の6:00に始まった営業日
    return jstDateToString(y, m, d);
  }
  if (hour < 1) {
    // 昨日の6:00に始まり、今日の1:00まで続いている営業日
    const yesterday = new Date(Date.UTC(y, m, d - 1));
    return jstDateToString(yesterday.getUTCFullYear(), yesterday.getUTCMonth(), yesterday.getUTCDate());
  }
  return null; // 1:00〜5:59: どの営業日にも属さない
}

/** 表示用: 現在が空白時間(1:00〜5:59)なら、直前に終わった営業日を返す */
function getBusinessDayForDisplay() {
  const recording = getBusinessDayForRecording();
  if (recording) return recording;
  const jst = new Date(Date.now() + 9 * 60 * 60 * 1000);
  const y = jst.getUTCFullYear(), m = jst.getUTCMonth(), d = jst.getUTCDate();
  const yesterday = new Date(Date.UTC(y, m, d - 1));
  return jstDateToString(yesterday.getUTCFullYear(), yesterday.getUTCMonth(), yesterday.getUTCDate());
}

/** その営業日に訪れたユーザーとしてusernameを記録する（同じ営業日内の重複は無視される） */
async function recordDailyActiveUser(username, businessDay) {
  await pool.query(
    `INSERT INTO daily_active_users (username, business_day) VALUES ($1, $2)
     ON CONFLICT (username, business_day) DO NOTHING`,
    [username, businessDay]
  );
}

/** 指定した営業日に訪れたユーザーの人数（重複なし）を取得する */
async function countDailyActiveUsers(businessDay) {
  const { rows } = await pool.query(
    "SELECT COUNT(*) FROM daily_active_users WHERE business_day=$1", [businessDay]
  );
  return parseInt(rows[0].count, 10);
}

/** 古い営業日の記録を削除する（DB容量対策） */
async function cleanupOldDailyActiveUsers(retentionDays = 30) {
  const cutoff = Math.floor(Date.now() / 1000) - retentionDays * 24 * 60 * 60;
  const { rowCount } = await pool.query(
    "DELETE FROM daily_active_users WHERE first_seen_at < $1", [cutoff]
  );
  if (rowCount > 0) console.log(`🗑️ 古い訪問ユーザー記録を ${rowCount} 件削除しました`);
}

// ─────────────────────────────────────────────
// 使用不可CMD（管理ページで設定）
// リクエストごとにDBを叩かないよう、短時間キャッシュする
// ─────────────────────────────────────────────
const DISABLED_CMD_CACHE_MS = 5000;
let disabledCmdCache = { set: new Set(), loadedAt: 0 };

async function getDisabledCmdSet() {
  const now = Date.now();
  if (now - disabledCmdCache.loadedAt < DISABLED_CMD_CACHE_MS) return disabledCmdCache.set;
  try {
    const { rows } = await pool.query("SELECT cmd FROM disabled_cmds");
    disabledCmdCache = { set: new Set(rows.map(r => r.cmd)), loadedAt: now };
  } catch (e) {
    // DB障害時は直前のキャッシュで動かし続ける（全CMDが止まるのを防ぐ）
    console.error("使用不可CMD取得失敗:", e.message);
  }
  return disabledCmdCache.set;
}

async function isCmdDisabled(cmd) {
  return (await getDisabledCmdSet()).has(cmd);
}

async function listDisabledCmds() {
  const { rows } = await pool.query("SELECT cmd FROM disabled_cmds ORDER BY cmd ASC");
  return rows.map(r => r.cmd);
}

async function addDisabledCmd(cmd) {
  await pool.query(
    "INSERT INTO disabled_cmds (cmd) VALUES ($1) ON CONFLICT (cmd) DO NOTHING", [cmd]
  );
  disabledCmdCache.loadedAt = 0; // 即時反映
}

async function removeDisabledCmd(cmd) {
  const { rowCount } = await pool.query("DELETE FROM disabled_cmds WHERE cmd=$1", [cmd]);
  disabledCmdCache.loadedAt = 0;
  return rowCount > 0;
}

// ─────────────────────────────────────────────
// メンテナンス用 特別ユーザー名
// 使用不可CMDがあっても、このユーザー名からのリクエストは全CMD使用可能にする。
// 10文字の英小文字+数字（クライアントのalphabetエンコードが小文字のみ対応のため）。
// 常に最大1つ。再発行すると前のものは上書きされて無効になる。
// ─────────────────────────────────────────────
const BYPASS_USERNAME_LENGTH = 10;
const BYPASS_USERNAME_CHARS  = "abcdefghijklmnopqrstuvwxyz0123456789";
const BYPASS_CACHE_MS = 5000;
let bypassCache = { info: null, loadedAt: 0 };

function generateBypassUsername() {
  let s = "";
  for (let i = 0; i < BYPASS_USERNAME_LENGTH; i++) {
    s += BYPASS_USERNAME_CHARS[crypto.randomInt(BYPASS_USERNAME_CHARS.length)];
  }
  return s;
}

/** 現在の特別ユーザー名情報 { username, issued_at } を返す（なければ null）。5秒キャッシュ。 */
async function getBypassInfo() {
  const now = Date.now();
  if (now - bypassCache.loadedAt < BYPASS_CACHE_MS) return bypassCache.info;
  try {
    const { rows } = await pool.query("SELECT username, issued_at FROM bypass_username WHERE id=1");
    bypassCache = {
      info: rows[0] ? { username: rows[0].username, issued_at: parseInt(rows[0].issued_at, 10) } : null,
      loadedAt: now,
    };
  } catch (e) {
    // DB障害時は直前のキャッシュで動かし続ける
    console.error("特別ユーザー名取得失敗:", e.message);
  }
  return bypassCache.info;
}

async function getBypassUsername() {
  const info = await getBypassInfo();
  return info ? info.username : null;
}

/** 特別ユーザー名を発行（再発行）する。前のユーザー名は上書きされて使えなくなる。 */
async function issueBypassUsername() {
  const username = generateBypassUsername();
  const { rows } = await pool.query(
    `INSERT INTO bypass_username (id, username, issued_at)
     VALUES (1, $1, EXTRACT(EPOCH FROM NOW())::BIGINT)
     ON CONFLICT (id) DO UPDATE SET username = EXCLUDED.username, issued_at = EXCLUDED.issued_at
     RETURNING username, issued_at`,
    [username]
  );
  bypassCache = { info: null, loadedAt: 0 }; // 即時反映
  return { username: rows[0].username, issued_at: parseInt(rows[0].issued_at, 10) };
}

/** 特別ユーザー名を削除する（メンテナンス終了時など） */
async function clearBypassUsername() {
  const { rowCount } = await pool.query("DELETE FROM bypass_username WHERE id=1");
  bypassCache = { info: null, loadedAt: 0 };
  return rowCount > 0;
}

// ─────────────────────────────────────────────
// 使い捨てユーザーが多いコースの一覧（管理ページ表示用）
// 「使い捨てユーザー」= likesテーブル内で、いいね履歴がそのコースへの1件だけのusername
// （不正いいね検知のcalcDisposableUsernameRatioと同じ定義）。
// ※likesテーブルは7日より古いものが削除されるため、集計対象は直近約7日分。
// ─────────────────────────────────────────────
async function listCoursesByDisposableLikers(limit = 50) {
  const { rows } = await pool.query(
    `WITH user_counts AS (
       SELECT username, COUNT(*) AS cnt FROM likes GROUP BY username
     )
     SELECT l.course_id,
            c.title,
            c.author,
            c.like_count,
            COUNT(*)                                  AS likes_in_table,
            COUNT(*) FILTER (WHERE uc.cnt = 1)        AS disposable_count
     FROM likes l
     JOIN user_counts uc ON uc.username = l.username
     JOIN courses c      ON c.id = l.course_id
     GROUP BY l.course_id, c.title, c.author, c.like_count
     HAVING COUNT(*) FILTER (WHERE uc.cnt = 1) > 0
     ORDER BY disposable_count DESC, likes_in_table DESC
     LIMIT $1`,
    [limit]
  );
  return rows.map(r => {
    const likesInTable = parseInt(r.likes_in_table, 10);
    const disposable   = parseInt(r.disposable_count, 10);
    return {
      course_id: r.course_id,
      title: r.title,
      author: r.author,
      like_count: r.like_count,
      likes_in_table: likesInTable,
      disposable_count: disposable,
      disposable_ratio: likesInTable > 0 ? disposable / likesInTable : 0,
    };
  });
}

// ─────────────────────────────────────────────
// 職人ごとの「いいねしているユーザー名」集計（管理ページ表示用）
// 同じユーザーが同じ職人の複数コースにいいねしていても、その職人に対しては1人とカウントする。
// ※likesテーブルは約7日分しか保持されないため、集計対象は直近約7日分。
// ─────────────────────────────────────────────

/**
 * 職人ごとに、いいねしたユーザー名の人数(重複なし)を集計する。人数の多い順。
 * total_pairs は「職人×ユーザー名」の組み合わせ総数（=各職人のuser_countの合計）。
 */
async function listAuthorLikerSummary(limit = 50) {
  const { rows } = await pool.query(
    `SELECT c.author,
            COUNT(DISTINCT l.username)  AS user_count,
            COUNT(DISTINCT l.course_id) AS course_count,
            COUNT(*)                    AS like_count
     FROM likes l
     JOIN courses c ON c.id = l.course_id
     GROUP BY c.author
     ORDER BY user_count DESC, like_count DESC
     LIMIT $1`,
    [limit]
  );
  const { rows: totalRows } = await pool.query(
    `SELECT COUNT(*) AS total_pairs FROM (
       SELECT DISTINCT c.author, l.username
       FROM likes l JOIN courses c ON c.id = l.course_id
     ) t`
  );
  return {
    authors: rows.map(r => ({
      author: r.author,
      user_count: parseInt(r.user_count, 10),
      course_count: parseInt(r.course_count, 10),
      like_count: parseInt(r.like_count, 10),
    })),
    total_pairs: parseInt(totalRows[0].total_pairs, 10),
  };
}

/**
 * 指定した職人のコースにいいねしているユーザー名の一覧（いいねしたコース数の多い順）。
 * 各ユーザー名について以下も返す:
 *  - is_disposable: 使い捨てユーザー名か（likesテーブル全体でいいね履歴が1件だけ）
 *  - posted_authors: そのユーザー名でコースを投稿している場合に使っている職人名（なければ空配列）
 *    ※現在DBに残っているコースのみが対象（削除済みコースの履歴は残らない）
 */
async function listLikersForAuthor(author, limit = 500) {
  const { rows } = await pool.query(
    `WITH likers AS (
       SELECT l.username,
              COUNT(DISTINCT l.course_id) AS course_count,
              MAX(l.created_at)           AS last_liked_at
       FROM likes l
       JOIN courses c ON c.id = l.course_id
       WHERE c.author = $1
       GROUP BY l.username
       ORDER BY course_count DESC, last_liked_at DESC
       LIMIT $2
     )
     SELECT k.username, k.course_count, k.last_liked_at,
            (SELECT COUNT(*) FROM likes x WHERE x.username = k.username) AS total_likes,
            (SELECT COALESCE(array_agg(DISTINCT c2.author ORDER BY c2.author), '{}')
               FROM username_author_links c2 WHERE c2.username = k.username)            AS posted_authors,
            (SELECT COALESCE(array_agg(DISTINCT cu.author ORDER BY cu.author), '{}')
               FROM username_author_links cu
               JOIN username_author_links cv ON cv.author = cu.author AND cv.username <> cu.username
               JOIN username_author_links co ON co.username = cv.username AND co.author = $1
              WHERE cu.username = k.username AND cu.author <> $1)             AS linked_via
     FROM likers k
     ORDER BY k.course_count DESC, k.last_liked_at DESC`,
    [author, limit]
  );
  return rows.map(r => ({
    username: r.username,
    course_count: parseInt(r.course_count, 10),
    last_liked_at: parseInt(r.last_liked_at, 10),
    total_likes: parseInt(r.total_likes, 10),
    is_disposable: parseInt(r.total_likes, 10) === 1,
    posted_authors: r.posted_authors || [],
    // 持ち主と共通で投稿している職人名（関連ユーザー判定の根拠）
    linked_via: r.linked_via || [],
    linked_to_owner: (r.linked_via || []).length >= AUTO_LINK_MIN_SHARED_AUTHORS,
  }));
}

// ※「投稿履歴」「共通の職人名」は、コースの投稿記録に加えて、パスワードログインの記録(maker_login_records)からも判定する
//   （view: username_author_links）
// 「関連ユーザー」判定: いいねしたユーザー名Uが、その職人Aの持ち主（Aの名前でコースを投稿したユーザー名V、U以外）と
// 「共通の職人名B（A以外）」で投稿していれば、UはAの持ち主と同一人物・グループの可能性が高いとみなす。
// 共通の職人名が何個以上あれば関連とみなすか（1なら共通の職人名が1つでもあれば関連）
const AUTO_LINK_MIN_SHARED_AUTHORS = 1;

/**
 * 指定した職人のコースについた「不正分」のいいねを手動で削除する（管理ページ用）。
 * 削除対象:
 *   ① その職人名で投稿したことがあるユーザー名からのいいね（自作自演）
 *   ② どの職人名でも投稿履歴がない（coursesに一度も現れない）ユーザー名からのいいね
 *   ③ 関連ユーザー: その職人名の持ち主と、共通の職人名で投稿しているユーザー名からのいいね
 * 削除したぶん、該当コースの courses.like_count も同じ件数だけ減らす（0未満にはしない）。
 * dryRun=true のときは件数だけ返し、何も削除しない。
 * onlyUsername を渡すと、そのユーザー名のいいねだけを対象にする（ユーザー名ごとの削除）。
 *   その場合も、そのユーザー名が上の①②のどちらにも当てはまらなければ何も削除されない（removed_count=0）。
 * ※対象はlikesテーブルに残っているいいね（約7日分）のみ。
 * ※投稿履歴は現在DBに残っているコースから判定する（削除済みコースの履歴は残らない）。
 */
async function purgeSuspiciousLikesForAuthor(author, dryRun = false, onlyUsername = null, includeNoHistory = true, options = {}) {
  // options.source を指定したとき（自動削除）だけ、削除前にバックアップを取る。skipProtected=true なら復元済みいいねは対象外
  const { source = null, skipProtected = false } = options;
  const client = await pool.connect();
  try {
    await client.query("BEGIN");
    const { rows } = await client.query(
      `SELECT l.id, l.course_id, l.username,
              EXISTS (SELECT 1 FROM username_author_links o WHERE o.author = $1 AND o.username = l.username) AS posted_as_author,
              NOT EXISTS (SELECT 1 FROM username_author_links p WHERE p.username = l.username)               AS no_post_history,
              (SELECT COUNT(DISTINCT cu.author)
                 FROM username_author_links cu
                 JOIN username_author_links cv ON cv.author = cu.author AND cv.username <> cu.username
                 JOIN username_author_links co ON co.username = cv.username AND co.author = $1
                WHERE cu.username = l.username AND cu.author <> $1) >= $3::int AS linked_to_owner
       FROM likes l
       JOIN courses c ON c.id = l.course_id
       WHERE c.author = $1
         AND ($2::text IS NULL OR l.username = $2::text)
         AND (NOT $4::boolean OR NOT l.protected)`,
      [author, onlyUsername, AUTO_LINK_MIN_SHARED_AUTHORS, skipProtected]
    );
    // includeNoHistory=false のときは、②（投稿履歴のないユーザー名）を削除対象にしない（自動削除用）
    const targets = rows.filter(r => r.posted_as_author || r.linked_to_owner || (includeNoHistory && r.no_post_history));

    const stats = {
      author,
      username: onlyUsername,
      dry_run: dryRun,
      total_likes: rows.length,                                              // この職人のコースについているいいね(likesテーブル内)
      removed_count: targets.length,                                         // 削除対象(削除した)件数
      posted_as_author_count: targets.filter(r => r.posted_as_author).length, // ①の件数
      linked_count: targets.filter(r => !r.posted_as_author && r.linked_to_owner).length, // ③の件数
      no_history_count: targets.filter(r => !r.posted_as_author && !r.linked_to_owner).length, // ②の件数
      user_count: new Set(targets.map(r => r.username)).size,
      course_count: new Set(targets.map(r => r.course_id)).size,
    };

    let backupIds = [];
    if (!dryRun && targets.length > 0) {
      if (source) backupIds = (await backupLikes(client, targets.map(r => r.id), source)).map(b => b.id);
      await client.query("DELETE FROM likes WHERE id = ANY($1::int[])", [targets.map(r => r.id)]);

      const perCourse = new Map();
      for (const t of targets) perCourse.set(t.course_id, (perCourse.get(t.course_id) || 0) + 1);
      await client.query(
        `UPDATE courses c
         SET like_count = GREATEST(c.like_count - d.n, 0)
         FROM (SELECT unnest($1::text[]) AS id, unnest($2::int[]) AS n) d
         WHERE c.id = d.id`,
        [[...perCourse.keys()], [...perCourse.values()]]
      );
    }

    stats.backup_ids = backupIds;
    await client.query("COMMIT");
    return stats;
  } catch (e) {
    await client.query("ROLLBACK").catch(() => {});
    throw e;
  } finally {
    client.release();
  }
}

// ─────────────────────────────────────────────
// 不正分いいねの自動削除（職人単位）
// 「不正判定ユーザー名」（①その職人名で投稿履歴のあるユーザー名、③その職人名の持ち主と共通の職人名で投稿している関連ユーザー名）の
// いいねについて、以下のどちらかを満たした職人を不正と判定し、
// 管理ページの「この職人の不正分いいねを削除」と同じ処理（①②とも削除）を自動実行する。
// ※不正の判定には、投稿履歴のないユーザー名の数・いいね数は一切使わない。
//   ① 不正判定ユーザー名が、いいねしたユーザーの中に3つ以上いる
//   ② 不正判定ユーザー名からの、いいね総数(likesテーブル内)が4を超えている（5件以上）
// 削除が行われたら like_fraud_incidents（管理ページの検知履歴）に記録する。
// さらに、その職人が全期間で何回検知されたか（今回を含む。action が auto_purge / auto_purge_reset / auto_purge_lock の履歴の件数）に応じて措置を取る。
//   ・3回以上: 全コースのいいね数・プレイ数を0にリセット（likesテーブルの該当いいねも削除）→ action = auto_purge_reset
//       ただし、この仕様に切り替えた時点（auto_purge_policy.started_at）より前に、すでに3回以上検知されていた職人は、このリセットを行わない
//   ・5回以上: 職人のパスワードをリセット（誰も知らない値に置き換え）してログインできなくする → action = auto_purge_lock
// ─────────────────────────────────────────────
const AUTO_PURGE_POSTED_USERNAME_THRESHOLD = 3;  // ①の閾値（以上）
const AUTO_PURGE_TOTAL_LIKES_THRESHOLD     = 4;  // ②の閾値（超えたら）
const AUTO_PURGE_RESET_COUNT               = 3;  // 全期間でこの回数以上検知されたら、いいね・プレイ数をリセット
const AUTO_PURGE_LOCK_COUNT                = 5;  // 全期間でこの回数以上検知されたら、パスワードをリセットしてログイン不可にする
const AUTO_PURGE_ACTION        = "auto_purge";        // 履歴のaction: 不正分の削除のみ
const AUTO_PURGE_RESET_ACTION  = "auto_purge_reset";  // 履歴のaction: 削除＋いいね/プレイ数リセット
const AUTO_PURGE_LOCK_ACTION   = "auto_purge_lock";   // 履歴のaction: 削除＋パスワードリセット（ログイン不可）
const AUTO_PURGE_ACTIONS       = [AUTO_PURGE_ACTION, AUTO_PURGE_RESET_ACTION, AUTO_PURGE_LOCK_ACTION];
const AUTO_PURGE_COURSE_LABEL  = "(職人単位)";         // 履歴のcourse_id（職人単位の処理のため）

/** 全期間で、その職人に自動削除（不正分いいね自動削除）が検知された回数 */
async function countAutoPurgeIncidents(author) {
  const { rows } = await pool.query(
    "SELECT COUNT(*) AS cnt FROM like_fraud_incidents WHERE author = $1 AND action = ANY($2::text[])",
    [author, AUTO_PURGE_ACTIONS]
  );
  return parseInt(rows[0].cnt, 10);
}

/** この仕様に切り替える前に、すでにAUTO_PURGE_RESET_COUNT回以上検知されていた職人か（いいね・プレイ数のリセットを行わない） */
async function isAutoPurgeResetExempt(author) {
  const { rows } = await pool.query(
    `SELECT COUNT(*) AS cnt FROM like_fraud_incidents
     WHERE author = $1 AND action = ANY($2::text[])
       AND detected_at < (SELECT started_at FROM auto_purge_policy WHERE id = 1)`,
    [author, AUTO_PURGE_ACTIONS]
  );
  return parseInt(rows[0].cnt, 10) >= AUTO_PURGE_RESET_COUNT;
}

/** その職人の全コースの like_count / play_count を0にし、likesテーブルの該当いいねも削除する */
async function resetAuthorLikesAndPlays(author) {
  const client = await pool.connect();
  try {
    await client.query("BEGIN");
    const { rowCount: likesDeleted } = await client.query(
      "DELETE FROM likes WHERE course_id IN (SELECT id FROM courses WHERE author = $1)", [author]
    );
    const { rowCount: coursesReset } = await client.query(
      "UPDATE courses SET like_count = 0, play_count = 0 WHERE author = $1", [author]
    );
    await client.query("COMMIT");
    return { likesDeleted, coursesReset };
  } catch (e) {
    await client.query("ROLLBACK").catch(() => {});
    throw e;
  } finally {
    client.release();
  }
}

/**
 * 職人のパスワードを、誰も知らない値に置き換えてログインできなくする（本登録の職人名は残るので、他の人が使うこともできない）。
 * 対戦用の認証(battle_auth)も取り消す。すでにロック済み・本登録がない場合は false。
 */
async function lockMakerPassword(author) {
  const hash = await bcrypt.hash(crypto.randomBytes(32).toString("hex"), 10);
  const { rowCount } = await pool.query(
    `UPDATE maker_accounts SET password_hash = $2, password_locked_at = $3
     WHERE author = $1 AND status = 'confirmed' AND password_locked_at IS NULL`,
    [author, hash, Math.floor(Date.now() / 1000)]
  );
  if (rowCount > 0) await pool.query("DELETE FROM battle_auth WHERE author = $1", [author]);
  return rowCount > 0;
}

async function isMakerLocked(author) {
  const { rows } = await pool.query("SELECT 1 FROM maker_accounts WHERE author = $1 AND password_locked_at IS NOT NULL LIMIT 1", [author]);
  return rows.length > 0;
}

async function autoPurgeSuspiciousLikes() {
  const { rows } = await pool.query(
    `WITH l2 AS (
       SELECT c.author, l.username,
              EXISTS (
                SELECT 1 FROM username_author_links o
                WHERE o.author = c.author AND o.username = l.username
              ) AS posted_as_author,
              (SELECT COUNT(DISTINCT cu.author)
                 FROM username_author_links cu
                 JOIN username_author_links cv ON cv.author = cu.author AND cv.username <> cu.username
                 JOIN username_author_links co ON co.username = cv.username AND co.author = c.author
                WHERE cu.username = l.username AND cu.author <> c.author) >= $3::int AS linked_to_owner
       FROM likes l
       JOIN courses c ON c.id = l.course_id
       WHERE NOT l.protected
     )
     SELECT author,
            COUNT(*) FILTER (WHERE posted_as_author OR linked_to_owner)                 AS suspicious_like_count,
            COUNT(DISTINCT username) FILTER (WHERE posted_as_author OR linked_to_owner) AS suspicious_username_count,
            COUNT(DISTINCT username) FILTER (WHERE posted_as_author)                    AS posted_username_count,
            COUNT(DISTINCT username) FILTER (WHERE linked_to_owner AND NOT posted_as_author) AS linked_username_count
     FROM l2
     GROUP BY author
     HAVING COUNT(*) FILTER (WHERE posted_as_author OR linked_to_owner) > $1
         OR COUNT(DISTINCT username) FILTER (WHERE posted_as_author OR linked_to_owner) >= $2`,
    [AUTO_PURGE_TOTAL_LIKES_THRESHOLD, AUTO_PURGE_POSTED_USERNAME_THRESHOLD, AUTO_LINK_MIN_SHARED_AUTHORS]
  );

  const results = [];
  for (const r of rows) {
    try {
      const priorCount = await countAutoPurgeIncidents(r.author);
      // 不正と判定した後の削除は、手動ボタンと同じ（①投稿履歴ありユーザー名 と ②投稿履歴なしユーザー名 の両方）
      const stats = await purgeSuspiciousLikesForAuthor(r.author, false, null, true, { source: AUTO_PURGE_ACTION, skipProtected: true });
      if (stats.removed_count <= 0) continue;

      // 検知履歴に保存する
      const { rows: ins } = await pool.query(
        `INSERT INTO like_fraud_incidents
           (course_id, author, removed_count, action, disposable_ratio, prior_incident_count)
         VALUES ($1, $2, $3, $4, NULL, $5)
         RETURNING id`,
        [AUTO_PURGE_COURSE_LABEL, r.author, stats.removed_count, AUTO_PURGE_ACTION, priorCount]
      );
      const incidentId = ins[0].id;
      await linkBackupsToIncident(incidentId, stats.backup_ids); // 復元できるよう、削除したいいねを履歴に紐付ける

      // 全期間の検知回数（今回を含む）に応じた措置
      //   3回以上: いいね・プレイ数のリセット（切り替え前に3回以上検知済みの職人は行わない） / 5回以上: パスワードをリセットしてログイン不可
      let escalation = null;
      const total = priorCount + 1;
      if (total >= AUTO_PURGE_RESET_COUNT) {
        const exempt = await isAutoPurgeResetExempt(r.author);
        const reset = exempt ? null : await resetAuthorLikesAndPlays(r.author);
        const locked = total >= AUTO_PURGE_LOCK_COUNT ? await lockMakerPassword(r.author) : false;
        if (reset || locked) {
          escalation = { reset, locked, exempt };
          await pool.query(
            "UPDATE like_fraud_incidents SET action = $1 WHERE id = $2",
            [locked ? AUTO_PURGE_LOCK_ACTION : AUTO_PURGE_RESET_ACTION, incidentId]
          );
        } else if (exempt) {
          escalation = { reset: null, locked: false, exempt: true };
        }
      }

      results.push({
        author: r.author,
        removedCount: stats.removed_count,
        postedAsAuthorCount: stats.posted_as_author_count,
        noHistoryCount: stats.no_history_count,
        linkedCount: stats.linked_count,
        postedUsernameCount: parseInt(r.posted_username_count, 10),
        linkedUsernameCount: parseInt(r.linked_username_count, 10),
        suspiciousUsernameCount: parseInt(r.suspicious_username_count, 10),
        suspiciousLikeCount: parseInt(r.suspicious_like_count, 10),
        incidentCount: priorCount + 1,
        escalated: !!escalation && (!!escalation.reset || escalation.locked),
        escalation,
      });
    } catch (e) {
      console.error(`不正分いいね自動削除失敗 (author=${r.author}):`, e.message);
    }
  }
  return results;
}

// ─────────────────────────────────────────────
// 重複いいねの自動削除
// 同じコースに、「共通の職人名で投稿しているユーザー名」が2つ以上いいねしている場合
// （同一人物・グループが複数のユーザー名で同じコースにいいねしているとみなす）、
// そのコースについた該当ユーザー名のいいねを削除し、courses.like_count も同じ件数だけ減らす。
// 片方のユーザー名しかいいねしていないコースのいいねは削除しない。
// ─────────────────────────────────────────────
const AUTO_DUP_MIN_SHARED_AUTHORS = 1;              // 共通の職人名が何個以上あれば同一人物とみなすか
const AUTO_DUP_ACTION             = "auto_dup_like"; // 検知履歴のaction
const AUTO_DUP_COURSE_LABEL       = "(重複いいね)";   // 検知履歴のcourse_id（職人単位の記録のため）

/**
 * 重複いいねを削除する。onlyAuthor を渡すとその職人のコースだけを対象にする。
 * dryRun=true のときは件数だけ返し、何も削除しない。
 * 戻り値: { dry_run, removed_count, authors: [{ author, removed_count, course_count, user_count }] }
 */
async function purgeDuplicateLikes(dryRun = false, onlyAuthor = null) {
  const client = await pool.connect();
  try {
    await client.query("BEGIN");
    const { rows } = await client.query(
      `SELECT l1.id, l1.course_id, l1.username, c.author
       FROM likes l1
       JOIN courses c ON c.id = l1.course_id
       WHERE ($2::text IS NULL OR c.author = $2::text)
         AND NOT l1.protected
         AND EXISTS (
           SELECT 1 FROM likes l2
           WHERE l2.course_id = l1.course_id
             AND l2.username <> l1.username
             AND NOT l2.protected
             AND (SELECT COUNT(DISTINCT p1.author)
                    FROM username_author_links p1
                    JOIN username_author_links p2 ON p2.author = p1.author
                   WHERE p1.username = l1.username AND p2.username = l2.username) >= $1::int
         )`,
      [AUTO_DUP_MIN_SHARED_AUTHORS, onlyAuthor]
    );

    const byAuthor = new Map();
    for (const r of rows) {
      if (!byAuthor.has(r.author)) byAuthor.set(r.author, { author: r.author, removed_count: 0, courses: new Set(), users: new Set(), backup_ids: [] });
      const a = byAuthor.get(r.author);
      a.removed_count++;
      a.courses.add(r.course_id);
      a.users.add(r.username);
    }

    if (!dryRun && rows.length > 0) {
      const backups = await backupLikes(client, rows.map(r => r.id), AUTO_DUP_ACTION);
      for (const b of backups) { const a = byAuthor.get(b.author); if (a) a.backup_ids.push(b.id); }
      await client.query("DELETE FROM likes WHERE id = ANY($1::int[])", [rows.map(r => r.id)]);
      const perCourse = new Map();
      for (const r of rows) perCourse.set(r.course_id, (perCourse.get(r.course_id) || 0) + 1);
      await client.query(
        `UPDATE courses c
         SET like_count = GREATEST(c.like_count - d.n, 0)
         FROM (SELECT unnest($1::text[]) AS id, unnest($2::int[]) AS n) d
         WHERE c.id = d.id`,
        [[...perCourse.keys()], [...perCourse.values()]]
      );
    }

    await client.query("COMMIT");
    return {
      dry_run: dryRun,
      removed_count: rows.length,
      authors: [...byAuthor.values()].map(a => ({
        author: a.author, removed_count: a.removed_count,
        course_count: a.courses.size, user_count: a.users.size,
        backup_ids: a.backup_ids,
      })),
    };
  } catch (e) {
    await client.query("ROLLBACK").catch(() => {});
    throw e;
  } finally {
    client.release();
  }
}

/** 重複いいねを削除し、職人ごとに検知履歴(like_fraud_incidents)へ記録する */
async function autoPurgeDuplicateLikes() {
  const result = await purgeDuplicateLikes(false, null);
  const out = [];
  for (const a of result.authors) {
    try {
      const { rows: ins } = await pool.query(
        `INSERT INTO like_fraud_incidents
           (course_id, author, removed_count, action, disposable_ratio, prior_incident_count)
         VALUES ($1, $2, $3, $4, NULL, 0)
         RETURNING id`,
        [AUTO_DUP_COURSE_LABEL, a.author, a.removed_count, AUTO_DUP_ACTION]
      );
      await linkBackupsToIncident(ins[0].id, a.backup_ids);
    } catch (e) {
      console.error(`重複いいね検知履歴の保存失敗 (author=${a.author}):`, e.message);
    }
    out.push({ author: a.author, removedCount: a.removed_count, courseCount: a.course_count, userCount: a.user_count });
  }
  return out;
}

// ─────────────────────────────────────────────
// 自動削除したいいねのバックアップと復元
// 自動削除（バースト検知 / 不正分いいね / 重複いいね）で消すいいねは、削除前に deleted_likes へ保存し、
// 検知履歴(like_fraud_incidents)に紐付ける。管理ページの検知履歴から、履歴ごと・ユーザー名ごとに復元できる。
// 復元したいいねは likes.protected = TRUE にし、以後の自動検知・自動削除の対象から外す（再び消されないように）。
// ※職人への措置（全コースのいいね/プレイ数リセット・pending化）自体は、ここでは元に戻さない。
// ─────────────────────────────────────────────

/** 削除予定のいいね(likes.id の配列)を deleted_likes に保存し、[{id, author}] を返す。q は pool か client */
async function backupLikes(q, likeIds, source) {
  if (!likeIds.length) return [];
  const { rows } = await q.query(
    `INSERT INTO deleted_likes (author, course_id, username, liked_at, source)
     SELECT c.author, l.course_id, l.username, l.created_at, $2
     FROM likes l
     JOIN courses c ON c.id = l.course_id
     WHERE l.id = ANY($1::int[])
     RETURNING id, author`,
    [likeIds, source]
  );
  return rows;
}

/** バックアップ行を検知履歴に紐付ける */
async function linkBackupsToIncident(incidentId, backupIds) {
  if (!backupIds || !backupIds.length) return;
  await pool.query("UPDATE deleted_likes SET incident_id = $1 WHERE id = ANY($2::int[])", [incidentId, backupIds]);
}

/** 検知履歴1件ぶんの削除いいねを、ユーザー名ごとに集計して返す（管理ページの内訳表示用） */
async function listIncidentDeletedLikes(incidentId) {
  const { rows } = await pool.query(
    `SELECT username,
            COUNT(*)                          AS total,
            COUNT(*) FILTER (WHERE restored)  AS restored,
            COUNT(DISTINCT course_id)         AS courses
     FROM deleted_likes
     WHERE incident_id = $1
     GROUP BY username
     ORDER BY total DESC, username`,
    [incidentId]
  );
  return rows.map(r => ({
    username: r.username,
    total: parseInt(r.total, 10),
    restored: parseInt(r.restored, 10),
    courses: parseInt(r.courses, 10),
  }));
}

/**
 * 検知履歴の削除いいねを復元する。username を渡すとそのユーザー名のぶんだけ復元する。
 *  - likes に元のいいね(created_atも元のまま)を戻し、protected=TRUE にする
 *  - 戻したぶんだけ courses.like_count を増やす
 *  - 既に同じいいねがある（削除後に押し直された）場合・コースが削除済みの場合は戻さない
 */
async function restoreDeletedLikes(incidentId, username = null) {
  const client = await pool.connect();
  try {
    await client.query("BEGIN");
    const { rows } = await client.query(
      `SELECT d.id, d.course_id, d.username, d.liked_at,
              EXISTS (SELECT 1 FROM courses c WHERE c.id = d.course_id) AS course_exists
       FROM deleted_likes d
       WHERE d.incident_id = $1 AND NOT d.restored
         AND ($2::text IS NULL OR d.username = $2::text)
       FOR UPDATE OF d`,
      [incidentId, username]
    );
    const restorable = rows.filter(r => r.course_exists);
    let insertedCount = 0;
    if (restorable.length > 0) {
      const ins = await client.query(
        `INSERT INTO likes (username, course_id, created_at, protected)
         SELECT x.u, x.c, x.t, TRUE
         FROM unnest($1::text[], $2::text[], $3::bigint[]) AS x(u, c, t)
         ON CONFLICT (username, course_id) DO NOTHING
         RETURNING course_id`,
        [restorable.map(r => r.username), restorable.map(r => r.course_id), restorable.map(r => r.liked_at)]
      );
      insertedCount = ins.rows.length;
      const perCourse = new Map();
      for (const r of ins.rows) perCourse.set(r.course_id, (perCourse.get(r.course_id) || 0) + 1);
      if (perCourse.size > 0) {
        await client.query(
          `UPDATE courses c
           SET like_count = c.like_count + d.n
           FROM (SELECT unnest($1::text[]) AS id, unnest($2::int[]) AS n) d
           WHERE c.id = d.id`,
          [[...perCourse.keys()], [...perCourse.values()]]
        );
      }
      await client.query(
        "UPDATE deleted_likes SET restored = TRUE, restored_at = EXTRACT(EPOCH FROM NOW())::BIGINT WHERE id = ANY($1::int[])",
        [restorable.map(r => r.id)]
      );
    }

    // 「職人のいいねを全てリセット」の履歴なら、likesテーブルに行がなかった古いいいね数(基礎分)も戻す。
    // 基礎分はユーザー名に紐付かないため、ユーザー名を指定した復元では戻さず、「すべて復元」のときだけ戻す。
    let baseRestored = 0;
    if (username === null) {
      const { rows: snaps } = await client.query(
        `SELECT s.id, s.course_id, s.base_count,
                EXISTS (SELECT 1 FROM courses c WHERE c.id = s.course_id) AS course_exists
         FROM deleted_like_counts s
         WHERE s.incident_id = $1 AND NOT s.restored
         FOR UPDATE OF s`,
        [incidentId]
      );
      const okSnaps = snaps.filter(r => r.course_exists);
      if (okSnaps.length > 0) {
        await client.query(
          `UPDATE courses c
           SET like_count = c.like_count + d.n
           FROM (SELECT unnest($1::text[]) AS id, unnest($2::int[]) AS n) d
           WHERE c.id = d.id`,
          [okSnaps.map(r => r.course_id), okSnaps.map(r => r.base_count)]
        );
        await client.query(
          "UPDATE deleted_like_counts SET restored = TRUE, restored_at = EXTRACT(EPOCH FROM NOW())::BIGINT WHERE id = ANY($1::int[])",
          [okSnaps.map(r => r.id)]
        );
        baseRestored = okSnaps.reduce((sum, r) => sum + r.base_count, 0);
      }
    }

    await client.query("COMMIT");
    return {
      base_restored_count: baseRestored,                          // 古いいいね数(基礎分)として戻した数
      restored_count: insertedCount,                              // 実際に戻したいいね数
      already_exists_count: restorable.length - insertedCount,    // 既に同じいいねがあったため戻さなかった数
      missing_course_count: rows.length - restorable.length,      // コースが削除済みで戻せなかった数
    };
  } catch (e) {
    await client.query("ROLLBACK").catch(() => {});
    throw e;
  } finally {
    client.release();
  }
}



// ─────────────────────────────────────────────
// 職人名の色（CMD=3,10〜19 の「公式ユーザー」の値）
//   0=通常 / 1=青(公式) / 2=緑 / 5=紫。優先順位は 公式(青) > 紫 > 緑。
//   紫: 直近1週間のオンライン時間が最も長いユーザー名の職人（公式職人は飛ばして次の人）
//   緑: コース/職人/バトルの各ランキング(週間・全期間)の1位の職人
// ─────────────────────────────────────────────
const ONLINE_TIME_WINDOW_BUCKETS = 24 * 7;   // 集計期間: 直近1週間（1時間ごとの区切り×168）
const PURPLE_CANDIDATE_LIMIT = 200;          // 紫の候補にするオンライン時間の上位ユーザー名の数

function currentOnlineBucket() { return Math.floor(Date.now() / 1000 / 3600); }

/** オンライン時間を加算する。entries: [[bucket, username, seconds], ...]（(bucket, username)は重複しないこと） */
async function addOnlineTime(entries) {
  if (!entries || entries.length === 0) return;
  await pool.query(
    `INSERT INTO online_time_hourly (bucket, username, seconds)
     SELECT x.b, x.u, x.s FROM unnest($1::bigint[], $2::text[], $3::int[]) AS x(b, u, s)
     ON CONFLICT (bucket, username)
     DO UPDATE SET seconds = online_time_hourly.seconds + EXCLUDED.seconds`,
    [entries.map(e => e[0]), entries.map(e => e[1]), entries.map(e => e[2])]
  );
}

/** 直近1週間のオンライン時間が長い順（同じなら、ユーザー名順） */
async function getOnlineTimeRanking(limit, offset = 0) {
  const { rows } = await pool.query(
    `SELECT username, SUM(seconds)::int AS seconds
     FROM online_time_hourly
     WHERE bucket > $1
     GROUP BY username
     ORDER BY seconds DESC, username ASC
     LIMIT $2 OFFSET $3`,
    [currentOnlineBucket() - ONLINE_TIME_WINDOW_BUCKETS, limit, offset]
  );
  return rows;
}

// ─────────────────────────────────────────────
// 職人の詳細情報（CMD=111）
//   ・週間プレイ時間: 職人に紐づくユーザー名の、直近1週間のオンライン時間のうち最も長いもの（秒）
//     紐づけは紫の判定と同じ: ログイン記録(90日以内・本登録済み)があるユーザー名はログインした職人だけ。
//     ログイン記録がないユーザー名は、有効期限内の投稿と本登録で紐づける
//   ・不正いいね自動検知回数: 検知履歴(like_fraud_incidents)のうち、「不正分のみ削除」と不正分いいね自動削除（職人単位）の系統の全期間の件数
// 戻り値: 職人が存在しなければ null（コースの投稿も本登録もない）
// ─────────────────────────────────────────────
// 管理ページの「対応」が「不正分のみ削除」(trim) と、不正分いいね自動削除（職人単位）の系統(auto_purge / auto_purge_reset / auto_purge_lock) の履歴だけを数える
const AUTO_FRAUD_ACTIONS = ["trim", "auto_purge", "auto_purge_reset", "auto_purge_lock"];

async function getMakerDetail(author) {
  const nowSec = Math.floor(Date.now() / 1000);
  const [courseRes, statsRes, weekWinsRes, acctRes, loginRes, fraudRes, onlineRes] = await Promise.all([
    pool.query(
      `SELECT COUNT(*) AS courses, COALESCE(SUM(like_count),0) AS likes, COALESCE(SUM(play_count),0) AS plays,
              COALESCE(SUM(attempt_count),0) AS attempts, MIN(posted_at) AS first_at, MAX(posted_at) AS last_at
       FROM courses WHERE author=$1`, [author]),
    pool.query("SELECT rating, matches, wins, last_played_at FROM battle_stats WHERE author=$1", [author]),
    pool.query("SELECT COUNT(*) AS cnt FROM battle_matches WHERE winner=$1 AND played_at >= $2", [author, nowSec - BATTLE_WEEK_SECONDS]),
    pool.query("SELECT created_at FROM maker_accounts WHERE author=$1 AND status='confirmed' LIMIT 1", [author]),
    pool.query("SELECT MAX(last_login_at) AS at FROM maker_login_records WHERE author=$1", [author]),
    pool.query("SELECT COUNT(*) AS cnt FROM like_fraud_incidents WHERE author=$1 AND action = ANY($2::text[])", [author, AUTO_FRAUD_ACTIONS]),
    pool.query(
      `WITH login_users AS (
         SELECT DISTINCT r.username FROM maker_login_records r
         JOIN maker_accounts a ON a.author = r.author AND a.status = 'confirmed'
         WHERE r.author = $1 AND r.last_login_at >= $2
       ), any_login_users AS (
         SELECT DISTINCT r.username FROM maker_login_records r
         JOIN maker_accounts a ON a.author = r.author AND a.status = 'confirmed'
         WHERE r.last_login_at >= $2
       ), fallback_users AS (
         SELECT c.username FROM courses c
          WHERE c.author = $1
            AND c.posted_at >= $3::bigint - (CASE WHEN c.username ~* '^player[0-9]{4}$' THEN $4::int ELSE $5::int END) * 24 * 60
         UNION
         SELECT username FROM maker_accounts WHERE author = $1 AND status = 'confirmed'
       ), linked AS (
         SELECT username FROM login_users
         UNION
         SELECT username FROM fallback_users WHERE username NOT IN (SELECT username FROM any_login_users)
       )
       SELECT COALESCE(MAX(s), 0)::int AS seconds FROM (
         SELECT SUM(seconds) AS s FROM online_time_hourly
         WHERE bucket > $6 AND username IN (SELECT username FROM linked) AND username <> ''
         GROUP BY username
       ) t`,
      [author, nowSec - PURPLE_LOGIN_VALID_DAYS * 24 * 60 * 60, minutesSince2000(),
       PURPLE_COURSE_VALID_DAYS_DEFAULT_NAME, PURPLE_COURSE_VALID_DAYS_CUSTOM_NAME,
       currentOnlineBucket() - ONLINE_TIME_WINDOW_BUCKETS]
    ),
  ]);

  const c = courseRes.rows[0];
  const courseCount = parseInt(c.courses, 10);
  if (courseCount === 0 && acctRes.rows.length === 0) return null;
  const st = statsRes.rows[0];
  const num = v => (v === null || v === undefined) ? 0 : parseInt(v, 10);
  return {
    courseCount,
    makerPoint: Math.round(calcMakerPointAllTime(num(c.likes), num(c.plays), courseCount)), // 全期間の職人ポイント（CMD=18と同じ）
    totalLikes: num(c.likes), totalPlays: num(c.plays), totalAttempts: num(c.attempts),
    firstPostedMin: courseCount ? num(c.first_at) : 0,   // 2000年からの経過分
    latestPostedMin: courseCount ? num(c.last_at) : 0,
    rating: st ? st.rating : 0, matches: st ? st.matches : 0, wins: st ? st.wins : 0,
    weeklyWins: num(weekWinsRes.rows[0].cnt),
    lastPlayedAtSec: st ? num(st.last_played_at) : 0,    // Unix秒（0=なし）
    registeredAtSec: acctRes.rows.length ? num(acctRes.rows[0].created_at) : 0,
    lastLoginAtSec: num(loginRes.rows[0].at),
    weeklyPlaySeconds: num(onlineRes.rows[0].seconds),
    fraudDetections: num(fraudRes.rows[0].cnt),
  };
}

// ─────────────────────────────────────────────
// プレイ時間ランキング（CMD=110）: 直近1週間のオンライン時間が長いユーザー名の順
//   ・紐づけと「飛ばす」判定は、紫の判定（analyzePurpleCandidates）と同じ
//     （有効期限内のログイン記録・投稿・本登録だけで紐づける。公式職人が紐づく / 有効な紐づけがない場合は飛ばす）
//   ・表示する職人名: 紐づく職人名のうち、紫の判定と同じ並び（投稿コース数が多い順）で最も先頭のもの。
//     すでにランキングに載っている職人名（ランキングに載せない職人名も）は避けて、次の職人名を表示する。
//     表示できる職人名がなければ、そのユーザー名を飛ばす
//   ・順位は、載せた人だけに1位から順に付ける
// 戻り値: [{ author, seconds }]
// ─────────────────────────────────────────────
const PLAYTIME_RANK_PAGE = 200;       // 1回に調べるユーザー名の数
const PLAYTIME_RANK_MAX_SCAN = 2000;  // 飛ばすユーザー名が多くても、ここまでで打ち切る

async function getPlaytimeRanking(limit) {
  const excludedSet = new Set(await getRankingExcludedMakers());
  const used = new Set();
  const result = [];

  for (let offset = 0; offset < PLAYTIME_RANK_MAX_SCAN && result.length < limit; offset += PLAYTIME_RANK_PAGE) {
    const page = await analyzePurpleCandidates(PLAYTIME_RANK_PAGE, offset);
    if (page.length === 0) break;
    for (const c of page) {
      if (result.length >= limit) break;
      if (c.status !== "eligible") continue;                          // 公式職人が紐づく / 有効な紐づけがない
      const pick = c.authors.find(a => !used.has(a) && !excludedSet.has(a));
      if (!pick) continue;                                            // 載せられる職人名がない
      used.add(pick);
      result.push({ author: pick, seconds: c.seconds });
    }
  }
  return result;
}

/** 集計期間より古いオンライン時間を削除する（1時間ごとに実行） */
async function cleanupOldOnlineTime() {
  await pool.query("DELETE FROM online_time_hourly WHERE bucket <= $1", [currentOnlineBucket() - ONLINE_TIME_WINDOW_BUCKETS - 2]);
}

/**
 * 紫にする職人を1人選ぶ。オンライン時間が長い順にユーザー名を見て、最初に条件を満たしたユーザー名の職人にする。
 *   ・ログイン記録があれば、ログインした職人のうち投稿コース数が最も多い職人。ない場合は下の条件で選ぶ
 *   ・投稿したコース(courses.username)か、職人登録(maker_accounts, 本登録済みのもの)で職人名がわかるユーザー名だけが対象
 *     （どちらもないユーザー名は飛ばす）
 *   ・そのユーザー名に紐づく職人名のうち1つでも公式(official_makers)なら飛ばす
 *   ・ログイン記録がなく職人名が複数あるときは、そのユーザー名でコースを一番多く投稿している職人名にする
 *     （同数なら最後に投稿した職人名、コースがなければ新しく本登録した職人名）
 * 戻り値: { author, username, seconds, linkSource } / 該当なしは null
 */
async function findPurpleAuthor() {
  const list = await analyzePurpleCandidates(PURPLE_CANDIDATE_LIMIT);
  const hit = list.find(r => r.status === "eligible");
  return hit ? { author: hit.chosenAuthor, username: hit.username, seconds: hit.seconds, linkSource: hit.linkSource } : null;
}

// ── ユーザー名と職人名の紐づけ ──
// 1) ログイン記録(maker_login_records)を最優先する。パスワードで本人確認済みなので「今そのユーザー名を使っているのはこの職人」と言える。
//      ・有効期限: 最後のログインから PURPLE_LOGIN_VALID_DAYS 日
//      ・1つのユーザー名で複数の職人にログインしていたら、有効期限内の全員を紐づけて、投稿コース数が最も多い職人1人を紫にする
//        （コース数は、投稿ユーザー名を問わずその職人の全コース。同数なら最後にログインした職人）
//      ・ログイン記録がある場合は、その職人たちだけを紐づけとして使う（古い投稿コースなどは見ない）
// 2) ログイン記録がなければ、これまで通り「投稿したコース」と「本登録」から探す。
//      ・投稿コースは、期限内のものだけを使う（別人が同じユーザー名を使っている可能性があるため）。
//        期限: デフォルト名(player + 4桁)は30日、自分で付けた名前は365日
//      ・本登録(maker_accounts, 本登録済み)は期限なし
const PURPLE_LOGIN_VALID_DAYS = 90;
const PURPLE_COURSE_VALID_DAYS_DEFAULT_NAME = 30;
const PURPLE_COURSE_VALID_DAYS_CUSTOM_NAME = 365;
const DEFAULT_USERNAME_RE = /^player[0-9]{4}$/i;

function purpleCourseValidDays(username) {
  return DEFAULT_USERNAME_RE.test(username) ? PURPLE_COURSE_VALID_DAYS_DEFAULT_NAME : PURPLE_COURSE_VALID_DAYS_CUSTOM_NAME;
}

/** パスワードログイン(CMD=54)に成功したときに、ユーザー名と職人名の組を記録する */
async function recordMakerLogin(username, author) {
  await pool.query(
    `INSERT INTO maker_login_records (username, author, last_login_at, login_count)
     VALUES ($1, $2, EXTRACT(EPOCH FROM NOW())::BIGINT, 1)
     ON CONFLICT (username, author)
     DO UPDATE SET last_login_at = EXCLUDED.last_login_at, login_count = maker_login_records.login_count + 1`,
    [username, author]
  );
}

/** 有効期限を過ぎたログイン記録を削除する（期限の2倍を過ぎたもの） */
async function cleanupOldLoginRecords() {
  const cutoff = Math.floor(Date.now() / 1000) - PURPLE_LOGIN_VALID_DAYS * 2 * 24 * 60 * 60;
  await pool.query("DELETE FROM maker_login_records WHERE last_login_at < $1", [cutoff]);
}

/**
 * オンライン時間が長い順に、各ユーザー名が紫の対象になれるかを調べる（findPurpleAuthor と管理ページの候補表示で共通）。
 * 戻り値(長い順): [{ rank, username, seconds, authors: [紐づく職人名...], authorCourses, chosenAuthor, officialAuthors,
 *                  linkSource: "login"(ログイン記録) | "fallback"(投稿コース・本登録) | null,
 *                  lastLoginAt, isDefaultName, validDays(投稿コースの有効日数),
 *                  status: "eligible"(対象) | "official"(公式職人が紐づく) | "stale"(投稿が古く紐づけできない) | "no_author"(投稿も職人登録もログインもない) }]
 * このうち最初の "eligible" が紫に選ばれる。
 */
async function analyzePurpleCandidates(limit, offset = 0) {
  const ranking = await getOnlineTimeRanking(limit, offset);
  const names = ranking.map(r => r.username).filter(Boolean);
  if (names.length === 0) return [];

  const nowSec = Math.floor(Date.now() / 1000);
  const nowMin = minutesSince2000();
  const cutoffs = names.map(u => nowMin - purpleCourseValidDays(u) * 24 * 60);

  const [loginRes, courseRes, acctRes, officialRes] = await Promise.all([
    pool.query(
      `SELECT r.username, r.author, r.last_login_at
       FROM maker_login_records r
       JOIN maker_accounts a ON a.author = r.author AND a.status = 'confirmed'
       WHERE r.username = ANY($1::text[]) AND r.last_login_at >= $2
       ORDER BY r.username, r.last_login_at DESC, r.author`,
      [names, nowSec - PURPLE_LOGIN_VALID_DAYS * 24 * 60 * 60]
    ),
    pool.query(
      `SELECT c.username, c.author,
              COUNT(*) FILTER (WHERE c.posted_at >= t.cutoff)       AS valid_cnt,
              MAX(c.posted_at) FILTER (WHERE c.posted_at >= t.cutoff) AS last_at
       FROM unnest($1::text[], $2::bigint[]) AS t(u, cutoff)
       JOIN courses c ON c.username = t.u
       GROUP BY c.username, c.author`,
      [names, cutoffs]
    ),
    pool.query(
      `SELECT username, author, created_at
       FROM maker_accounts WHERE status = 'confirmed' AND username = ANY($1::text[])`, [names]
    ),
    pool.query("SELECT name FROM official_makers"),
  ]);
  const officialSet = new Set(officialRes.rows.map(r => r.name));

  const loginByUser = new Map(); // username -> [{ author, at }]（最後にログインした順）
  for (const r of loginRes.rows) {
    if (!loginByUser.has(r.username)) loginByUser.set(r.username, []);
    loginByUser.get(r.username).push({ author: r.author, at: parseInt(r.last_login_at, 10) });
  }
  const byUser = new Map();
  const entryOf = u => {
    let v = byUser.get(u);
    if (!v) { v = { hasCourse: false, courses: new Map(), accounts: new Map() }; byUser.set(u, v); }
    return v;
  };
  for (const r of courseRes.rows) {
    const v = entryOf(r.username);
    v.hasCourse = true;                                       // 期限を過ぎたものも含めて、投稿の記録がある
    const count = parseInt(r.valid_cnt, 10) || 0;
    if (count > 0) v.courses.set(r.author, { count, ts: parseInt(r.last_at, 10) || 0 });
  }
  for (const r of acctRes.rows) entryOf(r.username).accounts.set(r.author, parseInt(r.created_at, 10) || 0);

  // ログイン記録で紐づく職人の、投稿コース数（投稿ユーザー名は問わない）
  const loginAuthors = [...new Set(loginRes.rows.map(r => r.author))];
  const { rows: totalRows } = await pool.query(
    "SELECT author, COUNT(*) AS cnt FROM courses WHERE author = ANY($1::text[]) GROUP BY author", [loginAuthors]
  );
  const totalCourses = new Map(totalRows.map(r => [r.author, parseInt(r.cnt, 10)]));

  return ranking.map((r, i) => {
    const v = byUser.get(r.username) || { hasCourse: false, courses: new Map(), accounts: new Map() };
    const logins = loginByUser.get(r.username);
    const courseCount = a => v.courses.get(a)?.count || 0;

    let linkSource = null, stats = [];
    if (logins) {
      linkSource = "login";                                   // ログイン記録があれば、ログインした職人だけ
      // コース数が多い順（同数なら、loginsの並び＝最後にログインした順のまま）
      stats = logins.map(l => ({ author: l.author, courses: totalCourses.get(l.author) || 0 }))
        .sort((x, y) => y.courses - x.courses);
    } else {
      const authors = new Set([...v.courses.keys(), ...v.accounts.keys()]);
      if (authors.size > 0) linkSource = "fallback";
      // 複数の職人名があるときは、コースの投稿数が最も多い職人名。同数なら最後に投稿した職人名、
      // それも同じなら新しく本登録した職人名、最後は職人名の順。
      stats = [...authors].map(a => ({
        author: a,
        courses: courseCount(a),
        postedAt: v.courses.get(a)?.ts || 0,
        registeredAt: v.accounts.get(a) || 0,
      })).sort((x, y) =>
        y.courses - x.courses || y.postedAt - x.postedAt || y.registeredAt - x.registeredAt ||
        (x.author < y.author ? -1 : x.author > y.author ? 1 : 0));
    }

    const authors = stats.map(s => s.author);
    const officialAuthors = authors.filter(a => officialSet.has(a));
    let status = "eligible";
    if (authors.length === 0) status = v.hasCourse ? "stale" : "no_author";
    else if (officialAuthors.length > 0) status = "official";  // 1つでも公式なら飛ばす
    return {
      rank: offset + i + 1,
      username: r.username,
      seconds: r.seconds,
      authors,
      authorCourses: stats.map(s => ({ author: s.author, courses: s.courses })),
      officialAuthors,
      chosenAuthor: stats.length ? stats[0].author : null,
      linkSource,
      lastLoginAt: logins ? logins[0].at : null,
      isDefaultName: DEFAULT_USERNAME_RE.test(r.username),
      validDays: purpleCourseValidDays(r.username),
      status,
    };
  });
}

/**
 * 職人名の色の対象をまとめて求める（サーバー側で一定時間キャッシュして使う）。
 * 緑は、6つのランキング（コース/職人/バトル × 週間/全期間）の1位の職人。
 * 週間コースランキングと全期間コースランキングは、いいねが0のコースしかない場合は1位にしない。
 * 戻り値: { purple: {author, username, seconds}|null, green: Set<author>, greenSources: {ランキング名: author} }
 */
async function computeAuthorColors() {
  const [courseWeek, courseAll, makerWeek, makerAll, battleWeek, battleAll, purple] = await Promise.all([
    getWeeklyRanking(1), getAllTimeRanking(1),
    getMakerRankingWeek(1), getMakerRankingAllTime(1),
    getBattleRankingWeek(1), getBattleRankingAll(1),
    findPurpleAuthor(),
  ]);
  const greenSources = {};
  const top = (name, rows, ok = () => true) => { if (rows[0] && rows[0].author && ok(rows[0])) greenSources[name] = rows[0].author; };
  top("コース週間", courseWeek, r => r.like_count > 0);
  top("コース全期間", courseAll, r => r.like_count > 0);
  top("職人週間", makerWeek);
  top("職人全期間", makerAll);
  top("バトル週間", battleWeek);
  top("バトル全期間", battleAll);
  return { purple, green: new Set(Object.values(greenSources)), greenSources };
}

// ─────────────────────────────────────────────
// 職人のいいねを全てリセット（管理ページの手動操作）
// その職人の全コースの like_count を0にし、likesテーブルのいいねも全て削除する（復元済みの保護いいねも含む）。
// 削除したいいねは deleted_likes にバックアップし、検知履歴(like_fraud_incidents, action='manual_reset')に紐付けるので、
// 管理ページの「不正いいね自動検知履歴」から復元できる（バックアップ保持期間は他の自動削除と同じ）。
// likesは約7日分しか保持されないため、like_count のうち likes に行がなかった分は deleted_like_counts に
// コースごとの数で保存し、「すべて復元」のときに like_count へ足し戻す。
// ※常習犯エスカレーション(countAutoPurgeIncidents / countRecentFraudIncidents)の対象外のactionなので、
//   手動リセットが繰り返し検知の回数に数えられることはない。
// ─────────────────────────────────────────────
const MANUAL_RESET_ACTION = "manual_reset";
const MANUAL_RESET_COURSE_LABEL = "(職人単位)";

/**
 * dryRun=true のときは件数だけ返し、何も変更しない。
 * 戻り値: { author, dry_run, course_count, courses_with_likes, like_rows, total_like_count, incident_id }
 *   like_rows = likesテーブルから削除する行数 / total_like_count = リセットする表示いいね数の合計
 */
async function resetAuthorLikes(author, dryRun = false) {
  const client = await pool.connect();
  try {
    await client.query("BEGIN");
    const { rows: courses } = await client.query(
      "SELECT id, like_count FROM courses WHERE author = $1 FOR UPDATE", [author]
    );
    const { rows: likes } = await client.query(
      "SELECT l.id, l.course_id FROM likes l JOIN courses c ON c.id = l.course_id WHERE c.author = $1", [author]
    );
    const likeCountOf = c => parseInt(c.like_count, 10) || 0;
    const totalLikeCount = courses.reduce((sum, c) => sum + likeCountOf(c), 0);
    const stats = {
      author,
      dry_run: dryRun,
      course_count: courses.length,
      courses_with_likes: courses.filter(c => likeCountOf(c) > 0).length,
      like_rows: likes.length,
      total_like_count: totalLikeCount,
      incident_id: null,
    };
    if (dryRun || (totalLikeCount === 0 && likes.length === 0)) {
      await client.query("COMMIT");
      return stats;
    }

    const backups = await backupLikes(client, likes.map(l => l.id), MANUAL_RESET_ACTION);
    if (likes.length > 0) await client.query("DELETE FROM likes WHERE id = ANY($1::int[])", [likes.map(l => l.id)]);
    await client.query("UPDATE courses SET like_count = 0 WHERE author = $1", [author]);

    const { rows: ins } = await client.query(
      `INSERT INTO like_fraud_incidents
         (course_id, author, removed_count, action, disposable_ratio, prior_incident_count)
       VALUES ($1, $2, $3, $4, NULL, 0)
       RETURNING id`,
      [MANUAL_RESET_COURSE_LABEL, author, Math.max(totalLikeCount, likes.length), MANUAL_RESET_ACTION]
    );
    const incidentId = ins[0].id;
    stats.incident_id = incidentId;
    if (backups.length > 0) {
      await client.query("UPDATE deleted_likes SET incident_id = $1 WHERE id = ANY($2::int[])", [incidentId, backups.map(b => b.id)]);
    }

    // like_count のうち、likesテーブルに行がなかった分（7日より古いいいね数）をコースごとに保存する
    const rowsPerCourse = new Map();
    for (const l of likes) rowsPerCourse.set(l.course_id, (rowsPerCourse.get(l.course_id) || 0) + 1);
    const baseIds = [], baseVals = [];
    for (const c of courses) {
      const base = likeCountOf(c) - (rowsPerCourse.get(c.id) || 0);
      if (base > 0) { baseIds.push(c.id); baseVals.push(base); }
    }
    if (baseIds.length > 0) {
      await client.query(
        `INSERT INTO deleted_like_counts (incident_id, course_id, base_count)
         SELECT $1, x.c, x.n FROM unnest($2::text[], $3::int[]) AS x(c, n)`,
        [incidentId, baseIds, baseVals]
      );
    }

    await client.query("COMMIT");
    return stats;
  } catch (e) {
    await client.query("ROLLBACK").catch(() => {});
    throw e;
  } finally {
    client.release();
  }
}

/** 検知履歴1件の、リセットした古いいいね数(基礎分)の合計と、未復元の合計 */
async function getIncidentBaseCounts(incidentId) {
  const { rows } = await pool.query(
    `SELECT COALESCE(SUM(base_count), 0)                              AS total,
            COALESCE(SUM(base_count) FILTER (WHERE NOT restored), 0)  AS unrestored,
            COUNT(*)                                                  AS courses
     FROM deleted_like_counts WHERE incident_id = $1`,
    [incidentId]
  );
  return {
    total: parseInt(rows[0].total, 10),
    unrestored: parseInt(rows[0].unrestored, 10),
    courses: parseInt(rows[0].courses, 10),
  };
}

/** 古いバックアップを削除する（DB容量対策。復元できる期間 = retentionDays） */
async function cleanupOldDeletedLikes(retentionDays = 30) {
  const cutoff = Math.floor(Date.now() / 1000) - retentionDays * 24 * 60 * 60;
  await pool.query("DELETE FROM deleted_like_counts WHERE deleted_at < $1", [cutoff]);
  const { rowCount } = await pool.query("DELETE FROM deleted_likes WHERE deleted_at < $1", [cutoff]);
  if (rowCount > 0) console.log(`🗑️ 古い削除いいねのバックアップを ${rowCount} 件削除しました`);
}

// ─────────────────────────────────────────────
// CMD=90 用の統計: 最大同接数 / 週間アクティブユーザー / 登録職人数
// ─────────────────────────────────────────────

// ── 最大同接数 ──
// 「同接数」は、直近5分以内にリクエストしたユーザー名の数（CMD=90のオンライン数と同じ定義）。
// ユーザーが増える瞬間(trackUser)にだけ最大値を更新する。サーバーを再起動しても消えないようDBにも保存する。
//   ・全期間の最大 : online_peaks の scope='all'
//   ・営業日の最大 : online_peaks の scope=営業日('YYYY-MM-DD')。営業日は 6:00〜翌1:00
const peakState = { all: 0, day: null, dayValue: 0 };

async function getOnlinePeak(scope) {
  const { rows } = await pool.query("SELECT peak FROM online_peaks WHERE scope=$1", [scope]);
  return rows.length ? rows[0].peak : 0;
}

async function recordOnlinePeak(scope, value) {
  await pool.query(
    `INSERT INTO online_peaks (scope, peak, peak_at) VALUES ($1, $2, EXTRACT(EPOCH FROM NOW())::BIGINT)
     ON CONFLICT (scope) DO UPDATE SET
       peak    = GREATEST(online_peaks.peak, EXCLUDED.peak),
       peak_at = CASE WHEN EXCLUDED.peak > online_peaks.peak THEN EXCLUDED.peak_at ELSE online_peaks.peak_at END`,
    [scope, value]
  );
}

/** 起動時に、DBに保存されている最大同接数をメモリへ読み込む */
async function loadOnlinePeaks() {
  peakState.all = await getOnlinePeak("all");
  const bd = getBusinessDayForRecording();
  if (bd) {
    peakState.day = bd;
    peakState.dayValue = await getOnlinePeak(bd);
  }
}

/** 現在の同接数を渡す。最大値を超えたときだけメモリとDBを更新する */
function trackOnlinePeak(online) {
  if (online > peakState.all) {
    peakState.all = online;
    recordOnlinePeak("all", online).catch(e => console.error("最大同接数(全期間)の保存失敗:", e.message));
  }
  const bd = getBusinessDayForRecording();
  if (!bd) return; // 1:00〜5:59は営業日に属さないため、営業日の最大は更新しない
  if (bd !== peakState.day) { peakState.day = bd; peakState.dayValue = 0; } // 営業日が変わったらリセット
  if (online > peakState.dayValue) {
    peakState.dayValue = online;
    recordOnlinePeak(bd, online).catch(e => console.error("最大同接数(営業日)の保存失敗:", e.message));
  }
}

/** { dayPeak: 本日(表示用の営業日)の最大同接数, allPeak: 全期間の最大同接数 } */
async function getOnlinePeaks() {
  const bd = getBusinessDayForDisplay();
  const dayPeak = bd === peakState.day ? peakState.dayValue : await getOnlinePeak(bd);
  return { dayPeak, allPeak: peakState.all };
}

/** 古い営業日ごとの最大同接数を削除する（全期間の最大 scope='all' は残す） */
async function cleanupOldOnlinePeaks(retentionDays = 30) {
  const cutoff = Math.floor(Date.now() / 1000) - retentionDays * 24 * 60 * 60;
  await pool.query("DELETE FROM online_peaks WHERE scope <> 'all' AND peak_at < $1", [cutoff]);
}

// ── 週間アクティブユーザー ──
/** 'YYYY-MM-DD' の営業日文字列を deltaDays 日ずらす */
function shiftBusinessDay(dayStr, deltaDays) {
  const d = new Date(dayStr + "T00:00:00Z");
  d.setUTCDate(d.getUTCDate() + deltaDays);
  return jstDateToString(d.getUTCFullYear(), d.getUTCMonth(), d.getUTCDate());
}

/** endBusinessDay を含む直近7営業日に訪れたユーザーの人数（重複なし） */
async function countWeeklyActiveUsers(endBusinessDay) {
  const startDay = shiftBusinessDay(endBusinessDay, -6);
  const { rows } = await pool.query(
    "SELECT COUNT(DISTINCT username) FROM daily_active_users WHERE business_day >= $1 AND business_day <= $2",
    [startDay, endBusinessDay]
  );
  return parseInt(rows[0].count, 10);
}

// ── 登録職人数 ──
/** 本登録(confirmed)済みの職人の人数 */
async function countRegisteredMakers() {
  const { rows } = await pool.query("SELECT COUNT(*) FROM maker_accounts WHERE status='confirmed'");
  return parseInt(rows[0].count, 10);
}

// ─────────────────────────────────────────────
// オンライン対戦（通信であそぶ）: バトルレート・ランキング・戦績
// ─────────────────────────────────────────────
const BATTLE_INITIAL_RATING = 0;          // 初めて対戦する職人のレート
const BATTLE_MIN_RATING     = 0;          // レートの下限
const BATTLE_MAX_RATING     = 9999;       // レートの上限
const BATTLE_WEEK_SECONDS   = 7 * 24 * 60 * 60; // 「週間」の対象期間

// ── レート計算（Elo式をベースに、レートの範囲0〜9999に合わせて調整）──
// K(勝者のレート) は、レートが低いほど大きく、高いほど小さい。同レートに勝つと K÷2 上がる。
// 勝つ確率は、レートの差 BATTLE_ELO_SCALE で決まる（差が大きいほど、レートの高い側が勝つ確率が高い）
//
// 上がり幅（1対1）
//   ・格上に勝った: (K÷2) × 倍率。倍率は差が大きいほど増え、差3000以上で4倍（差が小さいうちから伸びやすいカーブ）
//   ・同格・格下に勝った: K × (1 − 勝つ確率)。ただし最低でも「BATTLE_MIN_GAIN と K÷2 の小さい方」は上がる
// 下がり幅（1対1）
//   ・格下に負けた: L から差に比例して増え、差2000以上で L×2.5（3000以下なら25、5000なら15）
//   ・同格・格上に負けた: 2 × L × (1 − 勝者の勝つ確率)
//   ・L(r) は同レートに負けたときの下がり幅。3000以下は10、それより上は緩やかに減る（5000で6）
// ゴールして負けた場合・切断した場合の補正は finishBattleRoom を参照
const BATTLE_ELO_SCALE      = 1000; // この差があると、レートの高い側が勝つ確率は約91%
const BATTLE_UPSET_MAX_MULT = 4;    // 格上に勝ったときの倍率の上限
const BATTLE_UPSET_MAX_DIFF = 3000; // 倍率が上限になるレート差
const BATTLE_MIN_GAIN       = 10;   // 格下に勝ったときの最低保証
const BATTLE_LOSS_BASE      = 10;   // L(r) の基本値
const BATTLE_LOSS_KEEP      = 3000; // このレートまでは L(r) = BATTLE_LOSS_BASE
const BATTLE_LOSS_DECAY     = 0.6;  // そこから2000上がるごとに、L(r) はこの倍率になる
const BATTLE_UPSET_LOSS_MULT = 2.5; // 格下に負けたときの下がり幅の上限（L(r)の倍率。切断の2倍をかける前）
const BATTLE_UPSET_LOSS_DIFF = 2000; // 下がり幅が上限になるレート差

// 勝者のKは、指数関数的に減衰する（レートが上がるほど、上がり幅が急激に小さくなる）。
// 次の2点を通るように係数を決めている（同格4人対戦で1人が勝った場合、他の3人との平均なので式はそのまま）:
//   レート1000 → 上がり幅 約70（K×0.5 = 70 → K ≈ 140）
//   レート6000 → 上がり幅 約3（K×0.5 = 3  → K ≈ 6）
// ただし、レートが低いうちはこの式だと200を超えてしまうため、以前からの上限200でそこは頭打ちにしている。
const BATTLE_K_WIN_BASE  = 262.86; // 式の上でのK(0)（実際はBATTLE_K_WIN_CAPで頭打ち）
const BATTLE_K_WIN_DECAY = 1587.36; // 大きいほど、減衰がゆるやかになる
const BATTLE_K_WIN_CAP   = 200;    // 低レート側の上限（以前のBATTLE_K_WIN_MAXと同じ値）

/** 勝者のレートに応じたK。指数関数的に減衰し、低レート側はBATTLE_K_WIN_CAPで頭打ちになる */
function battleWinK(rating) {
  return Math.min(BATTLE_K_WIN_CAP, BATTLE_K_WIN_BASE * Math.exp(-rating / BATTLE_K_WIN_DECAY));
}

const clampBattleRating = r => Math.min(BATTLE_MAX_RATING, Math.max(BATTLE_MIN_RATING, r));

/** 1対1での、勝者の上がり幅(gain)と敗者の下がり幅(loss)（どちらも1以上の整数。DBには触らない） */
function calcBattleDelta(winnerRating, loserRating) {
  const diff = loserRating - winnerRating;
  const expectedWin = 1 / (1 + Math.pow(10, diff / BATTLE_ELO_SCALE));
  const k = battleWinK(winnerRating);

  let rawGain;
  if (diff > 0) {
    const t = Math.min(diff, BATTLE_UPSET_MAX_DIFF) / BATTLE_UPSET_MAX_DIFF;
    rawGain = (k / 2) * (1 + (BATTLE_UPSET_MAX_MULT - 1) * (1 - (1 - t) ** 2));
  } else {
    rawGain = Math.max(k * (1 - expectedWin), Math.min(BATTLE_MIN_GAIN, k / 2));
  }

  const over = Math.max(0, loserRating - BATTLE_LOSS_KEEP);
  const lossBase = BATTLE_LOSS_BASE * Math.pow(BATTLE_LOSS_DECAY, over / 2000);
  const lossT = Math.min(Math.max(diff, 0), BATTLE_UPSET_LOSS_DIFF) / BATTLE_UPSET_LOSS_DIFF;
  const rawLoss = diff > 0
    ? lossBase * (1 + (BATTLE_UPSET_LOSS_MULT - 1) * lossT)
    : 2 * lossBase * (1 - expectedWin);

  return { gain: Math.max(1, Math.round(rawGain)), loss: Math.max(1, Math.round(rawLoss)) };
}

/** 試合結果から、勝者・敗者の新しいレートを計算する（DBには触らない） */
function calcBattleRatings(winnerRating, loserRating) {
  const { gain, loss } = calcBattleDelta(winnerRating, loserRating);
  return { winner: clampBattleRating(winnerRating + gain), loser: clampBattleRating(loserRating - loss) };
}

// 順位の並び: レートが高い → 勝利数が多い → 職人名（同じ成績でも順位が毎回同じになるように）
const BATTLE_RANK_ORDER = "rating DESC, wins DESC, author ASC";

/**
 * その職人の順位を返す。
 *   ・sinceSeconds なし: 全期間の順位（レート順。CMD=83と同じ並び）
 *   ・sinceSeconds あり: その時刻以降の週間順位（週間勝利回数順。CMD=82と同じ並び）。1勝以上した職人だけが対象
 * 対象の中にいない（まだ対戦していない／週間では今週1勝もしていない）場合は「対象人数 + 1」位として返す。
 */
async function getBattleRank(author, sinceSeconds = null) {
  const sql = sinceSeconds === null
    ? `WITH ranked AS (
         SELECT author, ROW_NUMBER() OVER (ORDER BY ${BATTLE_RANK_ORDER}) AS rank
         FROM battle_stats
         WHERE matches > 0 AND ${notExcluded("battle_stats.author")}
       )
       SELECT (SELECT rank FROM ranked WHERE author = $1) AS rank,
              (SELECT COUNT(*) FROM ranked)               AS total`
    : `WITH weekly AS (
         SELECT winner AS author, COUNT(*) AS wins
         FROM battle_matches WHERE played_at >= $1::bigint AND ${notExcluded("battle_matches.winner")}
         GROUP BY winner
       ),
       ranked AS (
         SELECT w.author,
                ROW_NUMBER() OVER (ORDER BY w.wins DESC, COALESCE(s.rating, 0) DESC, w.author ASC) AS rank
         FROM weekly w LEFT JOIN battle_stats s ON s.author = w.author
       )
       SELECT (SELECT rank FROM ranked WHERE author = $2) AS rank,
              (SELECT COUNT(*) FROM ranked)               AS total`;
  const { rows } = await pool.query(sql, sinceSeconds === null ? [author] : [sinceSeconds, author]);
  const rank  = rows[0].rank !== null ? parseInt(rows[0].rank, 10) : null;
  const total = parseInt(rows[0].total, 10);
  return rank !== null ? rank : total + 1;
}

// CMD=82: 週間バトルランキング（直近7日の勝利回数が多い順。同じなら、レートが高い順 → 職人名順）
// 1勝以上した職人だけが対象。勝利数は「週間の勝利数」。
async function getBattleRankingWeek(limit) {
  const since = Math.floor(Date.now() / 1000) - BATTLE_WEEK_SECONDS;
  const { rows } = await pool.query(
    `SELECT w.author, w.wins, COALESCE(s.rating, 0) AS rating,
            COALESCE(s.last_played_at, 0) AS last_played_at,
            COALESCE(s.matches, 0) AS matches
     FROM (SELECT winner AS author, COUNT(*) AS wins
           FROM battle_matches WHERE played_at >= $1 AND ${notExcluded("battle_matches.winner")}
           GROUP BY winner) w
     LEFT JOIN battle_stats s ON s.author = w.author
     ORDER BY w.wins DESC, COALESCE(s.rating, 0) DESC, w.author ASC
     LIMIT $2`,
    [since, limit]
  );
  return rows.map(r => ({
    author: r.author, wins: parseInt(r.wins, 10), rating: r.rating,
    playCount: parseInt(r.matches, 10), lastPlayedAt: parseInt(r.last_played_at, 10),
  }));
}

// CMD=83: 全期間バトルランキング（レートが高い順。同じなら、勝利数が多い順 → 職人名順）
// 1試合以上した職人だけが対象。勝利数は「全期間の勝利数」。
async function getBattleRankingAll(limit) {
  const { rows } = await pool.query(
    `SELECT author, wins, rating, last_played_at, matches
     FROM battle_stats
     WHERE matches > 0 AND ${notExcluded("battle_stats.author")}
     ORDER BY ${BATTLE_RANK_ORDER}
     LIMIT $1`,
    [limit]
  );
  return rows.map(r => ({
    author: r.author, wins: r.wins, rating: r.rating,
    playCount: parseInt(r.matches, 10), lastPlayedAt: parseInt(r.last_played_at, 10),
  }));
}


/**
 * バトルの試合数（CMD=90の統計用）。weekly=直近1週間の試合数、allTime=全期間の試合数。
 * 全期間は、試合履歴(battle_matches)が古いものから消えるため、各職人の試合数(battle_stats.matches)の合計÷2で数える
 * （1試合で2人の試合数が1ずつ増えるため）。
 */
async function getBattleCounts() {
  const since = Math.floor(Date.now() / 1000) - BATTLE_WEEK_SECONDS;
  const { rows } = await pool.query(
    `SELECT (SELECT COUNT(*) FROM battle_matches WHERE played_at >= $1)  AS weekly,
            (SELECT COALESCE(SUM(matches), 0) FROM battle_stats)         AS matches_sum`,
    [since]
  );
  const weekly = parseInt(rows[0].weekly, 10) || 0;
  const allTime = Math.max(Math.round((parseInt(rows[0].matches_sum, 10) || 0) / 2), weekly);
  return { weekly, allTime };
}

/** 古い試合履歴を削除する（週間ランキングには7日分あればよい。DB容量対策） */
async function cleanupOldBattleMatches(retentionDays = 30) {
  const cutoff = Math.floor(Date.now() / 1000) - retentionDays * 24 * 60 * 60;
  await pool.query("DELETE FROM battle_matches WHERE played_at < $1", [cutoff]);
}

/**
 * CMD=80: 職人のバトル情報。
 * まだ対戦していなくても、職人登録(maker_accounts)済み、またはコース投稿実績がある職人なら初期値で返す。
 * どちらでもない職人名は null（CMD=18と同じく、呼び出し側でCMD=300を返す）。
 */
async function getOnlineMakerInfo(author) {
  const { rows } = await pool.query(
    "SELECT rating, matches, wins FROM battle_stats WHERE author = $1", [author]
  );
  let rating, matches, wins;
  if (rows.length) {
    rating = rows[0].rating; matches = rows[0].matches; wins = rows[0].wins;
  } else {
    const { rows: known } = await pool.query(
      `SELECT 1 WHERE EXISTS (SELECT 1 FROM maker_accounts WHERE author = $1 AND status = 'confirmed')
                   OR EXISTS (SELECT 1 FROM courses WHERE author = $1)`,
      [author]
    );
    if (!known.length) return null;
    rating = BATTLE_INITIAL_RATING; matches = 0; wins = 0;
  }
  const since = Math.floor(Date.now() / 1000) - BATTLE_WEEK_SECONDS;
  const [weeklyRank, allRank] = await Promise.all([
    getBattleRank(author, since),
    getBattleRank(author, null),
  ]);
  return { author, rating, weekly_rank: weeklyRank, all_rank: allRank, matches, wins };
}

/**
 * 試合結果を記録し、レートを更新する（勝者は上がり、敗者は下がる。計算方法は calcBattleRatings を参照）。
 * ※この関数を呼ぶCMD（試合結果の報告）は未実装。結果をどう信頼するか（不正対策）は別途設計が必要。
 * 戻り値: { winner: {author, rating}, loser: {author, rating}, delta }
 */
async function recordBattleResult(winnerAuthor, loserAuthor) {
  if (winnerAuthor === loserAuthor) throw new Error("勝者と敗者が同じ職人です");
  const client = await pool.connect();
  try {
    await client.query("BEGIN");
    for (const a of [winnerAuthor, loserAuthor]) {
      await client.query("INSERT INTO battle_stats (author, rating) VALUES ($1, $2) ON CONFLICT (author) DO NOTHING", [a, BATTLE_INITIAL_RATING]);
    }
    // デッドロック防止のため、職人名の順で固定してロックする
    const { rows } = await client.query(
      "SELECT author, rating FROM battle_stats WHERE author = ANY($1::text[]) ORDER BY author FOR UPDATE",
      [[winnerAuthor, loserAuthor]]
    );
    const rw = rows.find(r => r.author === winnerAuthor).rating;
    const rl = rows.find(r => r.author === loserAuthor).rating;
    const { winner: newWinner, loser: newLoser } = calcBattleRatings(rw, rl);
    const delta = newWinner - rw; // 勝者の上がり幅（上限9999で頭打ちの場合は実際に上がった分）
    const now = Math.floor(Date.now() / 1000);
    await client.query(
      "UPDATE battle_stats SET rating = $2, matches = matches + 1, wins = wins + 1, last_played_at = $3 WHERE author = $1",
      [winnerAuthor, newWinner, now]
    );
    await client.query(
      "UPDATE battle_stats SET rating = $2, matches = matches + 1, last_played_at = $3 WHERE author = $1",
      [loserAuthor, newLoser, now]
    );
    await client.query(
      "INSERT INTO battle_matches (winner, loser, winner_rating, loser_rating, played_at) VALUES ($1, $2, $3, $4, $5)",
      [winnerAuthor, loserAuthor, newWinner, newLoser, now]
    );
    await client.query("COMMIT");
    return { winner: { author: winnerAuthor, rating: newWinner }, loser: { author: loserAuthor, rating: newLoser }, delta };
  } catch (e) {
    await client.query("ROLLBACK").catch(() => {});
    throw e;
  } finally {
    client.release();
  }
}

// ─────────────────────────────────────────────
// オンライン対戦のルーム管理とレート精算（CMD=81 / CMD=86）
// ─────────────────────────────────────────────
// CMD=87の認証が有効な時間。仮に1時間としている（要調整であれば変更してください）
const BATTLE_AUTH_VALID_SECONDS = 60 * 60;

const BATTLE_RESULT_TIMEOUT_SECONDS = 10 * 60;               // CMD=81から、この時間以内にCMD=86が来なければ結果なし扱い（レート変動なし）
const BATTLE_DISCONNECT_MULT  = 2;                           // 切断(クリアタイム0)の下がり幅の倍率
const BATTLE_GOAL_LOSS_DIVISOR = 3;                          // ゴールして負けた場合、下がり幅をこの数で割る
const BATTLE_TIE_GAIN_MULT    = 0.5;                         // 同時ゴールの勝者の上がり幅の倍率
const BATTLE_MAX_PLAYERS      = 8;                           // 1ルームの最大人数（不正な人数の弾き用）

/**
 * CMD=81: ルームの参加者を保存して、10分のカウントを始める。
 * すでに「精算前」のルームがあれば上書きしない（再送で参加者の差し替えや時間の延長をされないように）。
 * 精算済みのルームIDは、新しい対戦として登録し直す。
 * 戻り値: 登録したら true、上書きしなかったら false
 */
async function startBattleRoom(roomId, participants) {
  const key = String(roomId);
  await finishBattleRoom(key, null); // 期限切れで未精算なら、先に全員負けで精算する（期限内なら何もしない）
  const now = Math.floor(Date.now() / 1000);
  const { rowCount } = await pool.query(
    `INSERT INTO battle_rooms (room_id, participants, started_at, settled)
     VALUES ($1, $2, $3, FALSE)
     ON CONFLICT (room_id) DO UPDATE
       SET participants = EXCLUDED.participants, started_at = EXCLUDED.started_at, settled = FALSE
       WHERE battle_rooms.settled`,
    [key, JSON.stringify(participants), now]
  );
  return rowCount > 0;
}

/** ルームの状態（ログ用）。未登録なら null。{ participants, startedAt, elapsedSec, settled } */
async function getBattleRoomInfo(roomId) {
  const { rows } = await pool.query(
    "SELECT participants, started_at, settled FROM battle_rooms WHERE room_id = $1", [String(roomId)]
  );
  if (!rows.length) return null;
  const now = Math.floor(Date.now() / 1000);
  return {
    participants: JSON.parse(rows[0].participants),
    startedAt: Number(rows[0].started_at),
    elapsedSec: now - Number(rows[0].started_at),
    settled: !!rows[0].settled,
  };
}

/** 精算前のルームの参加者（職人名の配列）を返す。なければ（未登録・精算済み）null */
async function getActiveBattleRoom(roomId) {
  const { rows } = await pool.query(
    "SELECT participants FROM battle_rooms WHERE room_id = $1 AND NOT settled", [String(roomId)]
  );
  return rows.length ? JSON.parse(rows[0].participants) : null;
}

/**
 * ルームのレートを精算する。1つのルームにつき1回だけ成功する（2回目以降は status:"ignored"）。
 *   results … [{ author, time }]（CMD=86の内容）。null ならタイムアウト（10分過ぎても結果が来なかった）として全員負け。
 * time の意味: 0=切断して退出 / 負の値(-1)=制限時間内にクリアできず / 正の値=クリアまでのtick数（小さいほど速い）
 * ルール:
 *   ・正のtimeがいない、または勝者しかいない → 引き分け（レートも試合数も変えない）
 *   ・勝者 = 正のtimeの最小値の職人（同値は全員勝ち）。それ以外は負け
 *   ・勝者の上がり幅 = 各敗者との1対1の上がり幅(calcBattleDelta)の平均。同時ゴールなら1/2
 *   ・敗者の下がり幅 = 各勝者との1対1の下がり幅の平均。切断(time=0)なら2倍、ゴールしていれば(time>0)3分の1
 *   ・10分経ってもCMD=86が来なかった場合（タイムアウト）、または結果が10分を過ぎて届いた場合は、
 *     結果なし扱いとしてレート・試合数とも変動なし（引き分けと同じ扱い）
 * 戻り値: { status: "settled", outcome: "normal"|"draw"|"timeout", players: [{author, rating, delta}] }
 *         | { status: "ignored" }（未登録・精算済み・期限前のタイムアウト指定）
 *         | { status: "invalid" }（職人名が参加者と一致しない。精算せず、次の正しい結果を待つ）
 */
async function finishBattleRoom(roomId, results) {
  const key = String(roomId);
  const client = await pool.connect();
  try {
    await client.query("BEGIN");
    const { rows: roomRows } = await client.query(
      "SELECT participants, started_at, settled FROM battle_rooms WHERE room_id = $1 FOR UPDATE", [key]
    );
    if (!roomRows.length) { await client.query("ROLLBACK"); return { status: "ignored", reason: "room_not_found" }; }
    if (roomRows[0].settled) { await client.query("ROLLBACK"); return { status: "ignored", reason: "already_settled" }; }
    const participants = JSON.parse(roomRows[0].participants);
    const now = Math.floor(Date.now() / 1000);
    const expired = now - Number(roomRows[0].started_at) >= BATTLE_RESULT_TIMEOUT_SECONDS;

    let timeoutMode = false; // 結果なし（タイムアウト or 期限を過ぎて届いた結果）。レート・試合数とも変動なし
    let timeOf = new Map();
    if (results === null) {
      if (!expired) { await client.query("ROLLBACK"); return { status: "ignored", reason: "not_expired" }; }
      timeoutMode = true;
    } else {
      const names = results.map(r => r.author);
      const sameSet = names.length === participants.length
        && new Set(names).size === names.length
        && participants.every(a => names.includes(a));
      if (!sameSet) { await client.query("ROLLBACK"); return { status: "invalid", expected: participants, received: names }; }
      for (const r of results) timeOf.set(r.author, r.time);
      if (expired) timeoutMode = true; // 10分以上経ってから届いた結果は、結果なし扱い
    }

    // 参加者の行を用意して、職人名の順でロックして現在のレートを読む
    for (const a of participants) {
      await client.query("INSERT INTO battle_stats (author, rating) VALUES ($1, $2) ON CONFLICT (author) DO NOTHING", [a, BATTLE_INITIAL_RATING]);
    }
    const { rows: stat } = await client.query(
      "SELECT author, rating FROM battle_stats WHERE author = ANY($1::text[]) ORDER BY author FOR UPDATE", [participants]
    );
    const before = new Map(stat.map(r => [r.author, r.rating]));

    // 勝者・敗者を決める
    let winners = [], losers = [], outcome;
    if (timeoutMode) {
      outcome = "timeout"; // レート・試合数とも変動なし（下のoutcome !== "draw"の判定にも含める）
    } else {
      const cleared = participants.filter(a => timeOf.get(a) > 0);
      if (!cleared.length) {
        outcome = "draw"; // 全員が -1 または 0
      } else {
        const best = Math.min(...cleared.map(a => timeOf.get(a)));
        winners = cleared.filter(a => timeOf.get(a) === best);
        losers  = participants.filter(a => !winners.includes(a));
        outcome = losers.length ? "normal" : "draw"; // 全員同時ゴール（負けがいない）は引き分け
      }
    }

    // レート変動（timeoutはdrawと同じく変動なし）
    const after = new Map(before);
    if (outcome === "normal") {
      const avg = arr => arr.reduce((x, y) => x + y, 0) / arr.length;
      const tie = winners.length > 1;
      for (const w of winners) {
        let gain = Math.round(avg(losers.map(l => calcBattleDelta(before.get(w), before.get(l)).gain)));
        if (tie) gain = Math.max(1, Math.round(gain * BATTLE_TIE_GAIN_MULT));
        after.set(w, clampBattleRating(before.get(w) + gain));
      }
      for (const l of losers) {
        let loss = Math.round(avg(winners.map(w => calcBattleDelta(before.get(w), before.get(l)).loss)));
        if (timeOf.get(l) === 0) loss *= BATTLE_DISCONNECT_MULT; // 切断のペナルティ
        else if (timeOf.get(l) > 0) loss = Math.max(1, Math.round(loss / BATTLE_GOAL_LOSS_DIVISOR)); // ゴールした敗者は軽減
        after.set(l, clampBattleRating(before.get(l) - loss));
      }
    }

    // 保存（引き分け・タイムアウトは成績を変えない）
    if (outcome !== "draw" && outcome !== "timeout") {
      for (const a of participants) {
        const isWinner = winners.includes(a);
        await client.query(
          "UPDATE battle_stats SET rating = $2, matches = matches + 1, wins = wins + $3, last_played_at = $4 WHERE author = $1",
          [a, after.get(a), isWinner ? 1 : 0, now]
        );
      }
      // 週間勝利数の集計用: 勝者1人につき1行（敗者の列は、敗者のうち職人名が最初の1人を入れる）
      const sortedLosers = [...losers].sort();
      for (const w of winners) {
        await client.query(
          "INSERT INTO battle_matches (winner, loser, winner_rating, loser_rating, played_at) VALUES ($1, $2, $3, $4, $5)",
          [w, sortedLosers[0], after.get(w), after.get(sortedLosers[0]), now]
        );
      }
    }
    await client.query("UPDATE battle_rooms SET settled = TRUE WHERE room_id = $1", [key]);
    await client.query("COMMIT");
    return {
      status: "settled",
      outcome,
      lateResult: results !== null && expired,   // 結果は届いたが、10分を過ぎていたため全員負けにした
      elapsedSec: now - Number(roomRows[0].started_at),
      winners, losers,
      players: participants.map(a => ({ author: a, rating: after.get(a), delta: after.get(a) - before.get(a) })),
    };
  } catch (e) {
    await client.query("ROLLBACK").catch(() => {});
    throw e;
  } finally {
    client.release();
  }
}

/** 10分以上結果が来ていないルームを、全員負けとして精算する。精算した件数を返す */
async function settleExpiredBattleRooms() {
  const cutoff = Math.floor(Date.now() / 1000) - BATTLE_RESULT_TIMEOUT_SECONDS;
  const { rows } = await pool.query(
    "SELECT room_id FROM battle_rooms WHERE NOT settled AND started_at <= $1", [cutoff]
  );
  let n = 0;
  for (const r of rows) {
    try {
      const out = await finishBattleRoom(r.room_id, null);
      if (out.status === "settled") {
        n++;
        console.log(`⏱ [battle] ルーム ${r.room_id}: ${out.elapsedSec}秒経過しても結果(CMD=86)が来なかったため結果なしで精算（レート変動なし） → `
          + out.players.map(p => p.author).join(", "));
      }
    } catch (e) {
      console.error(`バトルルーム(${r.room_id})のタイムアウト精算に失敗:`, e.message);
    }
  }
  return n;
}

/** 精算済みの古いルームを削除する */
async function cleanupOldBattleRooms(retentionDays = 1) {
  const cutoff = Math.floor(Date.now() / 1000) - retentionDays * 24 * 60 * 60;
  await pool.query("DELETE FROM battle_rooms WHERE settled AND started_at < $1", [cutoff]);
}


// ─────────────────────────────────────────────
// オンライン対戦のコース選出（CMD=81）
// ステージデータの構成:
//   先頭から 背景情報(Len) → スクロール情報(Len) → ステージ情報
//   ステージ情報はランレングス圧縮で、3文字のブロックID + 3文字の個数 の繰り返し
//   （例: "1710259100307013" → 背景7, スクロール0, ブロック259が100個, ブロック307が13個）
// ブロックID 001 と 259 は空気。空気以外のブロック数が SELECTABLE_MIN_BLOCKS を超えるコースだけを選出対象にする。
// 判定はCMD=81を受けるたびに行うと重いので、あらかじめ計算して courses.selectable / block_count に保持する。
//   ・投稿時は未判定(NULL)で保存される
//   ・judgeUnjudgedCourses() を5分ごとに呼んで、未判定のコースだけを判定する
// ─────────────────────────────────────────────
const SELECTABLE_MIN_BLOCKS = parseInt(process.env.SELECTABLE_MIN_BLOCKS || "300", 10); // 「超えている」コースが選出対象
const AIR_BLOCK_IDS = new Set(["001", "259"]);

/**
 * ステージデータの、空気以外のブロック数を数える。形式が不正なら null を返す。
 */
function countNonAirBlocks(stageData) {
  if (typeof stageData !== "string") return null;
  let pos = 0;
  for (let i = 0; i < 2; i++) { // 背景情報(Len)・スクロール情報(Len)を読み飛ばす
    const len = parseInt(stageData[pos], 10);
    if (!Number.isInteger(len) || len < 1) return null;
    pos += 1 + len;
  }
  const body = stageData.slice(pos);
  if (!/^[0-9]*$/.test(body) || body.length % 6 !== 0) return null;
  let total = 0;
  for (let i = 0; i < body.length; i += 6) {
    if (AIR_BLOCK_IDS.has(body.slice(i, i + 3))) continue;
    total += parseInt(body.slice(i + 3, i + 6), 10);
  }
  return total;
}

/** 未判定(selectable IS NULL)のコースだけを判定して保存する。戻り値: { judged, selectable } */
async function judgeUnjudgedCourses(batchSize = 200) {
  let judged = 0, selectable = 0;
  for (;;) {
    const { rows } = await pool.query(
      "SELECT id, stage_data FROM courses WHERE selectable IS NULL ORDER BY posted_at ASC LIMIT $1", [batchSize]
    );
    if (!rows.length) break;
    const ids = [], counts = [], flags = [];
    for (const r of rows) {
      const n = countNonAirBlocks(r.stage_data); // 形式が不正なら null（選出不可として判定済みにする）
      ids.push(r.id);
      counts.push(n);
      flags.push(n !== null && n > SELECTABLE_MIN_BLOCKS);
    }
    await pool.query(
      `UPDATE courses c SET block_count = d.n, selectable = d.f
       FROM (SELECT unnest($1::text[]) AS id, unnest($2::int[]) AS n, unnest($3::boolean[]) AS f) d
       WHERE c.id = d.id`,
      [ids, counts, flags]
    );
    judged += rows.length;
    selectable += flags.filter(Boolean).length;
    await new Promise(r => setImmediate(r)); // 大量にあっても他の処理を止めないよう、バッチごとに譲る
  }
  return { judged, selectable };
}

/** 基準数(SELECTABLE_MIN_BLOCKS)を変えた場合に、判定済みのコースの selectable を保存済みのブロック数から更新し直す */
async function applySelectableThreshold() {
  const { rowCount } = await pool.query(
    `UPDATE courses SET selectable = (block_count > $1)
     WHERE block_count IS NOT NULL AND selectable IS DISTINCT FROM (block_count > $1)`,
    [SELECTABLE_MIN_BLOCKS]
  );
  return rowCount;
}

// ─────────────────────────────────────────────
// オンライン対戦のユーザー認証（CMD=87）と、未認証の職人の実績リセット
// ─────────────────────────────────────────────

/** 職人名(author)を認証済みとして記録する（CMD=87）。既に認証済みでも時刻を更新する */
async function recordAuthentication(author) {
  const now = Math.floor(Date.now() / 1000);
  await pool.query(
    `INSERT INTO battle_auth (author, authenticated_at) VALUES ($1, $2)
     ON CONFLICT (author) DO UPDATE SET authenticated_at = EXCLUDED.authenticated_at`,
    [author, now]
  );
}

/** authors のうち、認証されていない（一度もCMD=87を送っていない、または期限切れの）職人名を返す */
async function getUnauthenticatedAuthors(authors) {
  if (!authors.length) return [];
  const cutoff = Math.floor(Date.now() / 1000) - BATTLE_AUTH_VALID_SECONDS;
  const { rows } = await pool.query(
    "SELECT author FROM battle_auth WHERE author = ANY($1::text[]) AND authenticated_at > $2",
    [authors, cutoff]
  );
  const authed = new Set(rows.map(r => r.author));
  return authors.filter(a => !authed.has(a));
}

/** 失効してから十分時間が経った認証記録を削除する（単なる掃除。失効の判定自体には影響しない） */
async function cleanupOldBattleAuth(retentionDays = 1) {
  const cutoff = Math.floor(Date.now() / 1000) - Math.max(retentionDays * 24 * 60 * 60, BATTLE_AUTH_VALID_SECONDS);
  await pool.query("DELETE FROM battle_auth WHERE authenticated_at < $1", [cutoff]);
}

// オンライン対戦(CMD=81)のコース選出で使う、同時実行を直列化するためのロックID（適当な固定値でよい）
const BATTLE_COURSE_PICK_LOCK = 849102;

/**
 * 選出可能なコースから、まだ一度も選ばれていないものをランダムに1つ選んでコースIDを返す（なければ null）。
 * 選出可能なコースが「一度も選ばれていないもの」だけでは無くなった場合（全て出尽くした場合）は、
 * 履歴を空にしてから選び直す（以後、また一通り出尽くすまで同じコースは選ばれない）。
 * 選んだコースは battle_course_history に記録するので、サーバーを再起動しても履歴は保持される。
 */
async function pickRandomSelectableCourse() {
  const client = await pool.connect();
  try {
    await client.query("BEGIN");
    // 複数のリクエストが同時に来ても、選出と履歴への記録を順番に行う（コースの重複選出や二重INSERTを防ぐ）
    await client.query("SELECT pg_advisory_xact_lock($1)", [BATTLE_COURSE_PICK_LOCK]);

    let { rows } = await client.query(
      `SELECT c.id FROM courses c
       WHERE c.selectable AND NOT EXISTS (SELECT 1 FROM battle_course_history h WHERE h.course_id = c.id)
       ORDER BY RANDOM() LIMIT 1`
    );
    let resetCount = null;
    if (!rows.length) {
      // 未選出のコースがない → 選出可能なコース自体がないのか、全て出尽くしたのかを区別する
      const { rows: any } = await client.query("SELECT 1 FROM courses WHERE selectable LIMIT 1");
      if (!any.length) { await client.query("ROLLBACK"); return null; }
      const { rowCount } = await client.query("DELETE FROM battle_course_history");
      resetCount = rowCount;
      ({ rows } = await client.query("SELECT id FROM courses WHERE selectable ORDER BY RANDOM() LIMIT 1"));
      if (!rows.length) { await client.query("ROLLBACK"); return null; }
    }
    const courseId = rows[0].id;
    await client.query(
      "INSERT INTO battle_course_history (course_id, selected_at) VALUES ($1, $2) ON CONFLICT (course_id) DO NOTHING",
      [courseId, Math.floor(Date.now() / 1000)]
    );
    await client.query("COMMIT");
    if (resetCount !== null) console.log(`🔄 [battle] 選出可能な全コース(${resetCount}件)が出尽くしたため、オンライン対戦のコース選出履歴をリセットしました`);
    return courseId;
  } catch (e) {
    await client.query("ROLLBACK").catch(() => {});
    throw e;
  } finally {
    client.release();
  }
}

async function courseExists(courseId) {
  const { rows } = await pool.query("SELECT 1 FROM courses WHERE id = $1", [courseId]);
  return rows.length > 0;
}

// ── ルームごとのコース（CMD=81）──
// 同じルームの2人に同じコースを返すため、ルーム識別IDごとに選んだコースを一定時間覚えておく。
const BATTLE_ROOM_TTL_MS = 30 * 60 * 1000; // 同じルームIDには、この時間は同じコースを返す
const BATTLE_ROOM_MAX    = 20000;          // 覚えておくルーム数の上限（超えたら古いものから忘れる）
const battleRoomCourses  = new Map();      // roomId -> { courseId, expires }

/** ルームのコースIDを返す。なければ選出して覚える。選出できるコースがなければ null */
async function getBattleRoomCourse(roomId) {
  const key = String(roomId);
  const now = Date.now();
  const entry = battleRoomCourses.get(key);
  if (entry && now < entry.expires && await courseExists(entry.courseId)) return entry.courseId;
  const courseId = await pickRandomSelectableCourse();
  if (!courseId) return null;
  battleRoomCourses.delete(key); // 入れ直して、新しい順に並べ直す
  battleRoomCourses.set(key, { courseId, expires: now + BATTLE_ROOM_TTL_MS });
  while (battleRoomCourses.size > BATTLE_ROOM_MAX) battleRoomCourses.delete(battleRoomCourses.keys().next().value);
  return courseId;
}

/**
 * ルームのコースIDを返す（CMD=85用）。getBattleRoomCourseと違い、なければ新しく選出せず null を返す。
 * 取得に失敗した人に、他の参加者と違うコースを渡してしまわないため。
 */
async function peekBattleRoomCourse(roomId) {
  const entry = battleRoomCourses.get(String(roomId));
  if (!entry || Date.now() >= entry.expires) return null;
  return (await courseExists(entry.courseId)) ? entry.courseId : null;
}

/** 期限切れのルームを忘れる */
function pruneBattleRoomCourses() {
  const now = Date.now();
  for (const [k, e] of battleRoomCourses) if (now >= e.expires) battleRoomCourses.delete(k);
}

/** server_settingsから値を読む（なければnull） */
async function getServerSetting(key) {
  const { rows } = await pool.query("SELECT value FROM server_settings WHERE key = $1", [key]);
  return rows.length ? rows[0].value : null;
}

/** server_settingsに値を書く（運用スクリプト等からの利用を想定。通常はSupabaseのテーブルエディタで直接編集すればよい） */
async function setServerSetting(key, value) {
  await pool.query(
    `INSERT INTO server_settings (key, value) VALUES ($1, $2)
     ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value`,
    [key, String(value)]
  );
}

module.exports = {
  initDB, pool,
  saveCourse, getCourseById,
  getRandomCourses, getWeeklyRanking, getAllTimeRanking,
  searchByCourseId, searchByAuthor, getNewArrivalCourses,
  incrementPlay, incrementPlayBy, incrementAttempt, incrementClear, addLike,
  resetWeeklyLikes, deleteOldLikes, minutesSince2000, countRecentLikesForAuthor,
  upsertNotification, getAndDeleteNotification,
  banUser, isUserBanned, deleteCourse, getStats,
  isOfficialMaker,
  getMakerRankingWeek, getMakerRankingAllTime, getMakerInfo, getOfficialMakers,
  getLatestAnnouncement,
  isAuthorConfirmed, isAuthorUsedBeforeCutoff, hasUsernameUsedAuthorBeforeCutoff,
  getMakerStatus, registerMakerConfirmed, registerMakerPending, verifyMakerPassword, hasRegisteredToday, hasReachedMakerRegisterLimit,
  listPendingMakers, approvePendingMaker, rejectPendingMaker,
  calcMakerPointAllTime, calcMakerPointWeekly,

  getBusinessDayForRecording, getBusinessDayForDisplay,
  recordDailyActiveUser, countDailyActiveUsers, cleanupOldDailyActiveUsers,

  detectAndCleanSuspiciousLikes, listLikeFraudIncidents,
  isCmdDisabled, listDisabledCmds, addDisabledCmd, removeDisabledCmd,
  getBypassInfo, getBypassUsername, issueBypassUsername, clearBypassUsername,
  listCoursesByDisposableLikers,
  getRecommendedCourses,
  listAuthorLikerSummary, listLikersForAuthor, purgeSuspiciousLikesForAuthor,
  autoPurgeSuspiciousLikes,
  purgeDuplicateLikes, autoPurgeDuplicateLikes,
  listIncidentDeletedLikes, restoreDeletedLikes, cleanupOldDeletedLikes,
  resetAuthorLikes, getIncidentBaseCounts,
  addOnlineTime, getOnlineTimeRanking, cleanupOldOnlineTime, findPurpleAuthor, analyzePurpleCandidates, computeAuthorColors, recordMakerLogin, cleanupOldLoginRecords,
  loadOnlinePeaks, trackOnlinePeak, getOnlinePeaks, cleanupOldOnlinePeaks,
  countWeeklyActiveUsers, countRegisteredMakers,
  getBattleRank, getOnlineMakerInfo, recordBattleResult, calcBattleRatings, calcBattleDelta,
  BATTLE_MAX_PLAYERS, startBattleRoom, getBattleRoomInfo, getActiveBattleRoom, finishBattleRoom, settleExpiredBattleRooms, cleanupOldBattleRooms,
  recordAuthentication, getUnauthenticatedAuthors, cleanupOldBattleAuth, BATTLE_AUTH_VALID_SECONDS,
  getServerSetting, setServerSetting,
  getPlaytimeRanking, getMakerDetail, getCoursesTableSize,
  checkMakerLogin, isMakerLocked, submitCourseApplication, listApplicationsByAuthor, hasAppliedToday,
  listCourseApplications, getApplicationStageData, reviewCourseApplication, APPLICATION_STATUSES,
  APPLICATION_COMMENT_MAX, APPLICATION_TITLE_MAX,
  getRankingExcludedMakers, addRankingExcludedMaker, removeRankingExcludedMaker,
  getBattleRankingWeek, getBattleRankingAll, cleanupOldBattleMatches, getBattleCounts,
  countNonAirBlocks, judgeUnjudgedCourses, applySelectableThreshold,
  pickRandomSelectableCourse, getBattleRoomCourse, peekBattleRoomCourse, pruneBattleRoomCourses,
};

"""聊天记忆的持久化层。

三张表分工：
  msg    —— 每群保留最近 40 条，以及等待提取长期记忆的消息
  person —— 群友档案。uid 是主键，昵称只是会变的属性，旧名进 aka
  memory —— 提炼出来的长期记忆，只关联 uid，不存昵称

设计要点：记忆条目的 content 里人名存成 @{uid} 占位符，渲染时再换成
当前昵称。这样群友改名之后，旧记忆里的名字也跟着变。
"""

from __future__ import annotations

import json
import re
import sqlite3
import time
from pathlib import Path

DB_PATH = Path(__file__).resolve().parent / "memory.db"

# 每群保留多少条原文当重启缓冲
MSG_KEEP = 40

_conn: sqlite3.Connection | None = None

SCHEMA = """
CREATE TABLE IF NOT EXISTS msg(
    id   INTEGER PRIMARY KEY AUTOINCREMENT,
    gid  INTEGER NOT NULL,
    uid  INTEGER NOT NULL,
    nick TEXT,
    text TEXT NOT NULL,
    ts   INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_msg_gid ON msg(gid, ts);
CREATE TABLE IF NOT EXISTS memory_cursor(gid INTEGER PRIMARY KEY, last_id INTEGER NOT NULL);

CREATE TABLE IF NOT EXISTS person(
    uid        INTEGER PRIMARY KEY,
    nick       TEXT,
    aka        TEXT,
    first_seen INTEGER,
    last_seen  INTEGER,
    msg_count  INTEGER DEFAULT 0
);

CREATE TABLE IF NOT EXISTS memory(
    id      INTEGER PRIMARY KEY AUTOINCREMENT,
    gid     INTEGER NOT NULL,
    uid     INTEGER DEFAULT 0,
    kind    TEXT,
    content TEXT NOT NULL,
    ts      INTEGER NOT NULL,
    weight  REAL DEFAULT 0.5,
    used_at INTEGER DEFAULT 0
);
CREATE INDEX IF NOT EXISTS idx_mem_gid ON memory(gid, uid);

-- 视频转写缓存：同一个视频只跑一次 ASR
CREATE TABLE IF NOT EXISTS video(
    vid        TEXT PRIMARY KEY,      -- B站用 bvid，其它平台用 "平台:id"
    title      TEXT,
    up         TEXT,
    seconds    INTEGER DEFAULT 0,
    transcript TEXT,
    ts         INTEGER NOT NULL
);

-- 对话历史：进程重启后还能接上「你们刚说到哪」
CREATE TABLE IF NOT EXISTS turn(
    id      INTEGER PRIMARY KEY AUTOINCREMENT,
    sid     TEXT NOT NULL,            -- 会话键：g<群号>u<QQ> / p<QQ>
    gid     INTEGER DEFAULT 0,
    uid     INTEGER DEFAULT 0,
    role    TEXT NOT NULL,            -- user / assistant
    content TEXT NOT NULL,
    ts      INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_turn_sid ON turn(sid, id);

-- 群聊风格学习保留完整文字，独立于近期消息缓冲。
CREATE TABLE IF NOT EXISTS style_message(
    id      INTEGER PRIMARY KEY AUTOINCREMENT,
    gid     INTEGER NOT NULL,
    mid     TEXT NOT NULL,
    uid     INTEGER NOT NULL,
    text    TEXT NOT NULL,
    quoted  TEXT NOT NULL,
    ts      INTEGER NOT NULL,
    UNIQUE(gid, mid)
);
CREATE INDEX IF NOT EXISTS idx_style_message_gid ON style_message(gid, id);
CREATE INDEX IF NOT EXISTS idx_style_message_gid_ts ON style_message(gid, ts, id);

CREATE TABLE IF NOT EXISTS style_profile(
    gid      INTEGER PRIMARY KEY,
    last_id  INTEGER NOT NULL,
    traits   TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS style_example(
    gid      INTEGER NOT NULL,
    mid      TEXT NOT NULL,
    prompt   TEXT NOT NULL,
    answer   TEXT NOT NULL,
    ts       INTEGER NOT NULL,
    PRIMARY KEY(gid, mid)
);

-- 保留现有记忆和之后被覆盖、淘汰的版本。
CREATE TABLE IF NOT EXISTS memory_archive(
    original_id INTEGER, gid INTEGER, uid INTEGER, kind TEXT, content TEXT,
    ts INTEGER, weight REAL, used_at INTEGER,
    UNIQUE(original_id, content, ts)
);
INSERT OR IGNORE INTO memory_archive SELECT id,gid,uid,kind,content,ts,weight,used_at FROM memory;
CREATE TRIGGER IF NOT EXISTS archive_memory_update BEFORE UPDATE OF content ON memory BEGIN
    INSERT OR IGNORE INTO memory_archive VALUES(OLD.id,OLD.gid,OLD.uid,OLD.kind,OLD.content,OLD.ts,OLD.weight,OLD.used_at);
END;
CREATE TRIGGER IF NOT EXISTS archive_memory_delete BEFORE DELETE ON memory BEGIN
    INSERT OR IGNORE INTO memory_archive VALUES(OLD.id,OLD.gid,OLD.uid,OLD.kind,OLD.content,OLD.ts,OLD.weight,OLD.used_at);
END;
CREATE TABLE IF NOT EXISTS memory_preserved(original_id INTEGER PRIMARY KEY);
CREATE TABLE IF NOT EXISTS memory_review(
    memory_id INTEGER PRIMARY KEY,
    status TEXT NOT NULL CHECK(status IN ('archived','merged','pending')),
    reason TEXT NOT NULL,
    target TEXT NOT NULL DEFAULT ''
);
CREATE TABLE IF NOT EXISTS memory_evidence(
    memory_id INTEGER NOT NULL, message_id INTEGER NOT NULL,
    uid INTEGER NOT NULL, ts INTEGER NOT NULL, excerpt TEXT NOT NULL,
    PRIMARY KEY(memory_id, message_id)
);
CREATE TABLE IF NOT EXISTS group_meme(
    id INTEGER PRIMARY KEY, gid INTEGER NOT NULL, term TEXT NOT NULL,
    aliases TEXT NOT NULL, meaning TEXT NOT NULL, usage TEXT NOT NULL,
    prompt TEXT NOT NULL, answer TEXT NOT NULL, status TEXT NOT NULL,
    last_id INTEGER NOT NULL, evidence TEXT NOT NULL,
    UNIQUE(gid, term)
);
CREATE TABLE IF NOT EXISTS group_meme_revision(
    id INTEGER PRIMARY KEY, card_id INTEGER NOT NULL, source_id INTEGER NOT NULL,
    data TEXT NOT NULL, UNIQUE(card_id, source_id)
);
CREATE TABLE IF NOT EXISTS group_meme_cursor(gid INTEGER PRIMARY KEY, last_id INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS group_meme_example(
    card_id INTEGER NOT NULL, source_id INTEGER NOT NULL, prompt TEXT NOT NULL,
    answer TEXT NOT NULL, UNIQUE(card_id,source_id,prompt)
);
CREATE TABLE IF NOT EXISTS group_meme_check(
    id INTEGER PRIMARY KEY, gid INTEGER NOT NULL, term TEXT NOT NULL,
    ts INTEGER NOT NULL, passed INTEGER NOT NULL, detail TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS group_meme_manual_index(
    memory_id INTEGER PRIMARY KEY,
    content TEXT NOT NULL,
    terms TEXT NOT NULL
);
CREATE VIEW IF NOT EXISTS group_meme_manual AS
    SELECT m.id AS memory_id, m.gid, m.content, m.ts, i.terms
    FROM memory m LEFT JOIN group_meme_manual_index i
        ON i.memory_id=m.id AND i.content=m.content
    WHERE m.kind='meme' AND NOT EXISTS(
        SELECT 1 FROM memory_review r WHERE r.memory_id=m.id
    );
CREATE TABLE IF NOT EXISTS memory_vec(
    memory_id    INTEGER PRIMARY KEY,
    model        TEXT NOT NULL,
    content_hash TEXT NOT NULL,
    dim          INTEGER NOT NULL,
    vec          BLOB NOT NULL,
    updated_at   INTEGER NOT NULL
);
"""


def connect() -> sqlite3.Connection:
    global _conn
    if _conn is None:
        _conn = sqlite3.connect(DB_PATH, check_same_thread=False)
        _conn.row_factory = sqlite3.Row
        _conn.executescript(SCHEMA)
        _conn.commit()
    return _conn


def close() -> None:
    global _conn
    if _conn is not None:
        try:
            _conn.close()
        except sqlite3.Error:
            pass
        _conn = None


# ---------- 原文缓冲 ----------

def save_msg(gid: int, uid: int, nick: str, text: str, ts: int | None = None, *,
             await_memory_review: bool = False) -> None:
    """写聊天缓冲，等待提取的消息保留到处理完成。"""
    if not gid or not text:
        return
    ts = ts or int(time.time())
    db = connect()
    with db:
        db.execute("INSERT INTO msg(gid, uid, nick, text, ts) VALUES(?,?,?,?,?)",
                   (gid, uid, nick or "", text[:500], ts))
        _prune_msg(db, gid, await_memory_review)


def _prune_msg(db: sqlite3.Connection, gid: int, keep_unprocessed: bool) -> None:
    db.execute(
        "DELETE FROM msg WHERE gid=? AND id NOT IN "
        "(SELECT id FROM msg WHERE gid=? ORDER BY id DESC LIMIT ?) "
        "AND (?=0 OR id<=COALESCE((SELECT last_id FROM memory_cursor WHERE gid=?),0))",
        (gid, gid, MSG_KEEP, keep_unprocessed, gid))


def memory_batch(gid: int, size: int) -> list[dict]:
    rows = connect().execute(
        "SELECT id,uid,text,ts FROM msg WHERE gid=? AND id>"
        "COALESCE((SELECT last_id FROM memory_cursor WHERE gid=?),0) ORDER BY id LIMIT ?",
        (gid, gid, size))
    return [dict(row) for row in rows]


def finish_memory_batch(gid: int, last_id: int) -> None:
    with connect() as db:
        db.execute(
            "INSERT INTO memory_cursor VALUES(?,?) ON CONFLICT(gid) DO UPDATE "
            "SET last_id=MAX(last_id,excluded.last_id)", (gid, last_id))
        _prune_msg(db, gid, True)


def recent_msgs(gid: int, limit: int = MSG_KEEP) -> list[dict]:
    """按时间正序返回，方便直接当聊天记录用。"""
    rows = connect().execute(
        "SELECT id, uid, nick, text, ts FROM msg WHERE gid=? ORDER BY id DESC LIMIT ?",
        (gid, limit)).fetchall()
    return [dict(r) for r in reversed(rows)]


def save_style_message(gid: int, mid: str, uid: int, text: str,
                       quoted: str, ts: int | None = None) -> int | None:
    with connect() as db:
        saved = db.execute(
            "INSERT OR IGNORE INTO style_message(gid, mid, uid, text, quoted, ts) "
            "VALUES(?,?,?,?,?,?)",
            (gid, mid, uid, text, quoted, ts or int(time.time())),
        )
        return saved.lastrowid if saved.rowcount else None


def group_messages_before(gid: int, before: int, since: int, limit: int) -> list[dict]:
    """取同群在指定时间内的文字原话，较新的放前面。"""
    rows = connect().execute(
        "SELECT uid,text,ts FROM style_message WHERE gid=? AND ts<? AND ts>=? "
        "ORDER BY ts DESC,id DESC LIMIT ?", (gid, before, since, limit))
    return [dict(row) for row in rows]


def style_profile(gid: int) -> str:
    row = connect().execute("SELECT traits FROM style_profile WHERE gid=?", (gid,)).fetchone()
    return row["traits"] if row else ""


def style_batch(gid: int, size: int) -> list[dict]:
    rows = connect().execute(
        "SELECT id, uid, text, quoted FROM style_message WHERE gid=? "
        "AND id > COALESCE((SELECT last_id FROM style_profile WHERE gid=?), 0) "
        "ORDER BY id LIMIT ?",
        (gid, gid, size),
    ).fetchall()
    return [dict(row) for row in rows]


def save_style_profile(gid: int, last_id: int, traits: str) -> None:
    with connect() as db:
        db.execute(
            "INSERT INTO style_profile(gid,last_id,traits) VALUES(?,?,?) "
            "ON CONFLICT(gid) DO UPDATE SET last_id=excluded.last_id, traits=excluded.traits "
            "WHERE excluded.last_id > style_profile.last_id",
            (gid, last_id, traits),
        )


def save_style_example(gid: int, mid: str, prompt: str, answer: str) -> bool:
    with connect() as db:
        result = db.execute(
            "INSERT OR IGNORE INTO style_example(gid,mid,prompt,answer,ts) VALUES(?,?,?,?,?)",
            (gid, mid, prompt, answer, int(time.time())),
        )
        return result.rowcount > 0


def style_examples(gid: int, limit: int = 60) -> list[dict]:
    rows = connect().execute(
        "SELECT prompt, answer FROM style_example WHERE gid=? ORDER BY ts DESC, rowid DESC LIMIT ?",
        (gid, limit),
    ).fetchall()
    return [dict(row) for row in rows]


def prompt_for_reply(gid: int, answer: str) -> str:
    """从近期对话里找出拆分回复对应的问题。"""
    row = connect().execute(
        "SELECT (SELECT u.content FROM turn AS u WHERE u.sid=a.sid AND u.id<a.id "
        "AND u.role='user' ORDER BY u.id DESC LIMIT 1) AS prompt "
        "FROM (SELECT id,sid,content FROM turn WHERE gid=? AND role='assistant' "
        "ORDER BY id DESC LIMIT 60) AS a WHERE instr(a.content,?)>0 "
        "ORDER BY a.id DESC LIMIT 1",
        (gid, answer),
    ).fetchone()
    return (row["prompt"] or "") if row else ""


# ---------- 对话历史 ----------
# 以前 history 只在内存里，进程一重启就断片：她记得群里发生过什么，
# 不记得自己上一句说过什么。落一张表就能接上。

TURN_KEEP = 32          # 每个会话留多少条（= 16 轮）


def save_turn(sid: str, role: str, content: str,
              gid: int = 0, uid: int = 0, keep: int = TURN_KEEP) -> None:
    if not sid or not content:
        return
    db = connect()
    db.execute(
        "INSERT INTO turn(sid, gid, uid, role, content, ts) VALUES(?,?,?,?,?,?)",
        (sid, int(gid or 0), int(uid or 0), role, content[:4000], int(time.time())))
    db.execute(
        "DELETE FROM turn WHERE sid=? AND id NOT IN "
        "(SELECT id FROM turn WHERE sid=? ORDER BY id DESC LIMIT ?)",
        (sid, sid, keep))
    db.commit()


def recent_turns(sid: str, limit: int = TURN_KEEP) -> list[dict]:
    """按时间正序返回 [{'role','content'}]，直接塞进 messages 用。"""
    if not sid:
        return []
    rows = connect().execute(
        "SELECT role, content FROM turn WHERE sid=? ORDER BY id DESC LIMIT ?",
        (sid, limit)).fetchall()
    return [{"role": r["role"], "content": r["content"]} for r in reversed(rows)]


def recent_group_replies(gid: int, scope_prefix: str) -> list[str]:
    rows = connect().execute(
        "SELECT content FROM turn WHERE gid=? AND role='assistant' "
        "AND substr(sid,1,?)=? ORDER BY id DESC LIMIT 10",
        (gid, len(scope_prefix), scope_prefix),
    ).fetchall()
    return [row["content"] for row in rows]


def clear_turns(sid: str) -> int:
    if not sid:
        return 0
    db = connect()
    n = db.execute("DELETE FROM turn WHERE sid=?", (sid,)).rowcount
    db.commit()
    return n


def ping() -> str:
    """自检用：库在哪、各表多少行。"""
    db = connect()
    parts = []
    for t in ("msg", "person", "memory", "turn"):
        n = db.execute(f"SELECT COUNT(*) FROM {t}").fetchone()[0]
        parts.append(f"{t}={n}")
    return f"{DB_PATH.name} " + " ".join(parts)


# ---------- 群友档案 ----------

def touch_person(uid: int, nick: str, ts: int | None = None) -> None:
    """登记/更新一个人。改名了就把旧名塞进 aka。"""
    if not uid:
        return
    ts = ts or int(time.time())
    nick = (nick or "").strip()[:40]
    db = connect()
    row = db.execute("SELECT nick, aka FROM person WHERE uid=?", (uid,)).fetchone()

    if row is None:
        db.execute(
            "INSERT INTO person(uid, nick, aka, first_seen, last_seen, msg_count) "
            "VALUES(?,?,?,?,?,1)",
            (uid, nick, json.dumps([], ensure_ascii=False), ts, ts))
    else:
        aka = []
        try:
            aka = [a for a in json.loads(row["aka"] or "[]") if a]
        except (json.JSONDecodeError, TypeError):
            pass
        old = row["nick"] or ""
        if nick and old and nick != old and old not in aka:
            aka.append(old)
            aka = aka[-5:]
        db.execute(
            "UPDATE person SET nick=?, aka=?, last_seen=?, msg_count=msg_count+1 "
            "WHERE uid=?",
            (nick or old, json.dumps(aka, ensure_ascii=False), ts, uid))
    db.commit()


def nick_index() -> dict[str, int]:
    """昵称和所有别名 -> uid。用于把文本里的人名反查成 QQ 号。"""
    out: dict[str, int] = {}
    for row in connect().execute("SELECT uid, nick, aka FROM person").fetchall():
        names = [row["nick"] or ""]
        try:
            names += [a for a in json.loads(row["aka"] or "[]") if a]
        except (json.JSONDecodeError, TypeError):
            pass
        for n in names:
            n = n.strip()
            # 太短的名字（"猫""小"）做反向替换会误伤
            if len(n) >= 2 and n not in out:
                out[n] = row["uid"]
    return out


def person_info(uids: list[int]) -> dict[int, dict]:
    if not uids:
        return {}
    marks = ",".join("?" * len(uids))
    rows = connect().execute(
        f"SELECT uid, nick, aka, msg_count FROM person WHERE uid IN ({marks})",
        list(uids)).fetchall()
    return {r["uid"]: dict(r) for r in rows}


def nick_of(uid: int) -> str:
    row = connect().execute("SELECT nick FROM person WHERE uid=?", (uid,)).fetchone()
    return (row["nick"] if row else "") or str(uid)


# ---------- 记忆条目 ----------

PLACEHOLDER = re.compile(r"@\{(\d+)\}")


def link_names(text: str, index: dict[str, int] | None = None) -> str:
    """把文本里的人名换成 @{uid}。长名字优先，避免「朴」先吃掉「朴俞喆」。"""
    index = nick_index() if index is None else index
    for name in sorted(index, key=len, reverse=True):
        if name in text:
            text = text.replace(name, f"@{{{index[name]}}}")
    return text


def render_names(text: str) -> str:
    """@{uid} -> 当前昵称(uid)。名字变了这里自动跟着变。"""
    def repl(m: re.Match) -> str:
        uid = int(m.group(1))
        return f"{nick_of(uid)}({uid})"
    return PLACEHOLDER.sub(repl, text)


_ACTIVE_MEMORY = "NOT EXISTS (SELECT 1 FROM memory_review WHERE memory_id=memory.id)"
_AUTO_MEMORY_PENDING = "自动提取，待人工审核"
_AUTO_MEMORY_ARCHIVED = "自动提取，已手动归档"


def add_memory(gid: int, uid: int, kind: str, content: str,
               weight: float = 0.5, ts: int | None = None, *,
               source: dict | None = None, pending: bool = False) -> bool:
    content = (content or "").strip()[:200]
    if not content:
        return False
    ts = ts or int(time.time())
    db = connect()
    with db:
        if pending:
            db.execute("BEGIN IMMEDIATE")
        # 候选与保留、待确认和归档的同内容条目合用，保留现有审核决定。
        state_filter = "" if pending else f" AND {_ACTIVE_MEMORY}"
        # 保存依据，原消息离开短期缓冲后仍可核对。
        row = db.execute(
            "SELECT id FROM memory WHERE gid=? AND uid=? AND kind=? AND content=?"
            + state_filter + " ORDER BY " + _ACTIVE_MEMORY + " DESC, id DESC LIMIT 1",
            (gid, uid, kind, content)).fetchone()
        if source and not pending:
            # 重叠批次可能重复提炼同一句话，避免换个措辞再存一条。
            if db.execute(
                "SELECT 1 FROM memory_evidence WHERE message_id=? AND uid=?",
                (source["id"], source["uid"])).fetchone():
                return False
        if row:
            memory_id = row["id"]
        else:
            memory_id = db.execute(
                "INSERT INTO memory(gid, uid, kind, content, ts, weight) VALUES(?,?,?,?,?,?)",
                (gid, uid, kind, content, ts, weight)).lastrowid
            if pending:
                db.execute("INSERT INTO memory_review(memory_id,status,reason) VALUES(?,'pending',?)",
                           (memory_id, _AUTO_MEMORY_PENDING))
        if source:
            db.execute("INSERT OR IGNORE INTO memory_evidence VALUES(?,?,?,?,?)",
                       (memory_id, source["id"], source["uid"], source["ts"], source["text"]))
    return row is None


def list_group_memories(gid: int, review_status: str | None = None, *,
                        local: bool = True) -> list[tuple[int, str]]:
    if review_status is None:
        rows = connect().execute(
            f"SELECT id, content FROM memory WHERE gid=? AND {_ACTIVE_MEMORY} ORDER BY id", (gid,))
    else:
        rows = connect().execute(
            "SELECT m.id, m.content FROM memory m JOIN memory_review r ON r.memory_id=m.id "
            "WHERE m.gid=? AND r.status=? AND (? OR r.reason NOT IN (?,?)) ORDER BY m.id",
            (gid, review_status, local, _AUTO_MEMORY_PENDING, _AUTO_MEMORY_ARCHIVED))
    return [(row["id"], row["content"]) for row in rows]


def restore_group_memory(gid: int, memory_id: int, *,
                         previous: str | None = None, status: str | None = None,
                         local: bool = True) -> str | None:
    with connect() as db:
        changed = db.execute(
            "DELETE FROM memory_review WHERE memory_id=? AND status IN ('archived','pending') "
            "AND (? IS NULL OR status=?) "
            "AND (? OR reason NOT IN (?,?)) "
            "AND EXISTS(SELECT 1 FROM memory WHERE id=memory_id AND gid=? "
            "AND (? IS NULL OR content=?))",
            (memory_id, status, status, local, _AUTO_MEMORY_PENDING, _AUTO_MEMORY_ARCHIVED,
             gid, previous, previous))
        if not changed.rowcount:
            return None
        row = db.execute("SELECT kind FROM memory WHERE id=?", (memory_id,)).fetchone()
        return row["kind"] or ""


def archive_group_memory(gid: int, memory_id: int, previous: str, *, status: str = "active") -> bool:
    with connect() as db:
        if status == "pending":
            return bool(db.execute(
                "UPDATE memory_review SET status='archived', "
                "reason=CASE WHEN reason=? THEN ? ELSE '本地手动归档' END "
                "WHERE memory_id=? AND status='pending' "
                "AND EXISTS(SELECT 1 FROM memory WHERE id=memory_id AND gid=? AND content=?)",
                (_AUTO_MEMORY_PENDING, _AUTO_MEMORY_ARCHIVED, memory_id, gid, previous)).rowcount)
        return bool(db.execute(
            "INSERT INTO memory_review(memory_id,status,reason) "
            "SELECT id,'archived','本地手动归档' FROM memory "
            f"WHERE gid=? AND id=? AND content=? AND {_ACTIVE_MEMORY}",
            (gid, memory_id, previous)).rowcount)


def edit_group_memory(gid: int, memory_id: int, previous: str, content: str | None, *,
                      review_status: str | None = None) -> bool:
    """按查询时的 ID 和内容修改，避免覆盖其他人刚改过的条目。"""
    with connect() as db:
        if content is None:
            changed = db.execute(
                f"DELETE FROM memory WHERE gid=? AND id=? AND content=? AND {_ACTIVE_MEMORY}",
                (gid, memory_id, previous)).rowcount
            if changed:
                db.execute("DELETE FROM memory_preserved WHERE original_id=?", (memory_id,))
            return bool(changed)
        where = _ACTIVE_MEMORY
        args = (content, int(time.time()), gid, memory_id, previous)
        if review_status in ("archived", "pending"):
            where = "EXISTS (SELECT 1 FROM memory_review WHERE memory_id=memory.id AND status=?)"
            args += (review_status,)
        return bool(db.execute(
            f"UPDATE memory SET content=?, ts=?, used_at=0 WHERE gid=? AND id=? AND content=? AND {where}",
            args).rowcount)


# 类型系数用于挑选当轮参考的记忆。
_KIND_SQL = ("weight * CASE kind WHEN 'meme' THEN 0.45 "
             "WHEN 'person' THEN 1.15 ELSE 1.0 END")


def _bigrams(text: str, cap: int = 80) -> set[str]:
    """中文按字二元组切，够用且不用分词。"""
    t = "".join((text or "").split())[:cap]
    if len(t) < 2:
        return set(t)
    return {t[i:i + 2] for i in range(len(t) - 1)}


def _overlap(hint: str, content: str) -> float:
    """这句话跟这条记忆的字面重合度，0~1。"""
    a, b = _bigrams(hint), _bigrams(content)
    if not a or not b:
        return 0.0
    return len(a & b) / len(a)


def memories_for(gid: int, uids: list[int] | None = None,
                 limit: int = 6, hint: str = "", include_memes: bool = True,
                 *, related_only: bool = False, quoted: str = "",
                 all_people: bool = False) -> list[dict]:
    """取这个群和指定几个人的记忆。

    排序分三步：基础分（权重 × 类型系数）先粗排，再按这句话的**字面相关度**
    加权，最后「很久没被想起来」的往前顶。原来只按权重和 used_at 排，
    问她一个具体的人或事，取到的经常是几条无关的群梗。
    """
    db = connect()
    uids = [u for u in (uids or []) if u]
    clauses, args = ["gid=?", _ACTIVE_MEMORY], [gid]
    if not include_memes:
        clauses.append("kind!='meme'")
    if all_people and related_only:
        pass
    elif uids:
        marks = ",".join("?" * len(uids))
        clauses.append(f"(uid=0 OR uid IN ({marks}))")
        args += uids
    else:
        clauses.append("uid=0")
    sql = (
        "SELECT id, uid, kind, content, ts, "
        f"({_KIND_SQL}) AS base FROM memory WHERE "
        + " AND ".join(clauses) + " ORDER BY base DESC, used_at ASC, ts DESC")
    if not related_only:
        sql += " LIMIT ?"
        args.append(max(limit * 8, 40))
    rows = db.execute(sql, args).fetchall()
    if related_only:
        current_terms, quoted_terms = _memory_terms(hint), _memory_terms(quoted)
        sem_scores: dict[int, float] = {}
        try:
            import semantic
            if semantic.is_enabled():
                sem_scores = semantic.score_memories(gid, hint, rows, quoted=quoted)
        except Exception:
            sem_scores = {}
        matched = []
        for r in rows:
            terms = _memory_terms(r["content"])
            direct = _memory_match(current_terms, terms)
            reply = _memory_match(quoted_terms, terms)
            sem = sem_scores.get(int(r["id"]), 0.0)
            if direct or reply or sem > 0.0:
                hybrid = (
                    sem
                    + (0.35 + 0.08 * min(direct, 5) if direct else 0.0)
                    + (0.18 + 0.05 * min(reply, 4) if reply else 0.0)
                    + 0.05 * float(r["base"])
                )
                matched.append((hybrid, direct, sem, float(r["base"]), r["ts"], r))
        matched.sort(key=lambda match: match[:-1], reverse=True)
        rows = [match[-1] for match in matched[:limit]]
    elif hint:
        scored = []
        for r in rows:
            # 相关度最多加 0.6，压不过一条明显更重的记忆，但足够把跑题的挤下去
            scored.append((float(r["base"]) + 0.6 * _overlap(hint, r["content"]), r))
        scored.sort(key=lambda x: (-x[0], -x[1]["ts"]))
        rows = [r for _, r in scored][:limit]
    else:
        rows = rows[:limit]

    if rows:
        ids = [r["id"] for r in rows]
        marks = ",".join("?" * len(ids))
        db.execute(f"UPDATE memory SET used_at=? WHERE id IN ({marks})",
                   [int(time.time())] + ids)
        db.commit()
    return [{"id": r["id"], "uid": r["uid"], "kind": r["kind"],
             "content": r["content"], "ts": r["ts"]} for r in rows]


_MEMORY_FILLERS = re.compile(
    r"@\{\d+\}|\d{4}[-年]\d{1,2}[-月]\d{1,2}日?|"
    r"知道了|这是什么|什么情况|这怎么|怎么样|怎么办|好不好|什么时候|"
    r"感觉|今天|昨天|明天|现在|然后|一下|群友|群里|这个|那个|问一下|还记得|怎么|什么")


def _memory_terms(text: str) -> set[str]:
    cleaned = _MEMORY_FILLERS.sub(" ", text.lower())
    return {term for word in re.findall(r"[\u3400-\u9fffA-Za-z0-9]+", cleaned[:600])
            for term in _bigrams(word) if len(term) >= 2}


def _memory_match(query: set[str], terms: set[str]) -> int:
    count = len(query & terms)
    # 长一点的发言至少重合两个词片段，单个具体短词可直接命中。
    return count if count >= 2 or (count == 1 and len(query) == 1) else 0


# ---------- 视频转写缓存 ----------

def get_video(vid: str, max_age: int = 604800) -> dict | None:
    """取缓存的转写。超过 max_age 秒就当没有（内容会变、也会占地方）。"""
    if not vid:
        return None
    db = connect()
    row = db.execute(
        "SELECT vid, title, up, seconds, transcript, ts FROM video WHERE vid=?",
        (vid,)).fetchone()
    if not row:
        return None
    if max_age and time.time() - int(row["ts"] or 0) > max_age:
        return None
    return dict(row)


def save_video(vid: str, title: str, up: str, seconds: int, transcript: str) -> None:
    if not vid:
        return
    db = connect()
    db.execute(
        "INSERT INTO video(vid, title, up, seconds, transcript, ts) VALUES(?,?,?,?,?,?) "
        "ON CONFLICT(vid) DO UPDATE SET title=excluded.title, up=excluded.up, "
        "seconds=excluded.seconds, transcript=excluded.transcript, ts=excluded.ts",
        (vid, (title or "")[:200], (up or "")[:80], int(seconds or 0),
         transcript or "", int(time.time())))
    db.commit()


def prune_video(keep_days: int = 7) -> None:
    if not keep_days:
        return
    db = connect()
    db.execute("DELETE FROM video WHERE ts < ?",
               (int(time.time()) - keep_days * 86400,))
    db.commit()

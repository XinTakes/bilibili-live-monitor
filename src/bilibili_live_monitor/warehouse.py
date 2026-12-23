"""跨房全局身份消解与付费动机分析数仓（warehouse sync / backfill-pages / stats）。"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import sqlite3
import sys
import time
from collections import deque
from collections.abc import Iterable
from concurrent.futures import ProcessPoolExecutor
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from .annotation_history import read_annotations
from .live_share import fingerprint
from .live_share_control import frozen_identity, load_config, read_session_source, scope_source
from .song_sources import verified_titles
from .time_utils import epoch, iso
from .transcript_corrections import correction_context
from .warehouse_protocol import (
    clean_uname,
    extract_cohost_intervals,
    extract_guard_snapshot_identities,
    extract_raw_identities,
    extract_room_metrics,
    extract_session_events,
    extract_timeline_identity,
    first_char,
    is_masked_name,
    pos_int,
    uid_crc32,
    uid_md5,
)

EXTRACTOR_VERSION = 3

WAREHOUSE_DDL = """
PRAGMA journal_mode = WAL;
PRAGMA synchronous = NORMAL;
PRAGMA foreign_keys = ON;

CREATE TABLE IF NOT EXISTS meta_source_cursors (
    source_name            TEXT PRIMARY KEY,
    db_path                TEXT NOT NULL,
    last_raw_event_id      INTEGER NOT NULL DEFAULT 0,
    last_guard_snapshot_id INTEGER NOT NULL DEFAULT 0,
    last_timeline_id       INTEGER NOT NULL DEFAULT 0,
    extractor_version      INTEGER NOT NULL DEFAULT 1,
    updated_at_utc         TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS meta_sync_state (
    key                    TEXT PRIMARY KEY,
    value                  TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS dim_rooms (
    room_id           TEXT PRIMARY KEY,
    anchor_uid        INTEGER,
    short_room_id     TEXT,
    room_label        TEXT,
    track_category    TEXT,
    allows_ext_medal  INTEGER NOT NULL DEFAULT 0,
    first_seen_ts     REAL NOT NULL,
    last_seen_ts      REAL NOT NULL
);

CREATE TABLE IF NOT EXISTS dim_sessions (
    session_key       TEXT PRIMARY KEY,
    room_id           TEXT NOT NULL,
    anchor_uid        INTEGER,
    room_label        TEXT,
    track_category    TEXT,
    source_instance   TEXT NOT NULL,
    source_db_path    TEXT NOT NULL,
    workspace_path    TEXT,
    start_ts          REAL NOT NULL,
    cutoff_ts         REAL NOT NULL,
    transcript_basis  TEXT,
    extractor_version INTEGER NOT NULL,
    ingested_at_utc   TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_sessions_room_time ON dim_sessions(room_id, start_ts);

CREATE TABLE IF NOT EXISTS dim_users (
    uid               INTEGER PRIMARY KEY,
    uid_md5           TEXT NOT NULL UNIQUE,
    uid_crc32         TEXT NOT NULL,
    latest_uname      TEXT,
    first_char        TEXT,
    latest_uname_ts   REAL,
    max_wealth_level  INTEGER NOT NULL DEFAULT 0,
    first_seen_ts     REAL NOT NULL,
    last_seen_ts      REAL NOT NULL,
    follow_status     TEXT DEFAULT 'pending',
    follow_synced_ts  REAL
);
CREATE INDEX IF NOT EXISTS idx_users_crc32 ON dim_users(uid_crc32);

CREATE TABLE IF NOT EXISTS dim_user_faces (
    face_sha1         TEXT NOT NULL,
    uid               INTEGER NOT NULL,
    first_seen_ts     REAL NOT NULL,
    last_seen_ts      REAL NOT NULL,
    PRIMARY KEY (face_sha1, uid)
);

CREATE VIEW IF NOT EXISTS v_unique_face_uid AS
SELECT face_sha1, MIN(uid) AS uid
FROM dim_user_faces
GROUP BY face_sha1
HAVING COUNT(DISTINCT uid) = 1;

CREATE TABLE IF NOT EXISTS fact_transcripts (
    session_key       TEXT NOT NULL REFERENCES dim_sessions(session_key) ON DELETE CASCADE,
    seq               INTEGER NOT NULL,
    start_ts          REAL NOT NULL,
    end_ts            REAL NOT NULL,
    activity_label    TEXT,
    music_source      TEXT,
    song_title        TEXT,
    text              TEXT NOT NULL,
    PRIMARY KEY (session_key, seq)
);
CREATE INDEX IF NOT EXISTS idx_transcripts_time ON fact_transcripts(session_key, start_ts, end_ts);

CREATE TABLE IF NOT EXISTS fact_events (
    session_key        TEXT NOT NULL REFERENCES dim_sessions(session_key) ON DELETE CASCADE,
    event_seq          INTEGER NOT NULL,
    room_id            TEXT NOT NULL,
    event_ts           REAL NOT NULL,
    time_source        TEXT NOT NULL,
    kind               TEXT NOT NULL,
    is_mystery         INTEGER NOT NULL DEFAULT 0,
    raw_uid            INTEGER,
    raw_uname          TEXT,
    clue_first_char    TEXT,
    clue_md5           TEXT,
    clue_face_sha1     TEXT,
    clue_crc32         TEXT,
    resolved_crc32_uid INTEGER,
    crc32_status       TEXT,
    inferred_uid       INTEGER,
    inference_method   TEXT,
    wealth_level       INTEGER,
    guard_level        INTEGER,
    medal_ruid         INTEGER,
    medal_room_id      TEXT,
    medal_name         TEXT,
    medal_level        INTEGER,
    worn_medal_ruid        INTEGER,
    worn_medal_name        TEXT,
    worn_medal_level       INTEGER,
    worn_medal_guard_level INTEGER,
    gift_id            TEXT,
    gift_name          TEXT,
    blind_orig_name    TEXT,
    quantity           INTEGER,
    coin_type          TEXT,
    paid_milli_yuan    INTEGER DEFAULT 0,
    output_milli_yuan  INTEGER DEFAULT 0,
    content_text       TEXT,
    source_ref         TEXT,
    PRIMARY KEY (session_key, event_seq)
);
CREATE INDEX IF NOT EXISTS idx_events_room_time ON fact_events(room_id, event_ts);
CREATE INDEX IF NOT EXISTS idx_events_paid ON fact_events(paid_milli_yuan, event_ts) WHERE paid_milli_yuan > 0;
CREATE INDEX IF NOT EXISTS idx_events_md5 ON fact_events(clue_md5) WHERE clue_md5 IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_events_face ON fact_events(clue_face_sha1) WHERE clue_face_sha1 IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_events_crc32 ON fact_events(room_id, clue_crc32) WHERE clue_crc32 IS NOT NULL;

CREATE TABLE IF NOT EXISTS fact_room_metrics (
    session_key       TEXT NOT NULL REFERENCES dim_sessions(session_key) ON DELETE CASCADE,
    minute_ts         INTEGER NOT NULL,
    room_id           TEXT NOT NULL,
    online_count      INTEGER,
    watched_count     INTEGER,
    fans_count        INTEGER,
    fans_club_count   INTEGER,
    PRIMARY KEY (session_key, minute_ts)
);
CREATE INDEX IF NOT EXISTS idx_room_metrics_room_time ON fact_room_metrics(room_id, minute_ts);

CREATE TABLE IF NOT EXISTS fact_cohost_intervals (
    session_key       TEXT NOT NULL REFERENCES dim_sessions(session_key) ON DELETE CASCADE,
    interval_seq      INTEGER NOT NULL,
    room_id           TEXT NOT NULL,
    kind              TEXT NOT NULL,
    start_ts          REAL NOT NULL,
    end_ts            REAL NOT NULL,
    battle_id         TEXT,
    opponent_uid      INTEGER,
    opponent_room_id  TEXT,
    opponent_uname    TEXT,
    raw_summary_json  TEXT NOT NULL,
    PRIMARY KEY (session_key, interval_seq)
);
CREATE INDEX IF NOT EXISTS idx_cohost_session_time ON fact_cohost_intervals(session_key, start_ts, end_ts);
CREATE INDEX IF NOT EXISTS idx_cohost_room_time ON fact_cohost_intervals(room_id, start_ts, end_ts);

CREATE TABLE IF NOT EXISTS fact_session_presence (
    session_key        TEXT NOT NULL REFERENCES dim_sessions(session_key) ON DELETE CASCADE,
    actor_key          TEXT NOT NULL,
    room_id            TEXT NOT NULL,
    resolved_uid       INTEGER,
    first_event_ts     REAL NOT NULL,
    last_event_ts      REAL NOT NULL,
    entry_count        INTEGER NOT NULL DEFAULT 0,
    danmaku_count      INTEGER NOT NULL DEFAULT 0,
    like_count         INTEGER NOT NULL DEFAULT 0,
    gift_event_count   INTEGER NOT NULL DEFAULT 0,
    paid_milli_yuan    INTEGER NOT NULL DEFAULT 0,
    output_milli_yuan  INTEGER NOT NULL DEFAULT 0,
    max_wealth_level   INTEGER NOT NULL DEFAULT 0,
    guard_level        INTEGER,
    medal_ruid         INTEGER,
    medal_room_id      TEXT,
    medal_name         TEXT,
    medal_level        INTEGER,
    worn_medal_ruid        INTEGER,
    worn_medal_name        TEXT,
    worn_medal_level       INTEGER,
    worn_medal_guard_level INTEGER,
    PRIMARY KEY (session_key, actor_key)
);
CREATE INDEX IF NOT EXISTS idx_presence_uid ON fact_session_presence(resolved_uid) WHERE resolved_uid IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_presence_room ON fact_session_presence(room_id, session_key);

CREATE TABLE IF NOT EXISTS ext_user_followings (
    uid               INTEGER NOT NULL REFERENCES dim_users(uid),
    target_mid        INTEGER NOT NULL,
    followed_mtime    INTEGER,
    PRIMARY KEY (uid, target_mid)
);

CREATE TABLE IF NOT EXISTS dim_up_profiles (
    mid               INTEGER PRIMARY KEY,
    uname             TEXT,
    official_verify   TEXT,
    top_partition     TEXT,
    updated_ts        REAL
);
"""

V_RESOLVED_EVENTS_DDL = """
DROP VIEW IF EXISTS v_resolved_events;
CREATE VIEW v_resolved_events AS
SELECT
    e.*,
    CASE
        WHEN e.is_mystery = 1 THEN NULL
        WHEN e.inference_method = 'blind_box_first_rank_window' THEN NULL
        ELSE COALESCE(e.raw_uid, u_md5.uid, e.resolved_crc32_uid, u_face_user.uid, e.inferred_uid)
    END AS resolved_uid,
    CASE
        WHEN e.is_mystery = 1 THEN 'mystery:' || e.session_key || ':' || e.event_seq
        WHEN e.inference_method = 'blind_box_first_rank_window' THEN 'anon:' || e.session_key || ':' || e.event_seq
        WHEN COALESCE(e.raw_uid, u_md5.uid, e.resolved_crc32_uid, u_face_user.uid, e.inferred_uid) IS NOT NULL
            THEN 'uid:' || COALESCE(e.raw_uid, u_md5.uid, e.resolved_crc32_uid, u_face_user.uid, e.inferred_uid)
        WHEN e.clue_md5 IS NOT NULL THEN 'md5:' || e.clue_md5
        WHEN e.clue_crc32 IS NOT NULL
            THEN 'crc32:' || e.room_id || ':' || e.clue_crc32 || COALESCE(':' || e.clue_first_char, '')
        ELSE 'anon:' || e.session_key || ':' || e.event_seq
    END AS actor_key,
    CASE
        WHEN e.is_mystery = 1 THEN 'mystery'
        WHEN e.inference_method = 'blind_box_first_rank_window' THEN 'unresolved'
        WHEN e.raw_uid IS NOT NULL THEN 'native_uid'
        WHEN u_md5.uid IS NOT NULL THEN 'global_md5'
        WHEN e.resolved_crc32_uid IS NOT NULL THEN 'crc32_first_char'
        WHEN u_face_user.uid IS NOT NULL THEN 'unique_face'
        WHEN e.inferred_uid IS NOT NULL THEN COALESCE(e.inference_method, 'inferred')
        WHEN e.crc32_status = 'ambiguous_crc32' THEN 'ambiguous_crc32'
        WHEN e.clue_md5 IS NOT NULL THEN 'unresolved_md5_pseudonym'
        ELSE 'unresolved'
    END AS resolution_basis
FROM fact_events e
LEFT JOIN dim_users u_md5
    ON e.is_mystery = 0 AND e.raw_uid IS NULL AND e.clue_md5 = u_md5.uid_md5
LEFT JOIN v_unique_face_uid u_face
    ON e.is_mystery = 0
   AND e.raw_uid IS NULL
   AND u_md5.uid IS NULL
   AND (e.kind != 'danmaku' OR e.resolved_crc32_uid IS NULL)
   AND e.clue_face_sha1 = u_face.face_sha1
LEFT JOIN dim_users u_face_user
    ON u_face.uid = u_face_user.uid
   AND (
       e.kind != 'danmaku'
       OR (e.clue_crc32 IS NOT NULL AND e.clue_crc32 = u_face_user.uid_crc32)
       OR (
           e.clue_crc32 IS NULL
           AND (e.clue_first_char IS NULL OR u_face_user.first_char IS NULL OR e.clue_first_char = u_face_user.first_char)
       )
   );
"""

_IDENTITY_COMMANDS = (
    'ONLINE_RANK_V3',
    'ENTRY_EFFECT',
    'ENTRY_EFFECT_MUST_RECEIVE',
    'LIKE_INFO_V3_CLICK',
    'USER_TOAST_MSG',
    'USER_TOAST_MSG_V2',
    'SUPER_CHAT_MESSAGE',
    'PK_BATTLE_SETTLE_NEW',
    'GUARD_BUY',
    'SEND_GIFT',
    'SEND_GIFT_V2',
    'COMBO_SEND',
    'INTERACT_WORD',
    'INTERACT_WORD_V2',
)

_SOURCE_DB_MARKER_TABLES = frozenset({'raw_events', 'timeline', 'segments', 'guard_snapshots'})


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def open_readonly_sqlite(path: Path) -> sqlite3.Connection:
    """强制以 URI mode=ro + PRAGMA query_only=ON 只读打开数据库，绝不创建或写入。"""
    resolved = Path(path).resolve()
    if not resolved.is_file():
        raise FileNotFoundError(f'只读数据库不存在：{resolved}')
    conn = sqlite3.connect(resolved.as_uri() + '?mode=ro', uri=True, timeout=30.0)
    conn.execute('PRAGMA query_only = ON')
    return conn


def assert_distinct_warehouse_path(warehouse_path: Path, source_paths: Iterable[Path]) -> None:
    """拒绝数仓路径与任何源数据库指向同一文件（含符号链接与硬链接别名）。"""
    wh_raw = Path(warehouse_path)
    wh_resolved = wh_raw.resolve()
    wh_exists = wh_raw.exists()
    for src in source_paths:
        src_raw = Path(src)
        src_resolved = src_raw.resolve()
        if wh_resolved == src_resolved:
            raise ValueError(f'数仓路径不得与源数据库相同：{src_raw}')
        if wh_exists and src_raw.exists() and os.path.samefile(wh_raw, src_raw):
            raise ValueError(f'数仓路径不得通过软硬链接指向源数据库：{src_raw}')


def collect_session_databases(session_roots: Iterable[Path]) -> list[Path]:
    """只读预扫场次根目录引用的全部源数据库路径，供打开数仓前做路径隔离校验。"""
    dbs: list[Path] = []
    seen: set[str] = set()
    for root in session_roots:
        root_path = Path(root)
        if not root_path.is_dir():
            raise FileNotFoundError(f'场次根目录不存在：{root_path}')
        for entry in sorted(root_path.iterdir()):
            if entry.is_symlink() or not entry.is_dir():
                continue
            cfg_path = entry / 'config.json'
            if not cfg_path.is_file():
                continue
            try:
                cfg = json.loads(cfg_path.read_text())
            except Exception:
                continue
            db_val = cfg.get('database')
            if isinstance(db_val, str) and db_val and db_val not in seen:
                seen.add(db_val)
                dbs.append(Path(db_val))
    return dbs


def open_warehouse(path: Path) -> sqlite3.Connection:
    resolved = Path(path).resolve()
    if Path(path).exists() and Path(path).stat().st_size > 0:
        with open_readonly_sqlite(path) as probe:
            tables = _source_tables(probe)
            if (tables & _SOURCE_DB_MARKER_TABLES) and 'dim_users' not in tables:
                raise ValueError(f'目标文件包含采集源数据库表结构，拒绝作为数仓可写打开：{path}')
    resolved.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(resolved, timeout=60.0)
    conn.executescript(WAREHOUSE_DDL)
    room_cols = {row[1] for row in conn.execute('PRAGMA table_info(dim_rooms)')}
    if 'short_room_id' not in room_cols:
        conn.execute('ALTER TABLE dim_rooms ADD COLUMN short_room_id TEXT')
    cols = {row[1] for row in conn.execute('PRAGMA table_info(dim_users)')}
    if 'latest_uname_ts' not in cols:
        conn.execute('ALTER TABLE dim_users ADD COLUMN latest_uname_ts REAL')
    cur_cols = {row[1] for row in conn.execute('PRAGMA table_info(meta_source_cursors)')}
    if 'extractor_version' not in cur_cols:
        conn.execute('ALTER TABLE meta_source_cursors ADD COLUMN extractor_version INTEGER NOT NULL DEFAULT 1')
    ev_cols = {row[1] for row in conn.execute('PRAGMA table_info(fact_events)')}
    for col_name, col_type in (
        ('worn_medal_ruid', 'INTEGER'),
        ('worn_medal_name', 'TEXT'),
        ('worn_medal_level', 'INTEGER'),
        ('worn_medal_guard_level', 'INTEGER'),
    ):
        if col_name not in ev_cols:
            conn.execute(f'ALTER TABLE fact_events ADD COLUMN {col_name} {col_type}')
    pres_cols = {row[1] for row in conn.execute('PRAGMA table_info(fact_session_presence)')}
    for col_name, col_type in (
        ('worn_medal_ruid', 'INTEGER'),
        ('worn_medal_name', 'TEXT'),
        ('worn_medal_level', 'INTEGER'),
        ('worn_medal_guard_level', 'INTEGER'),
    ):
        if col_name not in pres_cols:
            conn.execute(f'ALTER TABLE fact_session_presence ADD COLUMN {col_name} {col_type}')
    # 所有表列迁移完成后统一创建/刷新视图，避免重复 DDL 与字符串切片依赖。
    conn.executescript(V_RESOLVED_EVENTS_DDL)
    conn.execute('PRAGMA foreign_keys = ON')
    return conn


_TRACK_ALIAS_MAP: dict[str, str] = {
    'core_singing_chat': 'virtual_music',
    'gaming_sentinel': 'virtual_gaming',
}


def _clean_room_id(value: Any) -> str | None:
    if value is None or isinstance(value, bool):
        return None
    text = str(value).strip()
    if not text or text == '0':
        return None
    return text


def _is_alias_annotated_label(label: str) -> bool:
    return '(短号' in label or '（短号' in label


def _clean_room_label(label: Any) -> str | None:
    if not isinstance(label, str):
        return None
    text = label.strip()
    if not text or text.startswith('匿名房间 '):
        return None
    return text


def _choose_best_label(labels: Iterable[Any]) -> str | None:
    cleaned = [c for raw in labels if (c := _clean_room_label(raw)) is not None]
    if not cleaned:
        for raw in labels:
            if isinstance(raw, str) and raw.strip():
                return raw.strip()
        return None
    for cand in cleaned:
        if not _is_alias_annotated_label(cand):
            return cand
    return cleaned[0]


def _pick_canonical_room_id(room_ids: Iterable[str]) -> str:
    unique = []
    seen: set[str] = set()
    for rid in room_ids:
        c = _clean_room_id(rid)
        if c and c not in seen:
            seen.add(c)
            unique.append(c)
    if not unique:
        raise ValueError('缺少有效 room_id')
    if len(unique) == 1:
        return unique[0]
    numeric = [r for r in unique if r.isascii() and r.isdigit()]
    if numeric:
        # B 站靓号短房号恒小于底层自增规范长房号（如 555 < 9900555、123 < 123456）
        return max(numeric, key=lambda r: (int(r), r))
    return unique[0]


def _pick_short_room_id(canonical_rid: str, candidates: Iterable[str | None]) -> str | None:
    aliases = []
    seen: set[str] = set()
    for raw in candidates:
        c = _clean_room_id(raw)
        if c and c != canonical_rid and c not in seen:
            seen.add(c)
            aliases.append(c)
    if not aliases:
        return None
    numeric = [r for r in aliases if r.isascii() and r.isdigit()]
    if numeric:
        return min(numeric, key=lambda r: (int(r), r))
    return aliases[0]


def _normalize_registry_track(entry: dict[str, Any]) -> tuple[str | None, bool]:
    if 'track_category' in entry and entry['track_category'] is None:
        return None, True
    explicit = entry.get('track_category')
    if isinstance(explicit, str) and explicit.strip():
        return explicit.strip(), False
    raw_track = entry.get('track')
    if isinstance(raw_track, str) and raw_track.strip():
        t = raw_track.strip()
        return _TRACK_ALIAS_MAP.get(t, t), False
    if entry.get('content_mode') == 'music':
        return 'virtual_music', False
    return None, False


class _RoomMeta:
    def __init__(
        self,
        *,
        canonical_room_id: str,
        has_explicit_canonical: bool = False,
        anchor_uid: int | None = None,
        short_room_id: str | None = None,
        alias_room_ids: set[str] | None = None,
        room_label: str | None = None,
        track_category: str | None = None,
        clear_track_category: bool = False,
    ) -> None:
        self.canonical_room_id = canonical_room_id
        self.has_explicit_canonical = has_explicit_canonical
        self.anchor_uid = anchor_uid
        self.alias_room_ids: set[str] = set(alias_room_ids or ())
        if short_room_id and short_room_id != canonical_room_id:
            self.alias_room_ids.add(short_room_id)
        self.short_room_id = short_room_id if short_room_id != canonical_room_id else _pick_short_room_id(
            canonical_room_id, self.alias_room_ids
        )
        self.room_label = room_label
        self.track_category = track_category
        self.clear_track_category = clear_track_category

    def all_room_ids(self) -> list[str]:
        out = [self.canonical_room_id]
        for r in sorted(self.alias_room_ids):
            if r and r != self.canonical_room_id:
                out.append(r)
        return out

    def merge_from(self, other: _RoomMeta, *, prefer_other_canonical: bool = False) -> None:
        all_ids = {self.canonical_room_id, other.canonical_room_id, *self.alias_room_ids, *other.alias_room_ids}
        if (prefer_other_canonical or (other.has_explicit_canonical and not self.has_explicit_canonical)) and other.canonical_room_id:
            new_canon = other.canonical_room_id
        elif self.has_explicit_canonical and not other.has_explicit_canonical:
            new_canon = self.canonical_room_id
        else:
            new_canon = _pick_canonical_room_id(all_ids)
        self.canonical_room_id = new_canon
        self.has_explicit_canonical = self.has_explicit_canonical or other.has_explicit_canonical
        self.alias_room_ids = {r for r in all_ids if r and r != new_canon}
        self.short_room_id = _pick_short_room_id(
            new_canon, [other.short_room_id, self.short_room_id, *self.alias_room_ids]
        )
        if other.anchor_uid:
            self.anchor_uid = other.anchor_uid
        best_label = _choose_best_label([other.room_label, self.room_label])
        if best_label:
            self.room_label = best_label
        if other.clear_track_category:
            self.track_category = None
            self.clear_track_category = True
        elif other.track_category:
            self.track_category = other.track_category
            self.clear_track_category = False


class _RoomRegistry:
    """只读外部房间台账（支持独立台账 JSON、扩房规划 selected_candidates 与 automation.json）。"""

    def __init__(self) -> None:
        self.entries: list[_RoomMeta] = []
        self.by_anchor_uid: dict[int, _RoomMeta] = {}
        self.by_room_id: dict[str, _RoomMeta] = {}

    def _reindex(self) -> None:
        self.by_anchor_uid.clear()
        self.by_room_id.clear()
        for meta in self.entries:
            if meta.anchor_uid and meta.anchor_uid > 0:
                self.by_anchor_uid[meta.anchor_uid] = meta
            self.by_room_id[meta.canonical_room_id] = meta
            for alias in meta.alias_room_ids:
                self.by_room_id[alias] = meta

    def add_entry(self, entry: dict[str, Any], *, key_room_id: str | None = None) -> None:
        anchor_uid = pos_int(entry.get('anchor_uid') or entry.get('uid'))
        canon_explicit_field = (
            _clean_room_id(entry.get('canonical_room_id'))
            or _clean_room_id(entry.get('platform_room_id'))
        )
        entry_rid = _clean_room_id(entry.get('room_id'))
        explicit_canon = canon_explicit_field or entry_rid
        key_clean = _clean_room_id(key_room_id)
        short_field = _clean_room_id(entry.get('short_room_id') or entry.get('short_id'))
        aliases: set[str] = set()
        for field in ('short_id', 'short_room_id', 'capture_room_id'):
            val = _clean_room_id(entry.get(field))
            if val:
                aliases.add(val)
        raw_aliases = entry.get('alias_room_ids') or entry.get('aliases')
        if isinstance(raw_aliases, list):
            for item in raw_aliases:
                val = _clean_room_id(item)
                if val:
                    aliases.add(val)
        if key_clean:
            aliases.add(key_clean)

        has_explicit_canonical = bool(
            canon_explicit_field
            or (entry_rid and short_field and entry_rid != short_field)
            or (entry_rid and key_clean and entry_rid != key_clean)
        )
        all_candidates = [x for x in (explicit_canon, *aliases) if x]
        if not all_candidates:
            return
        canon = explicit_canon if has_explicit_canonical and explicit_canon else _pick_canonical_room_id(all_candidates)
        aliases = {x for x in all_candidates if x != canon}
        short_rid = short_field if short_field and short_field != canon else _pick_short_room_id(canon, aliases)
        label = _choose_best_label([entry.get('room_label'), entry.get('uname'), entry.get('label')])
        track, clear_track = _normalize_registry_track(entry)

        meta = _RoomMeta(
            canonical_room_id=canon,
            has_explicit_canonical=has_explicit_canonical,
            anchor_uid=anchor_uid,
            short_room_id=short_rid,
            alias_room_ids=aliases,
            room_label=label,
            track_category=track,
            clear_track_category=clear_track,
        )

        matched: list[_RoomMeta] = []
        if anchor_uid and anchor_uid in self.by_anchor_uid:
            matched.append(self.by_anchor_uid[anchor_uid])
        for rid in (canon, *aliases):
            hit = self.by_room_id.get(rid)
            if hit is not None and hit not in matched:
                matched.append(hit)

        if not matched:
            self.entries.append(meta)
        else:
            primary = matched[0]
            for extra in matched[1:]:
                primary.merge_from(extra)
                if extra in self.entries:
                    self.entries.remove(extra)
            primary.merge_from(meta, prefer_other_canonical=has_explicit_canonical)
        self._reindex()

    def lookup(
        self,
        *,
        anchor_uid: int | None = None,
        room_ids: Iterable[str | None] = (),
    ) -> _RoomMeta | None:
        matched: list[_RoomMeta] = []
        if anchor_uid and anchor_uid in self.by_anchor_uid:
            matched.append(self.by_anchor_uid[anchor_uid])
        for rid in room_ids:
            clean = _clean_room_id(rid)
            if clean and clean in self.by_room_id:
                hit = self.by_room_id[clean]
                if hit not in matched:
                    matched.append(hit)
        if not matched:
            return None
        if len(matched) == 1:
            return matched[0]
        combined = _RoomMeta(
            canonical_room_id=matched[0].canonical_room_id,
            has_explicit_canonical=matched[0].has_explicit_canonical,
            anchor_uid=matched[0].anchor_uid,
            short_room_id=matched[0].short_room_id,
            alias_room_ids=set(matched[0].alias_room_ids),
            room_label=matched[0].room_label,
            track_category=matched[0].track_category,
            clear_track_category=matched[0].clear_track_category,
        )
        for extra in matched[1:]:
            combined.merge_from(extra)
        return combined


def load_room_registries(paths: Iterable[Path] | None) -> _RoomRegistry:
    registry = _RoomRegistry()
    for raw_path in paths or ():
        path = Path(raw_path).resolve()
        if not path.is_file():
            raise FileNotFoundError(f'房间台账文件不存在：{path}')
        payload = json.loads(path.read_text(encoding='utf-8'))
        if isinstance(payload, list):
            for item in payload:
                if isinstance(item, dict):
                    registry.add_entry(item)
        elif isinstance(payload, dict):
            selected = payload.get('selected_candidates')
            if isinstance(selected, dict):
                for items in selected.values():
                    if isinstance(items, list):
                        for item in items:
                            if isinstance(item, dict):
                                registry.add_entry(item)
            rooms_obj = payload.get('rooms')
            if isinstance(rooms_obj, list):
                for item in rooms_obj:
                    if isinstance(item, dict):
                        registry.add_entry(item)
            elif isinstance(rooms_obj, dict):
                for key_rid, item in rooms_obj.items():
                    if isinstance(item, dict):
                        registry.add_entry(item, key_room_id=str(key_rid))
    return registry


class _DictionaryDelta:
    """记录本次同步期间真正发生变化的字典键，用于精确界定受影响的脏场次。"""

    __slots__ = ('new_md5s', 'touched_faces', 'changed_crc32s', 'changed_fchar_uids')

    def __init__(self) -> None:
        self.new_md5s: set[str] = set()
        self.touched_faces: set[str] = set()
        self.changed_crc32s: set[str] = set()
        self.changed_fchar_uids: set[int] = set()


def _chunked(items: Iterable[Any], size: int = 500) -> Iterable[list[Any]]:
    buf: list[Any] = []
    for item in items:
        buf.append(item)
        if len(buf) >= size:
            yield buf
            buf = []
    if buf:
        yield buf


def _resolve_worker_count(workers: int | None) -> int:
    main_file = getattr(sys.modules.get('__main__'), '__file__', None)
    if not main_file or main_file == '<stdin>':
        return 1
    if workers is None or workers <= 0:
        return max(1, min(8, os.cpu_count() or 1))
    return max(1, int(workers))


def _bounded_pool_map(pool: ProcessPoolExecutor, fn, items: Iterable[Any], max_in_flight: int):
    """保持输入顺序提交并发任务，限制在途 future 数量以避免慢消费时积压内存。"""
    it = iter(items)
    pending: deque = deque()
    limit = max(1, int(max_in_flight))
    for _ in range(limit):
        try:
            pending.append(pool.submit(fn, next(it)))
        except StopIteration:
            break
    while pending:
        fut = pending.popleft()
        try:
            pending.append(pool.submit(fn, next(it)))
        except StopIteration:
            pass
        yield fut.result()


def _mark_resolution_dirty(wh: sqlite3.Connection) -> None:
    wh.execute("INSERT OR REPLACE INTO meta_sync_state (key, value) VALUES ('resolution_dirty', '1')")


class _IdentityBatch:
    """在单批次内聚合 (uid, uname, face_sha1, wealth_level, ts)，独立追踪有效昵称观测时间戳。"""

    def __init__(self) -> None:
        self.users: dict[int, list[Any]] = {}
        self.faces: dict[tuple[str, int], list[float]] = {}
        self.room_anchors: dict[str, int] = {}
        self.room_times: dict[str, list[float]] = {}

    def add_room_touch(self, room_id: str | None, ts: float, anchor_uid: int | None = None) -> None:
        if not room_id:
            return
        rid = str(room_id)
        if anchor_uid and anchor_uid > 0:
            self.room_anchors[rid] = anchor_uid
        span = self.room_times.get(rid)
        if span is None:
            self.room_times[rid] = [ts, ts]
        else:
            if ts < span[0]:
                span[0] = ts
            if ts > span[1]:
                span[1] = ts

    def add(self, uid: int, uname: str | None, face_sha1: str | None, wealth_level: int, ts: float) -> None:
        if not uid or uid <= 0:
            return
        clean = clean_uname(uname) if uname and not is_masked_name(uname) else None
        fc = first_char(clean) if clean else None
        w = max(0, int(wealth_level or 0))
        cur = self.users.get(uid)
        if cur is None:
            # [latest_uname, first_char, latest_uname_ts, max_wealth, first_ts, last_ts]
            self.users[uid] = [clean, fc, ts if clean else None, w, ts, ts]
        else:
            if clean and (cur[2] is None or ts >= cur[2]):
                cur[0] = clean
                cur[1] = fc
                cur[2] = ts
            if w > cur[3]:
                cur[3] = w
            if ts < cur[4]:
                cur[4] = ts
            if ts > cur[5]:
                cur[5] = ts
        if face_sha1:
            fkey = (face_sha1, uid)
            fspan = self.faces.get(fkey)
            if fspan is None:
                self.faces[fkey] = [ts, ts]
            else:
                if ts < fspan[0]:
                    fspan[0] = ts
                if ts > fspan[1]:
                    fspan[1] = ts

    def flush(
        self,
        wh: sqlite3.Connection,
        registry: _RoomRegistry | None = None,
        delta: _DictionaryDelta | None = None,
    ) -> tuple[int, int]:
        if self.users:
            if delta is not None:
                existing_users: dict[int, tuple[str | None, float | None]] = {}
                for chunk in _chunked(self.users.keys()):
                    ph = ','.join('?' for _ in chunk)
                    for row_uid, old_fc, old_ts in wh.execute(
                        f'SELECT uid, first_char, latest_uname_ts FROM dim_users WHERE uid IN ({ph})',
                        chunk,
                    ):
                        existing_users[int(row_uid)] = (old_fc, old_ts)
                for uid, rec in self.users.items():
                    prev = existing_users.get(uid)
                    new_fc, new_ts = rec[1], rec[2]
                    if prev is None:
                        delta.new_md5s.add(uid_md5(uid))
                        if new_fc is not None:
                            delta.changed_crc32s.add(uid_crc32(uid))
                    else:
                        old_fc, old_ts = prev
                        if (
                            new_fc is not None
                            and (old_fc is None or old_ts is None or (new_ts is not None and new_ts >= old_ts))
                            and new_fc != old_fc
                        ):
                            delta.changed_crc32s.add(uid_crc32(uid))
                            delta.changed_fchar_uids.add(uid)
            wh.executemany(
                """
                INSERT INTO dim_users (
                    uid, uid_md5, uid_crc32, latest_uname, first_char, latest_uname_ts,
                    max_wealth_level, first_seen_ts, last_seen_ts
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(uid) DO UPDATE SET
                    latest_uname = CASE
                        WHEN excluded.latest_uname IS NOT NULL
                             AND (dim_users.latest_uname IS NULL
                                  OR dim_users.latest_uname_ts IS NULL
                                  OR excluded.latest_uname_ts >= dim_users.latest_uname_ts)
                        THEN excluded.latest_uname
                        ELSE dim_users.latest_uname
                    END,
                    first_char = CASE
                        WHEN excluded.first_char IS NOT NULL
                             AND (dim_users.first_char IS NULL
                                  OR dim_users.latest_uname_ts IS NULL
                                  OR excluded.latest_uname_ts >= dim_users.latest_uname_ts)
                        THEN excluded.first_char
                        ELSE dim_users.first_char
                    END,
                    latest_uname_ts = CASE
                        WHEN excluded.latest_uname IS NOT NULL
                             AND (dim_users.latest_uname_ts IS NULL
                                  OR excluded.latest_uname_ts >= dim_users.latest_uname_ts)
                        THEN excluded.latest_uname_ts
                        ELSE dim_users.latest_uname_ts
                    END,
                    max_wealth_level = MAX(dim_users.max_wealth_level, excluded.max_wealth_level),
                    first_seen_ts = MIN(dim_users.first_seen_ts, excluded.first_seen_ts),
                    last_seen_ts = MAX(dim_users.last_seen_ts, excluded.last_seen_ts)
                """,
                [
                    (uid, uid_md5(uid), uid_crc32(uid), rec[0], rec[1], rec[2], rec[3], rec[4], rec[5])
                    for uid, rec in self.users.items()
                ],
            )
        if self.faces:
            if delta is not None:
                existing_pairs: set[tuple[str, int]] = set()
                unique_shas = {sha1 for sha1, _ in self.faces}
                for chunk in _chunked(unique_shas):
                    ph = ','.join('?' for _ in chunk)
                    for row_sha, row_uid in wh.execute(
                        f'SELECT face_sha1, uid FROM dim_user_faces WHERE face_sha1 IN ({ph})',
                        chunk,
                    ):
                        existing_pairs.add((row_sha, int(row_uid)))
                for sha1, uid in self.faces:
                    if (sha1, uid) not in existing_pairs:
                        delta.touched_faces.add(sha1)
            wh.executemany(
                """
                INSERT INTO dim_user_faces (face_sha1, uid, first_seen_ts, last_seen_ts)
                VALUES (?, ?, ?, ?)
                ON CONFLICT(face_sha1, uid) DO UPDATE SET
                    first_seen_ts = MIN(dim_user_faces.first_seen_ts, excluded.first_seen_ts),
                    last_seen_ts = MAX(dim_user_faces.last_seen_ts, excluded.last_seen_ts)
                """,
                [(sha1, uid, span[0], span[1]) for (sha1, uid), span in self.faces.items()],
            )
        for rid, span in self.room_times.items():
            anchor = self.room_anchors.get(rid)
            reg_meta = registry.lookup(anchor_uid=anchor, room_ids=(rid,)) if registry else None
            if reg_meta is not None:
                anchor = anchor or reg_meta.anchor_uid
            existing_anchor_rows: list[str] = []
            if anchor:
                existing_anchor_rows = [
                    row[0]
                    for row in wh.execute(
                        'SELECT room_id FROM dim_rooms WHERE anchor_uid = ?',
                        (anchor,),
                    ).fetchall()
                ]
            short_owner = wh.execute(
                'SELECT room_id, anchor_uid FROM dim_rooms WHERE short_room_id = ? LIMIT 1',
                (rid,),
            ).fetchone()
            if short_owner and not anchor:
                anchor = short_owner[1]
            candidate_rids: list[str] = [rid, *existing_anchor_rows]
            if short_owner:
                candidate_rids.append(short_owner[0])
            if reg_meta is not None:
                candidate_rids.extend(reg_meta.all_room_ids())
            if reg_meta is not None and reg_meta.has_explicit_canonical:
                target_rid = reg_meta.canonical_room_id
            else:
                target_rid = _pick_canonical_room_id(candidate_rids)
            short_rid = (
                reg_meta.short_room_id
                if reg_meta and reg_meta.short_room_id and reg_meta.short_room_id != target_rid
                else _pick_short_room_id(target_rid, candidate_rids)
            )
            wh.execute(
                """
                INSERT INTO dim_rooms (room_id, anchor_uid, short_room_id, first_seen_ts, last_seen_ts)
                VALUES (?, ?, ?, ?, ?)
                ON CONFLICT(room_id) DO UPDATE SET
                    anchor_uid = COALESCE(dim_rooms.anchor_uid, excluded.anchor_uid),
                    short_room_id = COALESCE(dim_rooms.short_room_id, excluded.short_room_id),
                    first_seen_ts = MIN(dim_rooms.first_seen_ts, excluded.first_seen_ts),
                    last_seen_ts = MAX(dim_rooms.last_seen_ts, excluded.last_seen_ts)
                """,
                (target_rid, anchor, short_rid, span[0], span[1]),
            )
        return len(self.users), len(self.faces)


def _source_tables(src: sqlite3.Connection) -> set[str]:
    return {row[0] for row in src.execute("SELECT name FROM sqlite_master WHERE type='table'")}


def _scan_single_source(
    wh: sqlite3.Connection,
    source_name: str,
    db_path: Path,
    registry: _RoomRegistry | None = None,
    delta: _DictionaryDelta | None = None,
) -> dict[str, Any]:
    resolved_db = db_path.resolve()
    cur_row = wh.execute(
        'SELECT db_path, last_raw_event_id, last_guard_snapshot_id, last_timeline_id, extractor_version '
        'FROM meta_source_cursors WHERE source_name = ?',
        (source_name,),
    ).fetchone()
    if cur_row is not None and Path(cur_row[0]).resolve() != resolved_db:
        raise ValueError(f'数据源 {source_name} 已绑定到其他数据库路径，禁止混用游标')
    last_raw_id, last_guard_id, last_tl_id, cur_ver = (
        (cur_row[1], cur_row[2], cur_row[3], int(cur_row[4] or 1)) if cur_row else (0, 0, 0, 0)
    )

    batch = _IdentityBatch()
    scanned_raw = 0
    scanned_guards = 0
    scanned_timeline = 0
    mode = 'raw_events'

    with open_readonly_sqlite(resolved_db) as src:
        src.execute('BEGIN')
        tables = _source_tables(src)

        if 'rooms' in tables:
            for (rdata_s,) in src.execute('SELECT data FROM rooms'):
                try:
                    rdata = json.loads(rdata_s)
                    rid = str(rdata.get('room_id') or '')
                    auid = pos_int(rdata.get('uid') or rdata.get('anchor_uid'))
                    ts = epoch(rdata['updated_at']) if rdata.get('updated_at') else time.time()
                    if rid:
                        batch.add_room_touch(rid, ts, auid)
                except Exception:
                    continue

        if 'raw_events' in tables:
            if last_raw_id > 0 and cur_ver < EXTRACTOR_VERSION:
                # 游标升级：对已扫描区间的 DANMU_MSG 增量补扫新版扩展 u15 实名头像观测
                rescan_cur = src.execute(
                    "SELECT room_id, received_utc, command, data FROM raw_events "
                    "WHERE id <= ? AND command LIKE 'DANMU_MSG%' ORDER BY id",
                    (last_raw_id,),
                )
                while r_rows := rescan_cur.fetchmany(5000):
                    for room_id, rec_utc, command, data_s in r_rows:
                        scanned_raw += 1
                        try:
                            ts = epoch(rec_utc)
                            packet = json.loads(data_s)
                        except Exception:
                            continue
                        if not isinstance(packet, dict):
                            continue
                        identities, anchor_uid = extract_raw_identities(str(command or ''), packet)
                        if anchor_uid or identities:
                            batch.add_room_touch(room_id, ts, anchor_uid)
                        for uid, uname, face, wealth in identities:
                            batch.add(uid, uname, face, wealth, ts)

            max_raw_id = src.execute('SELECT COALESCE(MAX(id), 0) FROM raw_events').fetchone()[0]
            if max_raw_id > last_raw_id:
                placeholders = ','.join('?' for _ in _IDENTITY_COMMANDS)
                sql = (
                    f'SELECT id, room_id, received_utc, command, data FROM raw_events '
                    f'WHERE id > ? AND id <= ? AND (command IN ({placeholders}) OR command LIKE \'DANMU_MSG%\') '
                    f'ORDER BY id'
                )
                cursor = src.execute(sql, (last_raw_id, max_raw_id, *_IDENTITY_COMMANDS))
                while rows := cursor.fetchmany(5000):
                    for row_id, room_id, rec_utc, command, data_s in rows:
                        scanned_raw += 1
                        cmd = str(command or '')
                        try:
                            ts = epoch(rec_utc)
                            packet = json.loads(data_s)
                        except Exception:
                            continue
                        if not isinstance(packet, dict):
                            continue
                        identities, anchor_uid = extract_raw_identities(cmd, packet)
                        if anchor_uid or identities:
                            batch.add_room_touch(room_id, ts, anchor_uid)
                        for uid, uname, face, wealth in identities:
                            batch.add(uid, uname, face, wealth, ts)
                last_raw_id = max_raw_id

            if 'guard_snapshots' in tables:
                max_guard_id = src.execute('SELECT COALESCE(MAX(id), 0) FROM guard_snapshots').fetchone()[0]
                if max_guard_id > last_guard_id:
                    gcur = src.execute(
                        'SELECT id, room_id, observed_utc, data FROM guard_snapshots '
                        'WHERE id > ? AND id <= ? ORDER BY id',
                        (last_guard_id, max_guard_id),
                    )
                    while grows := gcur.fetchmany(500):
                        for _, room_id, obs_utc, gdata_s in grows:
                            scanned_guards += 1
                            try:
                                ts = epoch(obs_utc)
                                snap = json.loads(gdata_s)
                            except Exception:
                                continue
                            identities, anchor_uid = extract_guard_snapshot_identities(snap)
                            batch.add_room_touch(room_id, ts, anchor_uid)
                            for uid, uname, face, wealth in identities:
                                batch.add(uid, uname, face, wealth, ts)
                    last_guard_id = max_guard_id
        elif 'timeline' in tables:
            mode = 'timeline_fallback'
            max_tl_id = src.execute('SELECT COALESCE(MAX(id), 0) FROM timeline').fetchone()[0]
            if max_tl_id > last_tl_id:
                tcur = src.execute(
                    "SELECT id, room_id, at_utc, data FROM timeline "
                    "WHERE id > ? AND id <= ? AND kind != 'transcript' "
                    "AND (json_extract(data, '$.sender_uid') IS NOT NULL "
                    "     OR json_extract(data, '$.gift.sender_uid') IS NOT NULL) "
                    "ORDER BY id",
                    (last_tl_id, max_tl_id),
                )
                while trows := tcur.fetchmany(5000):
                    for _, room_id, at_utc, tdata_s in trows:
                        scanned_timeline += 1
                        try:
                            ts = epoch(at_utc)
                            tdata = json.loads(tdata_s)
                        except Exception:
                            continue
                        extracted = extract_timeline_identity(tdata)
                        if extracted is not None:
                            uid, uname = extracted
                            batch.add_room_touch(room_id, ts)
                            batch.add(uid, uname, None, 0, ts)
                last_tl_id = max_tl_id

    with wh:
        touched_users, touched_faces = batch.flush(wh, registry, delta=delta)
        if touched_users > 0 or touched_faces > 0:
            _mark_resolution_dirty(wh)
        wh.execute(
            """
            INSERT INTO meta_source_cursors (
                source_name, db_path, last_raw_event_id, last_guard_snapshot_id,
                last_timeline_id, extractor_version, updated_at_utc
            ) VALUES (?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(source_name) DO UPDATE SET
                db_path = excluded.db_path,
                last_raw_event_id = excluded.last_raw_event_id,
                last_guard_snapshot_id = excluded.last_guard_snapshot_id,
                last_timeline_id = excluded.last_timeline_id,
                extractor_version = excluded.extractor_version,
                updated_at_utc = excluded.updated_at_utc
            """,
            (source_name, str(resolved_db), last_raw_id, last_guard_id, last_tl_id, EXTRACTOR_VERSION, utc_now_iso()),
        )

    return {
        'source_name': source_name,
        'mode': mode,
        'scanned_raw_events': scanned_raw,
        'scanned_guard_snapshots': scanned_guards,
        'scanned_timeline_rows': scanned_timeline,
        'touched_users': touched_users,
        'touched_faces': touched_faces,
        'last_raw_event_id': last_raw_id,
        'last_guard_snapshot_id': last_guard_id,
        'last_timeline_id': last_tl_id,
    }


def _compute_session_key(config: dict[str, Any]) -> str:
    wf_key = config.get('workflow_key')
    if isinstance(wf_key, str) and wf_key.strip():
        return wf_key.strip()
    raw = json.dumps(
        [str(Path(config['database']).resolve()), str(config['room_id']), str(config['start_utc'])],
        ensure_ascii=False,
    )
    return hashlib.sha256(raw.encode()).hexdigest()[:24]


def session_sealed_for_warehouse(workflow: dict[str, Any], state: dict[str, Any]) -> bool:
    """已完成终审，或已下播封口并停在 attention 的场次可进入数仓与身份回填。"""
    stage = workflow.get('stage')
    if stage == 'completed':
        return True
    if stage == 'attention':
        return isinstance(state, dict) and frozen_identity(state)
    return False


def _transcript_basis(
    config: dict[str, Any],
    has_verified_reviews: bool,
    talk_verified: bool,
    *,
    stage: str = 'completed',
) -> str:
    mode = config.get('content_mode', 'music')
    workspace = Path(config['workspace'])
    if mode == 'talk':
        if stage == 'completed' and talk_verified:
            return 'finalized_talk'
        return 'offline_asr' if config.get('offline_segments') else 'realtime_asr'
    if config.get('offline_segments'):
        if stage == 'completed' and ((workspace / 'finalize/completed.json').is_file() or has_verified_reviews):
            return 'finalized_music'
        return 'offline_asr'
    return 'realtime_asr'


def _completed_talk_rows(config):
    if config.get('content_mode') == 'talk' and config.get('talk_finalize'):
        from .talk_finalize import completed_rows
        return completed_rows(config)
    return None


def _project_transcripts(config, skey, start_ts, cutoff_ts, talk_rows):
    from .talk_finalize import overlay_revisions

    workspace = Path(config['workspace'])
    has_corrections = (workspace / 'transcript_corrections.json').is_file()
    session_source = scope_source(read_session_source({
        **config, '_skip_talk_revisions': True, '_talk_validation_only': not has_corrections,
    }, end=iso(cutoff_ts + 1)), config['start_utc'], cutoff_ts)
    if talk_rows is not None:
        session_source = overlay_revisions(session_source, talk_rows)
    corrections = {}
    if has_corrections:
        corrections, _ = correction_context(workspace, session_source, warehouse_database=config.get('warehouse_database'))
    annotations = read_annotations(workspace)
    known_songs = set(config.get('approved_songs', [])) | set(verified_titles(workspace))
    reviews_by_seq: dict[int, dict[str, Any]] = {}
    for rev in annotations.get('reviews', []):
        if isinstance(rev, dict) and type(rev.get('seq')) is int:
            reviews_by_seq[rev['seq']] = rev

    transcript_rows: list[tuple[Any, ...]] = []
    has_verified_reviews = False
    for seg in session_source['segments']:
        if not (seg.get('is_final') and seg.get('text')):
            continue
        s_ts, e_ts = epoch(seg['start_utc']), epoch(seg['end_utc'])
        if not (start_ts <= s_ts <= e_ts <= cutoff_ts):
            continue
        seq = int(seg['seq'])
        corr = corrections.get(seq, {})
        seg_corr = seg.get('corrected_text')
        final_text = (
            corr.get('corrected_text')
            or (seg_corr if isinstance(seg_corr, str) and seg_corr.strip() else None)
            or seg['text']
        )
        rev = reviews_by_seq.get(seq)
        label_val = None
        msrc_val = None
        song_val = None
        if rev and rev.get('fingerprint') == fingerprint(seg):
            has_verified_reviews = True
            if rev.get('label') in ('singing', 'speaking', 'mixed', 'unknown'):
                label_val = rev['label']
            if rev.get('music_source') in ('probable_live', 'recording', 'uncertain', 'none'):
                msrc_val = rev['music_source']
            if isinstance(rev.get('song'), str) and rev['song'] in known_songs:
                song_val = rev['song']
        transcript_rows.append((skey, seq, s_ts, e_ts, label_val, msrc_val, song_val, final_text))
    return transcript_rows, has_verified_reviews


def _insert_transcripts(wh, rows):
    wh.executemany('''INSERT INTO fact_transcripts (
        session_key, seq, start_ts, end_ts, activity_label, music_source, song_title, text
    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)''', rows)


def _read_session_raw_and_identities(
    resolved_db: Path,
    room_id: str,
    start_ts: float,
    cutoff_ts: float,
) -> tuple[list[tuple[int, str, str, dict[str, Any]]], list[tuple[int, str, str, dict[str, Any]]], _IdentityBatch]:
    raw_rows: list[tuple[int, str, str, dict[str, Any]]] = []
    tl_rows: list[tuple[int, str, str, dict[str, Any]]] = []
    batch = _IdentityBatch()
    with open_readonly_sqlite(resolved_db) as src:
        src.execute('BEGIN')
        tables = _source_tables(src)
        lo_iso = iso(start_ts - 60.0)
        hi_iso = iso(cutoff_ts + 60.0)
        if 'raw_events' in tables:
            for rid_id, rec_utc, cmd, data_s in src.execute(
                'SELECT id, received_utc, command, data FROM raw_events '
                'WHERE room_id = ? AND received_utc >= ? AND received_utc <= ? ORDER BY id',
                (room_id, lo_iso, hi_iso),
            ):
                try:
                    pkt = json.loads(data_s)
                except Exception:
                    continue
                if isinstance(pkt, dict):
                    raw_rows.append((rid_id, rec_utc, str(cmd or ''), pkt))
                    identities, anchor_uid = extract_raw_identities(str(cmd or ''), pkt)
                    rec_ts = epoch(rec_utc)
                    if anchor_uid:
                        batch.add_room_touch(room_id, rec_ts, anchor_uid)
                    for uid, uname, face, wealth in identities:
                        batch.add(uid, uname, face, wealth, rec_ts)
        if not raw_rows and 'timeline' in tables:
            for tl_id, kind, at_utc, data_s in src.execute(
                'SELECT id, kind, at_utc, data FROM timeline '
                'WHERE room_id = ? AND at_utc >= ? AND at_utc <= ? ORDER BY id',
                (room_id, lo_iso, hi_iso),
            ):
                try:
                    tdata = json.loads(data_s)
                except Exception:
                    continue
                if isinstance(tdata, dict):
                    tl_rows.append((tl_id, str(kind), at_utc, tdata))
                    extracted = extract_timeline_identity(tdata)
                    if extracted is not None:
                        batch.add(extracted[0], extracted[1], None, 0, epoch(at_utc))
    return raw_rows, tl_rows, batch


def _plan_session_ingest(
    wh: sqlite3.Connection,
    warehouse_path: Path,
    session_dir: Path,
    source_by_db: dict[Path, str],
    force_reingest: bool,
    registry: _RoomRegistry | None = None,
    *,
    defer_talk_refresh: bool = False,
) -> tuple[dict[str, Any] | None, dict[str, Any] | None]:
    """主线程快速预筛：跳过已完成或处理仅转写刷新，需要完整解码时返回可序列化任务规格。"""
    wf_path = session_dir / 'workflow.json'
    cfg_path = session_dir / 'config.json'
    state_path = session_dir / 'state.json'
    if (any(p.is_symlink() for p in (wf_path, cfg_path, state_path))
            or not (wf_path.is_file() and cfg_path.is_file() and state_path.is_file())):
        return {'status': 'skipped_incomplete'}, None

    workflow = json.loads(wf_path.read_text())
    state_data = json.loads(state_path.read_text())
    if not session_sealed_for_warehouse(workflow, state_data):
        return {'status': 'skipped_not_completed'}, None
    stage = str(workflow.get('stage') or '')

    config = load_config(cfg_path)
    db_path = Path(config['database'])
    assert_distinct_warehouse_path(warehouse_path, [db_path])
    resolved_db = db_path.resolve()

    skey = _compute_session_key(config)
    existing = wh.execute(
        'SELECT extractor_version, transcript_basis, start_ts, cutoff_ts FROM dim_sessions WHERE session_key = ?',
        (skey,),
    ).fetchone()
    current = existing is not None and existing[0] == EXTRACTOR_VERSION and not force_reingest
    can_refresh_talk = (
        current and stage == 'completed'
        and existing[1] in ('realtime_asr', 'offline_asr')
        and config.get('content_mode') == 'talk'
        and (bool(config.get('talk_finalize')) or (existing[1] == 'realtime_asr' and bool(config.get('offline_segments'))))
    )
    def _has_music_finalization_signal() -> bool:
        if (session_dir / 'finalize/completed.json').is_file():
            return True
        ann_path = session_dir / 'annotations.json'
        if not ann_path.is_file() or ann_path.is_symlink():
            return False
        try:
            data = json.loads(ann_path.read_text())
        except (OSError, ValueError):
            return False
        return isinstance(data, dict) and bool(data.get('reviews'))

    can_refresh_music = (
        current and stage == 'completed'
        and existing[1] in ('realtime_asr', 'offline_asr')
        and config.get('content_mode', 'music') == 'music'
        and bool(config.get('offline_segments'))
        and (existing[1] == 'realtime_asr' or _has_music_finalization_signal())
    )
    if current and not (can_refresh_talk or can_refresh_music):
        return {'status': 'skipped_already_ingested', 'session_key': skey}, None

    talk_rows = _completed_talk_rows(config) if stage == 'completed' else None
    if current and can_refresh_talk and talk_rows is None and not (
        existing[1] == 'realtime_asr' and bool(config.get('offline_segments'))
    ):
        return {'status': 'skipped_already_ingested', 'session_key': skey}, None

    start_ts = epoch(config['start_utc'])
    cutoff_ts = min(float(state_data.get('cutoff', state_data.get('last_live_at', start_ts))), float(config['deadline']))
    if cutoff_ts < start_ts:
        raise ValueError(f'场次 {skey} 的截止时间早于开播时间')

    # 范围不变时只刷新转写；若封口范围也变化，其他事实表须随场次一起重入。
    if current and (start_ts, cutoff_ts) == existing[2:]:
        if defer_talk_refresh:
            return {'status': '_defer_talk_refresh'}, None
        transcript_rows, has_verified_reviews = _project_transcripts(config, skey, start_ts, cutoff_ts, talk_rows)
        new_basis = _transcript_basis(config, has_verified_reviews, talk_rows is not None, stage=stage)
        if new_basis == existing[1]:
            return {'status': 'skipped_already_ingested', 'session_key': skey}, None
        with wh:
            changed = wh.execute('''UPDATE dim_sessions SET transcript_basis = ?, ingested_at_utc = ?
                WHERE session_key = ? AND extractor_version = ? AND transcript_basis = ?
                AND start_ts = ? AND cutoff_ts = ?''', (new_basis, utc_now_iso(), skey, *existing)).rowcount
            if changed:
                wh.execute('DELETE FROM fact_transcripts WHERE session_key = ?', (skey,))
                _insert_transcripts(wh, transcript_rows)
        if changed:
            if new_basis == 'finalized_talk' or config.get('content_mode') == 'talk':
                return {'status': 'refreshed_talk_transcript', 'session_key': skey, 'transcripts': len(transcript_rows)}, None
            return {'status': 'refreshed_music_transcript', 'session_key': skey, 'transcripts': len(transcript_rows)}, None
        return {'status': 'skipped_already_ingested', 'session_key': skey}, None

    source_instance = source_by_db.get(resolved_db) or ('anonymous' if config.get('local_only') else 'account')
    room_id = str(config['room_id'])
    platform_room_id = str(config.get('platform_room_id') or room_id)
    reg_hint = registry.lookup(
        anchor_uid=pos_int(config.get('anchor_uid')),
        room_ids=(platform_room_id, room_id),
    ) if registry else None
    db_row = wh.execute(
        'SELECT anchor_uid FROM dim_rooms WHERE (room_id IN (?, ?) OR short_room_id IN (?, ?)) '
        'AND anchor_uid IS NOT NULL LIMIT 1',
        (room_id, platform_room_id, room_id, platform_room_id),
    ).fetchone()
    db_anchor_hint = int(db_row[0]) if db_row and db_row[0] else None

    return None, {
        'config': config,
        'stage': stage,
        'talk_rows': talk_rows,
        'skey': skey,
        'resolved_db': str(resolved_db),
        'source_instance': source_instance,
        'room_id': room_id,
        'platform_room_id': platform_room_id,
        'start_ts': start_ts,
        'cutoff_ts': cutoff_ts,
        'reg_anchor_hint': reg_hint.anchor_uid if reg_hint and reg_hint.anchor_uid else None,
        'db_anchor_hint': db_anchor_hint,
    }


def _extract_session_work_item(spec: dict[str, Any]) -> dict[str, Any]:
    """纯只读、可跨进程并行的单场提取：读取源库原始报文并完成指标/事件/连麦解码（不碰数仓与磁盘标注历史）。"""
    config = spec['config']
    room_id = spec['room_id']
    platform_room_id = spec['platform_room_id']
    start_ts = spec['start_ts']
    cutoff_ts = spec['cutoff_ts']

    raw_rows, tl_rows, batch = _read_session_raw_and_identities(
        Path(spec['resolved_db']), room_id, start_ts, cutoff_ts,
    )
    metric_rows = extract_room_metrics(room_id, start_ts, cutoff_ts, raw_rows)
    worker_anchor = (
        batch.room_anchors.get(room_id)
        or batch.room_anchors.get(platform_room_id)
        or spec['reg_anchor_hint']
        or pos_int(config.get('anchor_uid'))
        or spec['db_anchor_hint']
    )
    norm_events = extract_session_events(
        room_id, start_ts, cutoff_ts, raw_rows, tl_rows, anchor_uid=worker_anchor,
    )
    cohost_rows = extract_cohost_intervals(
        room_id,
        start_ts,
        cutoff_ts,
        raw_rows,
        platform_room_id=platform_room_id,
        anchor_uid=worker_anchor,
    )
    return {
        'batch_users': batch.users,
        'batch_faces': batch.faces,
        'batch_room_anchors': batch.room_anchors,
        'batch_room_times': batch.room_times,
        'metric_rows': metric_rows,
        'worker_anchor': worker_anchor,
        'norm_events': norm_events,
        'cohost_rows': cohost_rows,
    }


def _commit_extracted_session(
    wh: sqlite3.Connection,
    spec: dict[str, Any],
    extracted: dict[str, Any],
    registry: _RoomRegistry | None = None,
    delta: _DictionaryDelta | None = None,
) -> dict[str, Any]:
    """主线程按确定性顺序完成转写投影与入库提交；若房间主播 UID 刚被前序场发现，则从同一快照重提整场。"""
    config = spec['config']
    skey = spec['skey']
    resolved_db = Path(spec['resolved_db'])
    source_instance = spec['source_instance']
    room_id = spec['room_id']
    platform_room_id = spec['platform_room_id']
    start_ts = spec['start_ts']
    cutoff_ts = spec['cutoff_ts']
    talk_rows = spec['talk_rows']

    # 转写投影可能读取正在更新的数仓或落盘标注历史，严格留在主线程按原顺序执行。
    transcript_rows, has_verified_reviews = _project_transcripts(config, skey, start_ts, cutoff_ts, talk_rows)

    batch = _IdentityBatch()
    batch.users = extracted['batch_users']
    batch.faces = extracted['batch_faces']
    batch.room_anchors = extracted['batch_room_anchors']
    batch.room_times = extracted['batch_room_times']
    metric_rows = extracted['metric_rows']
    norm_events = extracted['norm_events']
    cohost_rows = extracted['cohost_rows']

    reg_meta = registry.lookup(
        anchor_uid=pos_int(config.get('anchor_uid')) or batch.room_anchors.get(room_id),
        room_ids=(platform_room_id, room_id),
    ) if registry else None

    existing_room_rows = wh.execute(
        'SELECT room_id, anchor_uid, short_room_id, room_label, track_category FROM dim_rooms '
        'WHERE room_id IN (?, ?) OR short_room_id IN (?, ?)',
        (room_id, platform_room_id, room_id, platform_room_id),
    ).fetchall()
    db_anchor = next((int(r[1]) for r in existing_room_rows if r[1]), None)
    known_anchor = (
        batch.room_anchors.get(room_id)
        or batch.room_anchors.get(platform_room_id)
        or (reg_meta.anchor_uid if reg_meta and reg_meta.anchor_uid else None)
        or pos_int(config.get('anchor_uid'))
        or db_anchor
    )
    if known_anchor != extracted['worker_anchor']:
        raw_rows, tl_rows, batch = _read_session_raw_and_identities(resolved_db, room_id, start_ts, cutoff_ts)
        metric_rows = extract_room_metrics(room_id, start_ts, cutoff_ts, raw_rows)
        reg_meta = registry.lookup(
            anchor_uid=pos_int(config.get('anchor_uid')) or batch.room_anchors.get(room_id),
            room_ids=(platform_room_id, room_id),
        ) if registry else None
        known_anchor = (
            batch.room_anchors.get(room_id)
            or batch.room_anchors.get(platform_room_id)
            or (reg_meta.anchor_uid if reg_meta and reg_meta.anchor_uid else None)
            or pos_int(config.get('anchor_uid'))
            or db_anchor
        )
        norm_events = extract_session_events(
            room_id, start_ts, cutoff_ts, raw_rows, tl_rows, anchor_uid=known_anchor,
        )
        cohost_rows = extract_cohost_intervals(
            room_id,
            start_ts,
            cutoff_ts,
            raw_rows,
            platform_room_id=platform_room_id,
            anchor_uid=known_anchor,
        )

    if known_anchor:
        anchor_rows = wh.execute(
            'SELECT room_id, anchor_uid, short_room_id, room_label, track_category FROM dim_rooms WHERE anchor_uid = ?',
            (known_anchor,),
        ).fetchall()
        for r in anchor_rows:
            if r not in existing_room_rows:
                existing_room_rows.append(r)
        if registry:
            reg_meta = registry.lookup(
                anchor_uid=known_anchor,
                room_ids=(platform_room_id, room_id, *(r[0] for r in existing_room_rows), *(r[2] for r in existing_room_rows)),
            )

    all_candidate_rids = [
        platform_room_id,
        room_id,
        *(r[0] for r in existing_room_rows),
        *(r[2] for r in existing_room_rows if r[2]),
        *(reg_meta.all_room_ids() if reg_meta else ()),
    ]
    canonical_room_id = (
        reg_meta.canonical_room_id
        if reg_meta and reg_meta.has_explicit_canonical and reg_meta.canonical_room_id
        else _pick_canonical_room_id(all_candidate_rids)
    )
    short_room_id = (
        reg_meta.short_room_id
        if reg_meta and reg_meta.short_room_id and reg_meta.short_room_id != canonical_room_id
        else _pick_short_room_id(canonical_room_id, all_candidate_rids)
    )

    # 仅依据公屏非礼物互动判定房间是否允许展示外房粉丝牌，避免受 SEND_GIFT_V2 外层 medal_info 污染。
    ext_probe_events = [ev for ev in norm_events if ev.get('kind') in ('danmaku', 'entry', 'like')]
    observed_medal_ruids = {ev['medal_ruid'] for ev in ext_probe_events if ev.get('medal_ruid')}
    self_room_aliases = {x for x in (room_id, platform_room_id, canonical_room_id, short_room_id, '0') if x}
    allows_ext = 0
    if known_anchor and any(ruid != known_anchor for ruid in observed_medal_ruids):
        allows_ext = 1
    elif not known_anchor and len(observed_medal_ruids) >= 2:
        allows_ext = 1
    elif any(
        ev.get('medal_room_id') and ev['medal_room_id'] not in self_room_aliases
        for ev in ext_probe_events
    ):
        allows_ext = 1

    cfg_track = config.get('track_category')
    cfg_track_clean = cfg_track.strip() if isinstance(cfg_track, str) and cfg_track.strip() else None
    existing_track = next((r[4] for r in existing_room_rows if r[4]), None)
    clear_track = bool(reg_meta and reg_meta.clear_track_category)
    if clear_track:
        track_cat: str | None = None
    elif reg_meta and reg_meta.track_category:
        track_cat = reg_meta.track_category
    elif cfg_track_clean:
        track_cat = cfg_track_clean
    elif config.get('content_mode') == 'music':
        track_cat = 'virtual_music'
    elif existing_track:
        track_cat = existing_track
    else:
        track_cat = None

    room_label = _choose_best_label([
        reg_meta.room_label if reg_meta else None,
        config.get('label'),
        *(r[3] for r in existing_room_rows),
    ])

    basis = _transcript_basis(
        config, has_verified_reviews, talk_rows is not None, stage=spec.get('stage', 'completed'),
    )
    now_str = utc_now_iso()

    with wh:
        _mark_resolution_dirty(wh)
        batch.flush(wh, registry, delta=delta)
        wh.execute(
            """
            INSERT INTO dim_rooms (
                room_id, anchor_uid, short_room_id, room_label, track_category,
                allows_ext_medal, first_seen_ts, last_seen_ts
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(room_id) DO UPDATE SET
                anchor_uid = COALESCE(dim_rooms.anchor_uid, excluded.anchor_uid),
                short_room_id = COALESCE(excluded.short_room_id, dim_rooms.short_room_id),
                room_label = CASE
                    WHEN excluded.room_label IS NOT NULL AND excluded.room_label NOT LIKE '匿名房间 %'
                         AND (dim_rooms.room_label IS NULL
                              OR dim_rooms.room_label LIKE '匿名房间 %'
                              OR ((dim_rooms.room_label LIKE '%(短号%' OR dim_rooms.room_label LIKE '%（短号%')
                                  AND excluded.room_label NOT LIKE '%(短号%'
                                  AND excluded.room_label NOT LIKE '%（短号%'))
                    THEN excluded.room_label
                    ELSE COALESCE(dim_rooms.room_label, excluded.room_label)
                END,
                track_category = CASE
                    WHEN ? = 1 THEN NULL
                    ELSE COALESCE(excluded.track_category, dim_rooms.track_category)
                END,
                allows_ext_medal = MAX(dim_rooms.allows_ext_medal, excluded.allows_ext_medal),
                first_seen_ts = MIN(dim_rooms.first_seen_ts, excluded.first_seen_ts),
                last_seen_ts = MAX(dim_rooms.last_seen_ts, excluded.last_seen_ts)
            """,
            (
                canonical_room_id,
                known_anchor,
                short_room_id,
                room_label,
                track_cat,
                allows_ext,
                start_ts,
                cutoff_ts,
                1 if clear_track else 0,
            ),
        )
        wh.execute('DELETE FROM fact_cohost_intervals WHERE session_key = ?', (skey,))
        wh.execute('DELETE FROM fact_room_metrics WHERE session_key = ?', (skey,))
        wh.execute('DELETE FROM fact_session_presence WHERE session_key = ?', (skey,))
        wh.execute('DELETE FROM fact_events WHERE session_key = ?', (skey,))
        wh.execute('DELETE FROM fact_transcripts WHERE session_key = ?', (skey,))
        wh.execute('DELETE FROM dim_sessions WHERE session_key = ?', (skey,))
        wh.execute(
            """
            INSERT INTO dim_sessions (
                session_key, room_id, anchor_uid, room_label, track_category, source_instance,
                source_db_path, workspace_path, start_ts, cutoff_ts, transcript_basis,
                extractor_version, ingested_at_utc
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                skey, canonical_room_id, known_anchor, room_label, track_cat, source_instance,
                str(resolved_db), str(Path(config['workspace']).resolve()), start_ts, cutoff_ts,
                basis, EXTRACTOR_VERSION, now_str,
            ),
        )
        _insert_transcripts(wh, transcript_rows)
        if norm_events:
            wh.executemany(
                """
                INSERT INTO fact_events (
                    session_key, event_seq, room_id, event_ts, time_source, kind,
                    is_mystery, raw_uid, raw_uname, clue_first_char, clue_md5, clue_face_sha1, clue_crc32,
                    inferred_uid, inference_method, wealth_level, guard_level,
                    medal_ruid, medal_room_id, medal_name, medal_level,
                    worn_medal_ruid, worn_medal_name, worn_medal_level, worn_medal_guard_level,
                    gift_id, gift_name, blind_orig_name, quantity, coin_type,
                    paid_milli_yuan, output_milli_yuan, content_text, source_ref
                ) VALUES (
                    ?, ?, ?, ?, ?, ?,
                    ?, ?, ?, ?, ?, ?, ?,
                    ?, ?, ?, ?,
                    ?, ?, ?, ?,
                    ?, ?, ?, ?,
                    ?, ?, ?, ?, ?,
                    ?, ?, ?, ?
                )
                """,
                [
                    (
                        skey, idx + 1, canonical_room_id, ev['event_ts'], ev['time_source'], ev['kind'],
                        ev['is_mystery'], ev['raw_uid'], ev['raw_uname'], ev['clue_first_char'],
                        ev['clue_md5'], ev['clue_face_sha1'], ev['clue_crc32'],
                        ev['inferred_uid'], ev['inference_method'], ev['wealth_level'], ev['guard_level'],
                        ev['medal_ruid'], ev['medal_room_id'], ev['medal_name'], ev['medal_level'],
                        ev.get('worn_medal_ruid'), ev.get('worn_medal_name'),
                        ev.get('worn_medal_level'), ev.get('worn_medal_guard_level'),
                        ev['gift_id'], ev['gift_name'], ev['blind_orig_name'], ev['quantity'], ev['coin_type'],
                        ev['paid_milli_yuan'], ev['output_milli_yuan'], ev['content_text'], ev['source_ref'],
                    )
                    for idx, ev in enumerate(norm_events)
                ],
            )
        if metric_rows:
            wh.executemany(
                """
                INSERT INTO fact_room_metrics (
                    session_key, minute_ts, room_id, online_count, watched_count, fans_count, fans_club_count
                ) VALUES (?, ?, ?, ?, ?, ?, ?)
                """,
                [
                    (
                        skey, m['minute_ts'], canonical_room_id,
                        m['online_count'], m['watched_count'], m['fans_count'], m['fans_club_count'],
                    )
                    for m in metric_rows
                ],
            )
        if cohost_rows:
            wh.executemany(
                """
                INSERT INTO fact_cohost_intervals (
                    session_key, interval_seq, room_id, kind, start_ts, end_ts,
                    battle_id, opponent_uid, opponent_room_id, opponent_uname, raw_summary_json
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                [
                    (
                        skey, idx + 1, canonical_room_id, row['kind'], row['start_ts'], row['end_ts'],
                        row['battle_id'], row['opponent_uid'], row['opponent_room_id'],
                        row['opponent_uname'], row['raw_summary_json'],
                    )
                    for idx, row in enumerate(cohost_rows)
                ],
            )

    return {
        'status': 'ingested',
        'session_key': skey,
        'transcripts': len(transcript_rows),
        'events': len(norm_events),
        'room_metric_rows': len(metric_rows),
        'cohost_intervals': len(cohost_rows),
    }


def _ingest_completed_session(
    wh: sqlite3.Connection,
    warehouse_path: Path,
    session_dir: Path,
    source_by_db: dict[Path, str],
    force_reingest: bool,
    registry: _RoomRegistry | None = None,
    delta: _DictionaryDelta | None = None,
) -> dict[str, Any]:
    quick_res, spec = _plan_session_ingest(
        wh, warehouse_path, session_dir, source_by_db, force_reingest, registry=registry,
    )
    if quick_res is not None or spec is None:
        return quick_res or {'status': 'skipped_incomplete'}
    extracted = _extract_session_work_item(spec)
    return _commit_extracted_session(wh, spec, extracted, registry=registry, delta=delta)


_PRESENCE_WORKER_STATE: dict[str, Any] = {}


_MULTI_FACE_OWNER = object()


def _load_resolution_maps(
    conn: sqlite3.Connection,
) -> tuple[dict[str, int], dict[int, tuple[str, str | None]], dict[tuple[str, str], list[int]], dict[str, int]]:
    md5_to_uid: dict[str, int] = {}
    uid_crc_fchar: dict[int, tuple[str, str | None]] = {}
    crc_candidates: dict[tuple[str, str], list[int]] = {}
    for uid, md5, crc, fchar in conn.execute('SELECT uid, uid_md5, uid_crc32, first_char FROM dim_users'):
        u = int(uid)
        md5_to_uid[md5] = u
        uid_crc_fchar[u] = (crc, fchar)
        if fchar is not None:
            crc_candidates.setdefault((crc, fchar), []).append(u)

    face_owner: dict[str, Any] = {}
    for fsha, uid in conn.execute('SELECT face_sha1, uid FROM dim_user_faces'):
        u = int(uid)
        prev = face_owner.get(fsha)
        if prev is None:
            face_owner[fsha] = u
        elif prev != u:
            face_owner[fsha] = _MULTI_FACE_OWNER
    unique_face = {fsha: u for fsha, u in face_owner.items() if u is not _MULTI_FACE_OWNER}
    return md5_to_uid, uid_crc_fchar, crc_candidates, unique_face


def _aggregate_presence_for_sessions(
    conn: sqlite3.Connection,
    session_keys: list[str],
    md5_to_uid: dict[str, int],
    uid_crc_fchar: dict[int, tuple[str, str | None]],
    unique_face: dict[str, int],
) -> list[tuple[Any, ...]]:
    """按主键 (session_key, event_seq) 单遍流式聚合 fact_session_presence，与 v_resolved_events 口径逐行等价。"""
    out_rows: list[tuple[Any, ...]] = []
    sql = """
        SELECT
            event_seq, room_id, event_ts, kind, is_mystery,
            raw_uid, clue_first_char, clue_md5, clue_face_sha1, clue_crc32,
            resolved_crc32_uid, inferred_uid, inference_method,
            wealth_level, guard_level,
            medal_ruid, medal_room_id, medal_name, medal_level,
            worn_medal_ruid, worn_medal_name, worn_medal_level, worn_medal_guard_level,
            paid_milli_yuan, output_milli_yuan
        FROM fact_events
        WHERE session_key = ?
        ORDER BY event_seq
    """
    for skey in session_keys:
        actors: dict[str, list[Any]] = {}
        for row in conn.execute(sql, (skey,)):
            (
                ev_seq, room_id, ev_ts, kind, is_mystery,
                raw_uid, clue_fc, clue_md5, clue_face, clue_crc,
                res_crc_uid, inf_uid, inf_method,
                wealth, guard,
                m_ruid, m_rid, m_name, m_lv,
                wm_ruid, wm_name, wm_lv, wm_gl,
                paid, output,
            ) = row

            if is_mystery == 1:
                resolved_uid = None
                actor_key = f'mystery:{skey}:{ev_seq}'
            elif inf_method == 'blind_box_first_rank_window':
                resolved_uid = None
                actor_key = f'anon:{skey}:{ev_seq}'
            else:
                u_md5 = (
                    md5_to_uid.get(clue_md5)
                    if (is_mystery == 0 and raw_uid is None and clue_md5 is not None)
                    else None
                )
                u_face_uid = None
                if (
                    is_mystery == 0
                    and raw_uid is None
                    and u_md5 is None
                    and (kind != 'danmaku' or res_crc_uid is None)
                    and clue_face is not None
                ):
                    f_uid = unique_face.get(clue_face)
                    if f_uid is not None:
                        meta = uid_crc_fchar.get(f_uid)
                        if meta is not None:
                            u_crc, u_fchar = meta
                            if kind != 'danmaku':
                                u_face_uid = f_uid
                            elif clue_crc is not None:
                                if clue_crc == u_crc:
                                    u_face_uid = f_uid
                            elif clue_fc is None or u_fchar is None or clue_fc == u_fchar:
                                u_face_uid = f_uid

                eff_uid = (
                    raw_uid if raw_uid is not None
                    else u_md5 if u_md5 is not None
                    else res_crc_uid if res_crc_uid is not None
                    else u_face_uid if u_face_uid is not None
                    else inf_uid
                )
                if eff_uid is not None:
                    resolved_uid = eff_uid
                    actor_key = f'uid:{eff_uid}'
                elif clue_md5 is not None:
                    resolved_uid = None
                    actor_key = f'md5:{clue_md5}'
                elif clue_crc is not None:
                    resolved_uid = None
                    actor_key = (
                        f'crc32:{room_id}:{clue_crc}:{clue_fc}'
                        if clue_fc is not None
                        else f'crc32:{room_id}:{clue_crc}'
                    )
                else:
                    resolved_uid = None
                    actor_key = f'anon:{skey}:{ev_seq}'

            acc = actors.get(actor_key)
            if acc is None:
                # [0:room_id, 1:resolved_uid, 2:first_ts, 3:last_ts,
                #  4:entry, 5:danmaku, 6:like, 7:gift, 8:paid, 9:output,
                #  10:max_wealth, 11:min_guard,
                #  12:m_key, 13:m_ruid, 14:m_rid, 15:m_name, 16:m_lv,
                #  17:wm_key, 18:wm_ruid, 19:wm_name, 20:wm_lv, 21:wm_gl]
                acc = [
                    room_id, resolved_uid, ev_ts, ev_ts,
                    0, 0, 0, 0, 0, 0,
                    None, None,
                    None, None, None, None, None,
                    None, None, None, None, None,
                ]
                actors[actor_key] = acc
            else:
                if room_id < acc[0]:
                    acc[0] = room_id
                if resolved_uid is not None and (acc[1] is None or resolved_uid > acc[1]):
                    acc[1] = resolved_uid
                if ev_ts < acc[2]:
                    acc[2] = ev_ts
                if ev_ts > acc[3]:
                    acc[3] = ev_ts

            if kind == 'entry':
                acc[4] += 1
            elif kind == 'danmaku':
                acc[5] += 1
            elif kind == 'like':
                acc[6] += 1
            elif kind in ('gift', 'guard', 'sc'):
                acc[7] += 1

            if paid:
                acc[8] += paid
            if output:
                acc[9] += output
            if wealth is not None and (acc[10] is None or wealth > acc[10]):
                acc[10] = wealth
            if guard in (1, 2, 3) and (acc[11] is None or guard < acc[11]):
                acc[11] = guard

            if m_lv is not None or m_name is not None or m_ruid is not None:
                m_key = (ev_ts, ev_seq)
                if acc[12] is None or m_key > acc[12]:
                    acc[12] = m_key
                    acc[13] = m_ruid
                    acc[14] = m_rid
                    acc[15] = m_name
                    acc[16] = m_lv

            if wm_lv is not None or wm_name is not None or wm_ruid is not None:
                wm_key = (ev_ts, ev_seq)
                if acc[17] is None or wm_key > acc[17]:
                    acc[17] = wm_key
                    acc[18] = wm_ruid
                    acc[19] = wm_name
                    acc[20] = wm_lv
                    acc[21] = wm_gl

        for actor_key, acc in actors.items():
            out_rows.append((
                skey, actor_key, acc[0], acc[1], acc[2], acc[3],
                acc[4], acc[5], acc[6], acc[7], acc[8], acc[9],
                0 if acc[10] is None else acc[10], acc[11],
                acc[13], acc[14], acc[15], acc[16],
                acc[18], acc[19], acc[20], acc[21],
            ))
    return out_rows


def _init_presence_worker(warehouse_path_str: str) -> None:
    conn = open_readonly_sqlite(Path(warehouse_path_str))
    md5_to_uid, uid_crc_fchar, _, unique_face = _load_resolution_maps(conn)
    _PRESENCE_WORKER_STATE.clear()
    _PRESENCE_WORKER_STATE['conn'] = conn
    _PRESENCE_WORKER_STATE['md5_to_uid'] = md5_to_uid
    _PRESENCE_WORKER_STATE['uid_crc_fchar'] = uid_crc_fchar
    _PRESENCE_WORKER_STATE['unique_face'] = unique_face


def _presence_worker_chunk(session_keys: list[str]) -> list[tuple[Any, ...]]:
    return _aggregate_presence_for_sessions(
        _PRESENCE_WORKER_STATE['conn'],
        session_keys,
        _PRESENCE_WORKER_STATE['md5_to_uid'],
        _PRESENCE_WORKER_STATE['uid_crc_fchar'],
        _PRESENCE_WORKER_STATE['unique_face'],
    )


def _resolve_danmaku_crc32_and_presence(
    wh: sqlite3.Connection,
    *,
    warehouse_path: Path | None = None,
    delta: _DictionaryDelta | None = None,
    ingested_session_keys: Iterable[str] = (),
    force_full: bool = False,
    workers: int | None = None,
) -> dict[str, int]:
    """双向消解匿名弹幕 crc32+首字（含同场/同房共现消歧与碰撞保护），并按脏场次单遍重建 presence。"""
    md5_to_uid, uid_crc_fchar, crc_candidates, unique_face = _load_resolution_maps(wh)
    ingested_set = set(ingested_session_keys)

    colliding_uids = {u for cands in crc_candidates.values() if len(cands) > 1 for u in cands}
    session_known: dict[str, set[int]] = {}
    room_known: dict[str, set[int]] = {}
    if colliding_uids:
        # 仅在确实存在 (crc32, 首字) 多候选碰撞时才扫描全库确凿出场集合，且物化唯一头像索引避免重复聚合。
        wh.execute('DROP TABLE IF EXISTS temp._tmp_unique_face_uid')
        wh.execute(
            'CREATE TEMP TABLE _tmp_unique_face_uid ('
            '  face_sha1 TEXT PRIMARY KEY, uid INTEGER NOT NULL'
            ') WITHOUT ROWID'
        )
        wh.executemany(
            'INSERT INTO temp._tmp_unique_face_uid (face_sha1, uid) VALUES (?, ?)',
            unique_face.items(),
        )
        for skey, rid, ruid in wh.execute(
            """
            SELECT
                e.session_key,
                e.room_id,
                COALESCE(e.raw_uid, u_md5.uid, u_face.uid, e.inferred_uid) AS firm_uid
            FROM fact_events e
            LEFT JOIN dim_users u_md5 ON e.is_mystery = 0 AND e.raw_uid IS NULL AND e.clue_md5 = u_md5.uid_md5
            LEFT JOIN temp._tmp_unique_face_uid u_face
                ON e.is_mystery = 0
               AND e.kind != 'danmaku'
               AND e.raw_uid IS NULL
               AND u_md5.uid IS NULL
               AND e.clue_face_sha1 = u_face.face_sha1
            WHERE e.is_mystery = 0
              AND e.inference_method IS NOT 'blind_box_first_rank_window'
              AND COALESCE(e.raw_uid, u_md5.uid, u_face.uid, e.inferred_uid) IS NOT NULL
            GROUP BY e.session_key, e.room_id, firm_uid
            """
        ):
            u_int = int(ruid)
            if u_int in colliding_uids:
                session_known.setdefault(skey, set()).add(u_int)
                room_known.setdefault(rid, set()).add(u_int)
        wh.execute('DROP TABLE IF EXISTS temp._tmp_unique_face_uid')

    updates: list[tuple[int | None, str | None, str, str, str, str | None]] = []
    need_full_crc_scan = force_full or delta is None or bool(delta.changed_crc32s) or bool(colliding_uids)
    groups: list[tuple[Any, ...]] = []
    if need_full_crc_scan:
        groups = wh.execute(
            """
            SELECT session_key, room_id, clue_crc32, clue_first_char,
                   MAX(COALESCE(resolved_crc32_uid, -1)) AS cur_uid,
                   MAX(COALESCE(crc32_status, '')) AS cur_status
            FROM fact_events
            WHERE kind = 'danmaku' AND is_mystery = 0 AND raw_uid IS NULL AND clue_crc32 IS NOT NULL
            GROUP BY session_key, room_id, clue_crc32, clue_first_char
            """
        ).fetchall()
    elif ingested_set:
        for chunk in _chunked(sorted(ingested_set)):
            ph = ','.join('?' for _ in chunk)
            groups.extend(
                wh.execute(
                    f"""
                    SELECT session_key, room_id, clue_crc32, clue_first_char,
                           MAX(COALESCE(resolved_crc32_uid, -1)) AS cur_uid,
                           MAX(COALESCE(crc32_status, '')) AS cur_status
                    FROM fact_events
                    WHERE session_key IN ({ph})
                      AND kind = 'danmaku' AND is_mystery = 0 AND raw_uid IS NULL AND clue_crc32 IS NOT NULL
                    GROUP BY session_key, room_id, clue_crc32, clue_first_char
                    """,
                    chunk,
                ).fetchall()
            )

    resolved_groups = 0
    ambiguous_groups = 0
    for skey, rid, crc, fchar, cur_uid, cur_status in groups:
        cands = crc_candidates.get((crc, fchar), []) if fchar else []
        new_uid: int | None = None
        new_status: str | None = None
        if len(cands) == 1:
            new_uid = cands[0]
            new_status = 'resolved'
            resolved_groups += 1
        elif len(cands) > 1:
            in_sess = [u for u in cands if u in session_known.get(skey, ())]
            if len(in_sess) == 1:
                new_uid = in_sess[0]
                new_status = 'resolved'
                resolved_groups += 1
            elif len(in_sess) > 1:
                new_uid = None
                new_status = 'ambiguous_crc32'
                ambiguous_groups += 1
            else:
                in_room = [u for u in cands if u in room_known.get(rid, ())]
                if len(in_room) == 1:
                    new_uid = in_room[0]
                    new_status = 'resolved'
                    resolved_groups += 1
                else:
                    new_uid = None
                    new_status = 'ambiguous_crc32'
                    ambiguous_groups += 1

        if (new_uid if new_uid is not None else -1) != cur_uid or (new_status or '') != cur_status:
            updates.append((new_uid, new_status, rid, crc, skey, fchar))

    crc_updated_sessions = {skey for _, _, _, _, skey, _ in updates}
    if updates:
        with wh:
            _mark_resolution_dirty(wh)
            wh.executemany(
                """
                UPDATE fact_events
                SET resolved_crc32_uid = ?, crc32_status = ?
                WHERE room_id = ? AND clue_crc32 = ? AND session_key = ?
                  AND kind = 'danmaku' AND is_mystery = 0
                  AND raw_uid IS NULL AND clue_first_char IS ?
                """,
                updates,
            )

    all_sessions = {r[0] for r in wh.execute('SELECT session_key FROM dim_sessions')}
    event_sessions = {
        r[0]
        for r in wh.execute(
            'SELECT s.session_key FROM dim_sessions s '
            'WHERE EXISTS(SELECT 1 FROM fact_events e WHERE e.session_key = s.session_key)'
        )
    }
    present_sessions = {r[0] for r in wh.execute('SELECT DISTINCT session_key FROM fact_session_presence')}
    orphan_sessions = present_sessions - all_sessions

    if force_full or delta is None:
        dirty_all = all_sessions
        target_sessions = sorted(event_sessions)
        full_presence_replace = True
    else:
        dirty = (ingested_set | crc_updated_sessions | (event_sessions - present_sessions)) & all_sessions
        touched_faces = set(delta.touched_faces)
        if delta.changed_fchar_uids:
            for chunk in _chunked(sorted(delta.changed_fchar_uids)):
                ph = ','.join('?' for _ in chunk)
                for (fsha,) in wh.execute(
                    f'SELECT DISTINCT face_sha1 FROM dim_user_faces WHERE uid IN ({ph})',
                    chunk,
                ):
                    touched_faces.add(fsha)
        if delta.new_md5s:
            for chunk in _chunked(sorted(delta.new_md5s)):
                ph = ','.join('?' for _ in chunk)
                for (skey,) in wh.execute(
                    f'SELECT DISTINCT session_key FROM fact_events WHERE clue_md5 IN ({ph})',
                    chunk,
                ):
                    dirty.add(skey)
        if touched_faces:
            for chunk in _chunked(sorted(touched_faces)):
                ph = ','.join('?' for _ in chunk)
                for (skey,) in wh.execute(
                    f'SELECT DISTINCT session_key FROM fact_events WHERE clue_face_sha1 IN ({ph})',
                    chunk,
                ):
                    dirty.add(skey)
        dirty_all = dirty & all_sessions
        target_sessions = sorted(dirty_all & event_sessions)
        full_presence_replace = bool(event_sessions) and event_sessions.issubset(dirty_all)

    insert_sql = """
        INSERT INTO fact_session_presence (
            session_key, actor_key, room_id, resolved_uid, first_event_ts, last_event_ts,
            entry_count, danmaku_count, like_count, gift_event_count,
            paid_milli_yuan, output_milli_yuan, max_wealth_level, guard_level,
            medal_ruid, medal_room_id, medal_name, medal_level,
            worn_medal_ruid, worn_medal_name, worn_medal_level, worn_medal_guard_level
        ) VALUES (
            ?, ?, ?, ?, ?, ?,
            ?, ?, ?, ?,
            ?, ?, ?, ?,
            ?, ?, ?, ?,
            ?, ?, ?, ?
        )
    """
    eff_workers = _resolve_worker_count(workers)
    with wh:
        if full_presence_replace:
            wh.execute('DELETE FROM fact_session_presence')
        else:
            to_delete = sorted(orphan_sessions | dirty_all)
            if to_delete:
                wh.executemany(
                    'DELETE FROM fact_session_presence WHERE session_key = ?',
                    [(skey,) for skey in to_delete],
                )
        if target_sessions:
            if eff_workers > 1 and len(target_sessions) >= 64 and warehouse_path is not None:
                chunk_size = max(16, min(64, (len(target_sessions) + eff_workers * 4 - 1) // (eff_workers * 4)))
                chunks = list(_chunked(target_sessions, chunk_size))
                pool_size = min(eff_workers, len(chunks))
                with ProcessPoolExecutor(
                    max_workers=pool_size,
                    initializer=_init_presence_worker,
                    initargs=(str(warehouse_path.resolve()),),
                ) as pool:
                    for rows_batch in _bounded_pool_map(pool, _presence_worker_chunk, chunks, pool_size * 2):
                        if rows_batch:
                            wh.executemany(insert_sql, rows_batch)
            else:
                for chunk in _chunked(target_sessions, 64):
                    rows_batch = _aggregate_presence_for_sessions(
                        wh, chunk, md5_to_uid, uid_crc_fchar, unique_face,
                    )
                    if rows_batch:
                        wh.executemany(insert_sql, rows_batch)
        wh.execute("DELETE FROM meta_sync_state WHERE key = 'resolution_dirty'")

    presence_rows = wh.execute('SELECT COUNT(*) FROM fact_session_presence').fetchone()[0]
    return {
        'updated_danmaku_groups': len(updates),
        'resolved_danmaku_groups': resolved_groups,
        'ambiguous_danmaku_groups': ambiguous_groups,
        'presence_rows': presence_rows,
        'rebuilt_presence_sessions': len(target_sessions),
    }


def _recompute_rooms_allows_ext_medal(wh: sqlite3.Connection, room_ids: set[str]) -> None:
    """在房间归并与事件迁移完成后，按最终规范房间的全量非礼物互动重算 allows_ext_medal。"""
    if not room_ids:
        return
    with wh:
        for rid in sorted(room_ids):
            row = wh.execute(
                'SELECT anchor_uid, short_room_id FROM dim_rooms WHERE room_id = ?',
                (rid,),
            ).fetchone()
            if row is None:
                continue
            anchor_uid, short_rid = row
            if anchor_uid:
                has_ext = wh.execute(
                    """
                    SELECT 1 FROM fact_events
                    WHERE room_id = ? AND kind IN ('danmaku', 'entry', 'like')
                      AND medal_ruid IS NOT NULL AND medal_ruid != ?
                    LIMIT 1
                    """,
                    (rid, anchor_uid),
                ).fetchone() is not None
            else:
                has_ext = (
                    wh.execute(
                        """
                        SELECT COUNT(DISTINCT medal_ruid) FROM fact_events
                        WHERE room_id = ? AND kind IN ('danmaku', 'entry', 'like')
                          AND medal_ruid IS NOT NULL
                        """,
                        (rid,),
                    ).fetchone()[0]
                    >= 2
                )
            if not has_ext:
                aliases = sorted({x for x in (rid, short_rid, '0') if x})
                ph = ','.join('?' for _ in aliases)
                has_ext = wh.execute(
                    f"""
                    SELECT 1 FROM fact_events
                    WHERE room_id = ? AND kind IN ('danmaku', 'entry', 'like')
                      AND medal_room_id IS NOT NULL AND medal_room_id != ''
                      AND medal_room_id NOT IN ({ph})
                    LIMIT 1
                    """,
                    (rid, *aliases),
                ).fetchone() is not None
            wh.execute(
                'UPDATE dim_rooms SET allows_ext_medal = ? WHERE room_id = ?',
                (1 if has_ext else 0, rid),
            )


def _reconcile_rooms_and_metadata(
    wh: sqlite3.Connection,
    registry: _RoomRegistry | None = None,
) -> dict[str, int]:
    """按 anchor_uid 与外部房间台账归并短/长房号分裂行，并统一回填赛道分类与主播名称。"""
    rows = wh.execute(
        'SELECT room_id, anchor_uid, short_room_id, room_label, track_category, '
        'allows_ext_medal, first_seen_ts, last_seen_ts FROM dim_rooms ORDER BY room_id'
    ).fetchall()

    parent = list(range(len(rows)))

    def find(x: int) -> int:
        while parent[x] != x:
            parent[x] = parent[parent[x]]
            x = parent[x]
        return x

    def union(a: int, b: int) -> None:
        ra, rb = find(a), find(b)
        if ra != rb:
            parent[rb] = ra

    by_anchor: dict[int, int] = {}
    by_rid: dict[str, list[int]] = {}
    for idx, row in enumerate(rows):
        rid, auid, short_rid = row[0], row[1], row[2]
        if auid and int(auid) > 0:
            a_int = int(auid)
            if a_int in by_anchor:
                union(by_anchor[a_int], idx)
            else:
                by_anchor[a_int] = idx
        for prev_idx in by_rid.get(rid, ()):
            union(prev_idx, idx)
        by_rid.setdefault(rid, []).append(idx)
        if short_rid:
            for prev_idx in by_rid.get(short_rid, ()):
                union(prev_idx, idx)
            by_rid.setdefault(short_rid, []).append(idx)

    if registry and registry.entries:
        for meta in registry.entries:
            matched_indices: list[int] = []
            if meta.anchor_uid and meta.anchor_uid in by_anchor:
                matched_indices.append(by_anchor[meta.anchor_uid])
            for cand_rid in (meta.canonical_room_id, *meta.alias_room_ids):
                matched_indices.extend(by_rid.get(cand_rid, ()))
            if len(matched_indices) > 1:
                first_idx = matched_indices[0]
                for other_idx in matched_indices[1:]:
                    union(first_idx, other_idx)

    groups: dict[int, list[tuple[Any, ...]]] = {}
    for idx, row in enumerate(rows):
        groups.setdefault(find(idx), []).append(row)

    merged_alias_rooms = 0
    updated_rooms = 0
    updated_sessions = 0

    with wh:
        for comp in groups.values():
            comp_anchors = [int(r[1]) for r in comp if r[1] and int(r[1]) > 0]
            comp_rids = [r[0] for r in comp]
            comp_shorts = [r[2] for r in comp if r[2]]
            reg_meta = (
                registry.lookup(
                    anchor_uid=comp_anchors[0] if comp_anchors else None,
                    room_ids=[*comp_rids, *comp_shorts],
                )
                if registry and registry.entries
                else None
            )

            all_group_rids = [
                *comp_rids,
                *comp_shorts,
                *(reg_meta.all_room_ids() if reg_meta else ()),
            ]
            target_rid = (
                reg_meta.canonical_room_id
                if reg_meta and reg_meta.has_explicit_canonical and reg_meta.canonical_room_id
                else _pick_canonical_room_id(all_group_rids)
            )
            merged_anchor = (
                (reg_meta.anchor_uid if reg_meta and reg_meta.anchor_uid else None)
                or (comp_anchors[0] if comp_anchors else None)
            )
            merged_short = (
                reg_meta.short_room_id
                if reg_meta and reg_meta.short_room_id and reg_meta.short_room_id != target_rid
                else _pick_short_room_id(target_rid, all_group_rids)
            )
            merged_label = _choose_best_label([
                reg_meta.room_label if reg_meta else None,
                *(r[3] for r in comp),
            ])
            comp_tracks = [r[4] for r in comp if isinstance(r[4], str) and r[4].strip()]
            non_talk_tracks = [t for t in comp_tracks if t != 'virtual_talk']
            if reg_meta and reg_meta.clear_track_category:
                merged_track: str | None = None
            elif reg_meta and reg_meta.track_category:
                merged_track = reg_meta.track_category
            elif non_talk_tracks:
                merged_track = non_talk_tracks[0]
            elif comp_tracks:
                merged_track = comp_tracks[0]
            else:
                merged_track = None

            merged_ext = max(int(r[5] or 0) for r in comp)
            min_ts = min(float(r[6]) for r in comp)
            max_ts = max(float(r[7]) for r in comp)

            desired_tuple = (
                target_rid,
                merged_anchor,
                merged_short,
                merged_label,
                merged_track,
                merged_ext,
                min_ts,
                max_ts,
            )
            if len(comp) > 1 or tuple(comp[0]) != desired_tuple:
                wh.execute(
                    """
                    INSERT INTO dim_rooms (
                        room_id, anchor_uid, short_room_id, room_label, track_category,
                        allows_ext_medal, first_seen_ts, last_seen_ts
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(room_id) DO UPDATE SET
                        anchor_uid = excluded.anchor_uid,
                        short_room_id = excluded.short_room_id,
                        room_label = excluded.room_label,
                        track_category = excluded.track_category,
                        allows_ext_medal = excluded.allows_ext_medal,
                        first_seen_ts = excluded.first_seen_ts,
                        last_seen_ts = excluded.last_seen_ts
                    """,
                    desired_tuple,
                )
                updated_rooms += 1

            alias_rids = {
                x
                for x in (*comp_rids, *comp_shorts, merged_short)
                if x and x != target_rid
            }
            for old_rid in sorted(alias_rids):
                moved = 0
                for table in (
                    'dim_sessions',
                    'fact_events',
                    'fact_room_metrics',
                    'fact_cohost_intervals',
                    'fact_session_presence',
                ):
                    cur = wh.execute(f'UPDATE {table} SET room_id = ? WHERE room_id = ?', (target_rid, old_rid))
                    moved += cur.rowcount
                cur_del = wh.execute('DELETE FROM dim_rooms WHERE room_id = ?', (old_rid,))
                if cur_del.rowcount > 0 or moved > 0:
                    merged_alias_rooms += 1

        if registry and registry.entries:
            for s_rid, min_start, max_cutoff in wh.execute(
                'SELECT room_id, MIN(start_ts), MAX(cutoff_ts) FROM dim_sessions GROUP BY room_id'
            ).fetchall():
                reg_meta = registry.lookup(room_ids=(s_rid,))
                if reg_meta is None:
                    continue
                cand_rids = [s_rid, *reg_meta.all_room_ids()]
                target_rid = (
                    reg_meta.canonical_room_id
                    if reg_meta.has_explicit_canonical and reg_meta.canonical_room_id
                    else _pick_canonical_room_id(cand_rids)
                )
                if target_rid != s_rid:
                    short_rid = reg_meta.short_room_id or _pick_short_room_id(target_rid, cand_rids)
                    wh.execute(
                        """
                        INSERT INTO dim_rooms (
                            room_id, anchor_uid, short_room_id, room_label, track_category,
                            allows_ext_medal, first_seen_ts, last_seen_ts
                        ) VALUES (?, ?, ?, ?, ?, 0, ?, ?)
                        ON CONFLICT(room_id) DO UPDATE SET
                            anchor_uid = COALESCE(dim_rooms.anchor_uid, excluded.anchor_uid),
                            short_room_id = COALESCE(dim_rooms.short_room_id, excluded.short_room_id),
                            room_label = COALESCE(dim_rooms.room_label, excluded.room_label),
                            track_category = COALESCE(dim_rooms.track_category, excluded.track_category),
                            first_seen_ts = MIN(dim_rooms.first_seen_ts, excluded.first_seen_ts),
                            last_seen_ts = MAX(dim_rooms.last_seen_ts, excluded.last_seen_ts)
                        """,
                        (
                            target_rid,
                            reg_meta.anchor_uid,
                            short_rid,
                            reg_meta.room_label,
                            None if reg_meta.clear_track_category else reg_meta.track_category,
                            float(min_start or 0.0),
                            float(max_cutoff or 0.0),
                        ),
                    )
                    for table in (
                        'dim_sessions',
                        'fact_events',
                        'fact_room_metrics',
                        'fact_cohost_intervals',
                        'fact_session_presence',
                    ):
                        wh.execute(f'UPDATE {table} SET room_id = ? WHERE room_id = ?', (target_rid, s_rid))
                    merged_alias_rooms += 1

        final_rooms = wh.execute(
            'SELECT room_id, anchor_uid, short_room_id, room_label, track_category FROM dim_rooms'
        ).fetchall()
        for rid, auid, short_rid, rlabel, rtrack in final_rooms:
            reg_meta = registry.lookup(anchor_uid=auid, room_ids=(rid, short_rid)) if registry and registry.entries else None
            if auid:
                cur = wh.execute(
                    'UPDATE dim_sessions SET anchor_uid = ? WHERE room_id = ? AND COALESCE(anchor_uid, -1) != ?',
                    (auid, rid, auid),
                )
                updated_sessions += cur.rowcount
            if reg_meta and reg_meta.clear_track_category:
                cur = wh.execute(
                    'UPDATE dim_sessions SET track_category = NULL WHERE room_id = ? AND track_category IS NOT NULL',
                    (rid,),
                )
                updated_sessions += cur.rowcount
            elif reg_meta and reg_meta.track_category:
                cur = wh.execute(
                    "UPDATE dim_sessions SET track_category = ? WHERE room_id = ? AND COALESCE(track_category, '') != ?",
                    (reg_meta.track_category, rid, reg_meta.track_category),
                )
                updated_sessions += cur.rowcount
            elif rtrack:
                cur = wh.execute(
                    'UPDATE dim_sessions SET track_category = ? WHERE room_id = ? '
                    "AND (track_category IS NULL OR (track_category = 'virtual_talk' AND ? != 'virtual_talk'))",
                    (rtrack, rid, rtrack),
                )
                updated_sessions += cur.rowcount
            clean_lbl = _clean_room_label(reg_meta.room_label if reg_meta and reg_meta.room_label else rlabel)
            if clean_lbl:
                if reg_meta and reg_meta.room_label:
                    cur = wh.execute(
                        'UPDATE dim_sessions SET room_label = ? WHERE room_id = ? '
                        "AND (room_label IS NULL OR room_label LIKE '匿名房间 %' "
                        "     OR room_label LIKE '%(短号%' OR room_label LIKE '%（短号%')",
                        (clean_lbl, rid),
                    )
                elif not _is_alias_annotated_label(clean_lbl):
                    cur = wh.execute(
                        'UPDATE dim_sessions SET room_label = ? WHERE room_id = ? '
                        "AND (room_label IS NULL OR room_label LIKE '匿名房间 %' "
                        "     OR room_label LIKE '%(短号%' OR room_label LIKE '%（短号%')",
                        (clean_lbl, rid),
                    )
                else:
                    cur = wh.execute(
                        'UPDATE dim_sessions SET room_label = ? WHERE room_id = ? '
                        "AND (room_label IS NULL OR room_label LIKE '匿名房间 %')",
                        (clean_lbl, rid),
                    )
                updated_sessions += cur.rowcount

        if merged_alias_rooms > 0:
            _mark_resolution_dirty(wh)

    return {
        'merged_alias_rooms': merged_alias_rooms,
        'updated_rooms': updated_rooms,
        'updated_session_metadata_rows': updated_sessions,
    }


def sync_warehouse(
    warehouse_path: Path,
    sources: list[tuple[str, Path]],
    session_roots: list[Path] | None = None,
    reingest: set[str] | None = None,
    room_registries: Iterable[Path] | None = None,
    workers: int | None = None,
) -> dict[str, Any]:
    """执行增量源库扫描、已完成场次标准化入库与跨房身份双向消解。"""
    started = time.monotonic()
    reingest_set = set(reingest or ())
    reingest_all = '*' in reingest_set
    registry = load_room_registries(room_registries)
    eff_workers = _resolve_worker_count(workers)

    # 打开数仓前先校验全部显式源库及场次引用的源库，严防误写任何源 monitor.sqlite3
    session_dbs = collect_session_databases(session_roots or [])
    assert_distinct_warehouse_path(warehouse_path, [*(p for _, p in sources), *session_dbs])

    source_by_db = {db_path.resolve(): name for name, db_path in sources}
    delta = _DictionaryDelta()

    with open_warehouse(warehouse_path) as wh:
        existing_cursor_dbs = [
            Path(row[0]) for row in wh.execute('SELECT db_path FROM meta_source_cursors') if row[0]
        ]
        assert_distinct_warehouse_path(warehouse_path, existing_cursor_dbs)

        was_resolution_dirty = bool(
            wh.execute("SELECT 1 FROM meta_sync_state WHERE key = 'resolution_dirty'").fetchone()
        )
        source_reports = []
        for name, db_path in sources:
            source_reports.append(_scan_single_source(wh, name, db_path, registry=registry, delta=delta))

        session_stats = {
            'ingested': 0,
            'refreshed_talk_transcript': 0,
            'refreshed_talk_rows': 0,
            'refreshed_music_transcript': 0,
            'refreshed_music_rows': 0,
            'skipped_already_ingested': 0,
            'skipped_not_completed': 0,
            'skipped_incomplete': 0,
            'ingested_transcripts': 0,
            'ingested_events': 0,
            'ingested_room_metric_rows': 0,
            'ingested_cohost_intervals': 0,
        }
        ingested_session_keys: list[str] = []

        def _record_session_result(res: dict[str, Any]) -> None:
            status = res['status']
            session_stats[status] = session_stats.get(status, 0) + 1
            if status == 'refreshed_talk_transcript':
                session_stats['refreshed_talk_rows'] += res['transcripts']
            elif status == 'refreshed_music_transcript':
                session_stats['refreshed_music_rows'] += res['transcripts']
            elif status == 'ingested':
                ingested_session_keys.append(res['session_key'])
                session_stats['ingested_transcripts'] += res['transcripts']
                session_stats['ingested_events'] += res['events']
                session_stats['ingested_room_metric_rows'] += res['room_metric_rows']
                session_stats['ingested_cohost_intervals'] += res['cohost_intervals']

        def _flush_pending_batch(specs: list[dict[str, Any]]) -> None:
            if not specs:
                return
            if eff_workers > 1 and len(specs) >= 4:
                pool_size = min(eff_workers, len(specs))
                with ProcessPoolExecutor(max_workers=pool_size) as pool:
                    extracted_iter = _bounded_pool_map(pool, _extract_session_work_item, specs, pool_size * 2)
                    for spec, extracted in zip(specs, extracted_iter):
                        _record_session_result(
                            _commit_extracted_session(wh, spec, extracted, registry=registry, delta=delta)
                        )
            else:
                for spec in specs:
                    extracted = _extract_session_work_item(spec)
                    _record_session_result(
                        _commit_extracted_session(wh, spec, extracted, registry=registry, delta=delta)
                    )

        pending_specs: list[dict[str, Any]] = []
        planned_keys: set[str] = set()
        for root in session_roots or []:
            root_path = Path(root)
            for entry in sorted(root_path.iterdir()):
                if entry.is_symlink() or not entry.is_dir():
                    continue
                force = reingest_all or (entry.name in reingest_set)
                entry_wf_key: str | None = None
                if (entry / 'config.json').is_file():
                    try:
                        cfg_raw = json.loads((entry / 'config.json').read_text())
                        if isinstance(cfg_raw.get('workflow_key'), str) and cfg_raw['workflow_key'].strip():
                            entry_wf_key = cfg_raw['workflow_key'].strip()
                            if entry_wf_key in reingest_set:
                                force = True
                    except Exception:
                        pass
                # 保持原串行顺序语义：若同一 workflow_key 再次出现，先提交已排队批次再按最新库态重规划。
                if entry_wf_key and entry_wf_key in planned_keys:
                    _flush_pending_batch(pending_specs)
                    pending_specs.clear()
                    planned_keys.clear()
                quick_res, spec = _plan_session_ingest(
                    wh, warehouse_path, entry, source_by_db, force_reingest=force,
                    registry=registry, defer_talk_refresh=bool(pending_specs),
                )
                if quick_res is not None and quick_res.get('status') == '_defer_talk_refresh':
                    _flush_pending_batch(pending_specs)
                    pending_specs.clear()
                    planned_keys.clear()
                    quick_res, spec = _plan_session_ingest(
                        wh, warehouse_path, entry, source_by_db, force_reingest=force,
                        registry=registry, defer_talk_refresh=False,
                    )
                if quick_res is not None:
                    # 快速转写刷新（talk/music）依赖前序已入库场次及原顺序
                    _record_session_result(quick_res)
                elif spec is not None:
                    if spec['skey'] in planned_keys:
                        _flush_pending_batch(pending_specs)
                        pending_specs.clear()
                        planned_keys.clear()
                        quick_res2, spec2 = _plan_session_ingest(
                            wh, warehouse_path, entry, source_by_db, force_reingest=force, registry=registry
                        )
                        if quick_res2 is not None:
                            _record_session_result(quick_res2)
                        elif spec2 is not None:
                            pending_specs.append(spec2)
                            planned_keys.add(spec2['skey'])
                    else:
                        pending_specs.append(spec)
                        planned_keys.add(spec['skey'])
        _flush_pending_batch(pending_specs)

        room_reconciliation = _reconcile_rooms_and_metadata(wh, registry=registry)
        if ingested_session_keys:
            sk_ph = ','.join('?' for _ in ingested_session_keys)
            affected_rooms = {
                str(r[0])
                for r in wh.execute(
                    f'SELECT DISTINCT room_id FROM dim_sessions WHERE session_key IN ({sk_ph})',
                    ingested_session_keys,
                ).fetchall()
            }
            _recompute_rooms_allows_ext_medal(wh, affected_rooms)

        any_growth = any(r['touched_users'] > 0 or r['touched_faces'] > 0 for r in source_reports)
        missing_presence = bool(
            wh.execute(
                'SELECT EXISTS('
                '  SELECT 1 FROM dim_sessions s '
                '  WHERE EXISTS(SELECT 1 FROM fact_events e WHERE e.session_key = s.session_key) '
                '    AND NOT EXISTS(SELECT 1 FROM fact_session_presence p WHERE p.session_key = s.session_key)'
                ')'
            ).fetchone()[0]
        )
        need_resolve = (
            was_resolution_dirty
            or any_growth
            or session_stats['ingested'] > 0
            or room_reconciliation['merged_alias_rooms'] > 0
            or bool(reingest_set)
            or missing_presence
        )
        force_full_resolve = (
            was_resolution_dirty
            or room_reconciliation['merged_alias_rooms'] > 0
            or reingest_all
        )
        if not need_resolve:
            # 仅在完全无新增/重入时才做带外篡改兜底校验，避免在已知需重建时重复全表反连接。
            presence_stale = wh.execute(
                'SELECT ('
                '  EXISTS('
                '    SELECT 1 FROM v_resolved_events r '
                '    LEFT JOIN fact_session_presence p '
                '      ON r.session_key = p.session_key AND r.actor_key = p.actor_key '
                '    WHERE p.actor_key IS NULL LIMIT 1'
                '  ) OR EXISTS('
                '    SELECT 1 FROM fact_session_presence p '
                '    LEFT JOIN v_resolved_events r '
                '      ON p.session_key = r.session_key AND p.actor_key = r.actor_key '
                '    WHERE r.actor_key IS NULL LIMIT 1'
                '  )'
                ')'
            ).fetchone()[0]
            unindexed_danmaku = wh.execute(
                'SELECT EXISTS('
                '  SELECT 1 FROM fact_events e '
                '  JOIN dim_users u ON u.uid_crc32 = e.clue_crc32 AND u.first_char = e.clue_first_char '
                '  WHERE e.kind = \'danmaku\' AND e.is_mystery = 0 AND e.raw_uid IS NULL '
                '    AND e.resolved_crc32_uid IS NULL AND e.crc32_status IS NULL LIMIT 1'
                ')'
            ).fetchone()[0]
            if presence_stale or unindexed_danmaku:
                need_resolve = True
                force_full_resolve = True

        if need_resolve:
            resolution = _resolve_danmaku_crc32_and_presence(
                wh,
                warehouse_path=warehouse_path,
                delta=delta,
                ingested_session_keys=ingested_session_keys,
                force_full=force_full_resolve,
                workers=eff_workers,
            )
        else:
            presence_count = wh.execute('SELECT COUNT(*) FROM fact_session_presence').fetchone()[0]
            resolution = {
                'updated_danmaku_groups': 0,
                'resolved_danmaku_groups': 0,
                'ambiguous_danmaku_groups': 0,
                'presence_rows': presence_count,
                'rebuilt_presence_sessions': 0,
            }

        known_uids = wh.execute('SELECT COUNT(*) FROM dim_users').fetchone()[0]
        unique_faces = wh.execute('SELECT COUNT(*) FROM v_unique_face_uid').fetchone()[0]
        total_sessions = wh.execute('SELECT COUNT(*) FROM dim_sessions').fetchone()[0]
        room_metric_rows = wh.execute('SELECT COUNT(*) FROM fact_room_metrics').fetchone()[0]
        cohost_intervals = wh.execute('SELECT COUNT(*) FROM fact_cohost_intervals').fetchone()[0]

    return {
        'warehouse': str(Path(warehouse_path).resolve()),
        'elapsed_seconds': round(time.monotonic() - started, 3),
        'known_uids': known_uids,
        'unique_faces': unique_faces,
        'total_sessions': total_sessions,
        'room_metric_rows': room_metric_rows,
        'cohost_intervals': cohost_intervals,
        'sources': source_reports,
        'sessions': session_stats,
        'room_reconciliation': room_reconciliation,
        'resolution': resolution,
    }


def _rate(numerator: int | float, denominator: int | float) -> float | None:
    if not denominator:
        return None
    return round(float(numerator) / float(denominator), 6)


def warehouse_stats(warehouse_path: Path) -> dict[str, Any]:
    """只读输出全局身份字典规模、房间状态/连麦行数、付费礼物与弹幕分档消解率。"""
    with open_readonly_sqlite(warehouse_path) as wh:
        tables = _source_tables(wh)
        known_uids = wh.execute('SELECT COUNT(*) FROM dim_users').fetchone()[0]
        unique_faces = wh.execute('SELECT COUNT(*) FROM v_unique_face_uid').fetchone()[0]
        shared_faces = wh.execute(
            'SELECT COUNT(*) FROM (SELECT face_sha1 FROM dim_user_faces GROUP BY face_sha1 HAVING COUNT(DISTINCT uid) > 1)'
        ).fetchone()[0]
        ingested_sessions = wh.execute('SELECT COUNT(*) FROM dim_sessions').fetchone()[0]
        known_rooms = wh.execute('SELECT COUNT(*) FROM dim_rooms').fetchone()[0]
        room_metric_rows = (
            wh.execute('SELECT COUNT(*) FROM fact_room_metrics').fetchone()[0]
            if 'fact_room_metrics' in tables else 0
        )
        cohost_intervals = (
            wh.execute('SELECT COUNT(*) FROM fact_cohost_intervals').fetchone()[0]
            if 'fact_cohost_intervals' in tables else 0
        )
        cohost_by_kind = (
            dict(wh.execute('SELECT kind, COUNT(*) FROM fact_cohost_intervals GROUP BY kind').fetchall())
            if 'fact_cohost_intervals' in tables else {}
        )

        def gift_tier_summary(extra_where: str = '') -> dict[str, Any]:
            tiers = ('<10元', '10-200元', '>=200元')
            data = {
                t: {'events': 0, 'resolved_events': 0, 'paid_milli': 0, 'resolved_paid_milli': 0}
                for t in (*tiers, 'total')
            }
            rows = wh.execute(
                f"""
                SELECT
                    CASE
                        WHEN paid_milli_yuan < 10000 THEN '<10元'
                        WHEN paid_milli_yuan < 200000 THEN '10-200元'
                        ELSE '>=200元'
                    END AS tier,
                    COUNT(*) AS cnt,
                    SUM(CASE WHEN resolved_uid IS NOT NULL THEN 1 ELSE 0 END) AS res_cnt,
                    SUM(paid_milli_yuan) AS paid_sum,
                    SUM(CASE WHEN resolved_uid IS NOT NULL THEN paid_milli_yuan ELSE 0 END) AS res_paid_sum
                FROM v_resolved_events
                WHERE kind IN ('gift', 'guard', 'sc') AND paid_milli_yuan > 0 {extra_where}
                GROUP BY tier
                """
            ).fetchall()
            for tier, cnt, res_cnt, paid_sum, res_paid_sum in rows:
                for target in (tier, 'total'):
                    data[target]['events'] += cnt or 0
                    data[target]['resolved_events'] += res_cnt or 0
                    data[target]['paid_milli'] += paid_sum or 0
                    data[target]['resolved_paid_milli'] += res_paid_sum or 0
            out: dict[str, Any] = {}
            for key in (*tiers, 'total'):
                d = data[key]
                out[key] = {
                    'events': d['events'],
                    'resolved_events': d['resolved_events'],
                    'event_resolution_rate': _rate(d['resolved_events'], d['events']),
                    'paid_yuan': round(d['paid_milli'] / 1000.0, 3),
                    'resolved_paid_yuan': round(d['resolved_paid_milli'] / 1000.0, 3),
                    'paid_resolution_rate': _rate(d['resolved_paid_milli'], d['paid_milli']),
                }
            return out

        def danmaku_tier_summary(extra_where: str = '') -> dict[str, Any]:
            tiers = ('0', '1-9', '10-24', '25-39', '40+')
            data = {
                t: {'events': 0, 'resolved_events': 0, 'ambiguous_events': 0}
                for t in (*tiers, 'total')
            }
            rows = wh.execute(
                f"""
                SELECT
                    CASE
                        WHEN COALESCE(wealth_level, 0) <= 0 THEN '0'
                        WHEN wealth_level <= 9 THEN '1-9'
                        WHEN wealth_level <= 24 THEN '10-24'
                        WHEN wealth_level <= 39 THEN '25-39'
                        ELSE '40+'
                    END AS tier,
                    COUNT(*) AS cnt,
                    SUM(CASE WHEN resolved_uid IS NOT NULL THEN 1 ELSE 0 END) AS res_cnt,
                    SUM(CASE WHEN crc32_status = 'ambiguous_crc32' THEN 1 ELSE 0 END) AS amb_cnt
                FROM v_resolved_events
                WHERE kind = 'danmaku' {extra_where}
                GROUP BY tier
                """
            ).fetchall()
            for tier, cnt, res_cnt, amb_cnt in rows:
                for target in (tier, 'total'):
                    data[target]['events'] += cnt or 0
                    data[target]['resolved_events'] += res_cnt or 0
                    data[target]['ambiguous_events'] += amb_cnt or 0
            out: dict[str, Any] = {}
            for key in (*tiers, 'total'):
                d = data[key]
                out[key] = {
                    'events': d['events'],
                    'resolved_events': d['resolved_events'],
                    'ambiguous_events': d['ambiguous_events'],
                    'resolution_rate': _rate(d['resolved_events'], d['events']),
                }
            return out

        basis_breakdown = dict(
            wh.execute(
                """
                SELECT resolution_basis, COUNT(*)
                FROM v_resolved_events
                WHERE kind IN ('gift', 'guard', 'sc') AND paid_milli_yuan > 0
                GROUP BY resolution_basis
                """
            ).fetchall()
        )
        danmaku_basis = dict(
            wh.execute(
                """
                SELECT resolution_basis, COUNT(*)
                FROM v_resolved_events
                WHERE kind = 'danmaku'
                GROUP BY resolution_basis
                """
            ).fetchall()
        )
        danmaku_with_face_clue = wh.execute(
            "SELECT COUNT(*) FROM fact_events WHERE kind = 'danmaku' AND clue_face_sha1 IS NOT NULL"
        ).fetchone()[0]

        anonymous_sessions_filter = (
            "AND session_key IN (SELECT session_key FROM dim_sessions WHERE source_instance = 'anonymous')"
        )
        return {
            'known_uids': known_uids,
            'unique_faces': unique_faces,
            'shared_faces': shared_faces,
            'known_rooms': known_rooms,
            'ingested_sessions': ingested_sessions,
            'room_metric_rows': room_metric_rows,
            'cohost_intervals': cohost_intervals,
            'cohost_intervals_by_kind': cohost_by_kind,
            'paid_gifts': gift_tier_summary(),
            'paid_gifts_anonymous_sessions': gift_tier_summary(anonymous_sessions_filter),
            'paid_gift_resolution_basis': basis_breakdown,
            'danmaku': danmaku_tier_summary(),
            'danmaku_anonymous_sessions': danmaku_tier_summary(anonymous_sessions_filter),
            'danmaku_resolution_basis': danmaku_basis,
            'danmaku_with_face_clue': danmaku_with_face_clue,
        }


def _parse_source_spec(spec: str) -> tuple[str, Path]:
    if '=' not in spec:
        raise argparse.ArgumentTypeError('源库参数须为 <name>=<monitor.sqlite3> 格式')
    name, raw_path = spec.split('=', 1)
    name = name.strip()
    if not name or not raw_path.strip():
        raise argparse.ArgumentTypeError('源库名称与路径均不能为空')
    return name, Path(raw_path.strip())


def configure_parser(commands) -> argparse.ArgumentParser:
    parser = commands.add_parser('warehouse', help='跨房全局身份消解数仓与本地匿名网页看板差量回填')
    sub = parser.add_subparsers(dest='warehouse_command', required=True)

    sync = sub.add_parser('sync', help='只读增量同步源库字典并将已完成场次标准化入库')
    sync.add_argument('--warehouse', type=Path, required=True, help='本地数仓 SQLite 路径')
    sync.add_argument('--source', type=_parse_source_spec, action='append', default=[],
                      help='源数据库映射 <name>=<monitor.sqlite3>，可重复指定')
    sync.add_argument('--session-root', type=Path, action='append', default=[],
                      help='场次工作区根目录，可重复指定')
    sync.add_argument('--room-registry', type=Path, action='append', default=[],
                      help='只读外部房间台账 JSON（含赛道分类 track_category 与短/长房号映射），可重复指定')
    sync.add_argument('--reingest', action='append', default=[],
                      help='强制事务重入指定 session_key（传 * 重入全部已完成场次）')
    sync.add_argument('--workers', type=int, default=0,
                      help='并行解码与 presence 聚合进程数（0 表示自动按 CPU 核心数选择，1 为串行）')

    backfill = sub.add_parser('backfill-pages', help='差量回填本地已完成匿名场次看板的送礼身份与去重人数')
    backfill.add_argument('--warehouse', type=Path, required=True, help='本地数仓 SQLite 路径')
    backfill.add_argument('--session-root', type=Path, action='append', required=True,
                          help='场次工作区根目录，可重复指定')
    mode = backfill.add_mutually_exclusive_group()
    mode.add_argument('--dry-run', action='store_true', help='仅只读预演差量变更，不写任何文件（默认）')
    mode.add_argument('--execute', action='store_true', help='获取场次锁并原子写回有变化的本地看板产物')
    backfill.add_argument('--freshness-dir', type=Path, help='私有收据目录（0700）；预演只读，执行前须创建')
    backfill.add_argument('--checkpoint', type=Path, help='持久化轮转断点，须配合 --execute 与 --budget-seconds')
    backfill.add_argument('--budget-seconds', type=float, help='页面回填软预算；达到后不开始下一场')
    backfill.add_argument('--workers', type=int, default=1, help='并行处理场次的进程数（默认 1 为串行）')
    backfill.add_argument('--summary-only', action='store_true', help='仅输出统计，不输出场次、路径或错误内容')

    remote = sub.add_parser('backfill-remote-pages', help='校验并回填已发布场次的送礼身份')
    remote.add_argument('--warehouse', type=Path, required=True)
    remote.add_argument('--session-root', type=Path, action='append', required=True)
    remote.add_argument('--execute', action='store_true', help='发布有变化的页面；默认只读预演')

    stats = sub.add_parser('stats', help='输出数仓全局统计摘要与分档消解率 JSON')
    stats.add_argument('--warehouse', type=Path, required=True, help='本地数仓 SQLite 路径')
    return parser


def main(args) -> int:
    try:
        if args.warehouse_command == 'sync':
            result = sync_warehouse(
                args.warehouse,
                sources=args.source,
                session_roots=args.session_root,
                reingest=set(args.reingest or ()),
                room_registries=args.room_registry,
                workers=args.workers,
            )
        elif args.warehouse_command == 'backfill-pages':
            from .warehouse_backfill import backfill_local_pages
            result = backfill_local_pages(
                args.warehouse,
                session_roots=args.session_root,
                execute=bool(args.execute),
                freshness_dir=args.freshness_dir,
                checkpoint=args.checkpoint,
                budget_seconds=args.budget_seconds,
                summary_only=args.summary_only,
                workers=args.workers,
            )
        elif args.warehouse_command == 'backfill-remote-pages':
            from .warehouse_remote_backfill import backfill_remote_pages
            result = backfill_remote_pages(args.warehouse, args.session_root, execute=args.execute)
        else:
            result = warehouse_stats(args.warehouse)
        print(json.dumps(result, ensure_ascii=False, indent=2))
        if args.warehouse_command == 'backfill-remote-pages' and result['failures']:
            return 1
        return 0
    except Exception as error:
        if getattr(args, 'summary_only', False):
            print(json.dumps({'error': type(error).__name__}))
            return 1
        if not isinstance(error, (ValueError, TypeError, KeyError, OSError, sqlite3.Error)):
            raise
        print(json.dumps({'error': f'{type(error).__name__}: {error}'}, ensure_ascii=False))
        return 1

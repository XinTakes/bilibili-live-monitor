"""本地匿名网页看板差量身份回填：严守只读内存叠加、范围限定、待跟进冻结、差量触发与全链路回滚五条硬边界。"""
from __future__ import annotations

import fcntl
import hashlib
import json
import math
import os
import sqlite3
import time
from bisect import bisect_right
from collections import Counter
from contextlib import ExitStack, closing
from copy import deepcopy
from functools import partial
from pathlib import Path
from typing import Any

try:
    from orjson import loads as _orjson_loads

    def json_loads(payload):
        try:
            return _orjson_loads(payload)
        except ValueError:
            return json.loads(payload)
except ImportError:  # pragma: no cover - 环境未装 orjson 时退回标准库
    json_loads = json.loads

from .activity_summary import gift_observations, summarize_gifters
from .gift_identity_overrides import apply_gift_identity_overrides
from .gift_value import gift_text, value_fields
from .interactive_gifts import COMMAND as INTERACTIVE_GIFT_COMMAND
from .interactive_gifts import guard_display_times, interactive_gift_rows
from .live_share import atomic_json
from .live_share_control import load_config, state_at_cutoff
from .live_share_control import verify_snapshot as _native_verify_snapshot
from .session_snapshot import write_snapshot
from .session_source import scope_source
from .time_utils import epoch, iso
from .warehouse import (
    _compute_session_key,
    assert_distinct_warehouse_path,
    collect_session_databases,
    open_readonly_sqlite,
    session_sealed_for_warehouse,
    utc_now_iso,
)
from .warehouse_evidence import EvidenceCache
from .warehouse_freshness import ACCOUNTING_MISMATCH, Freshness, digest, encoded, trace, write_private_json
from .warehouse_protocol import (
    clean_uname,
    extract_raw_gift_clues,
    is_masked_name,
    pos_int,
)

_ARTIFACT_NAMES = ('public/index.html', 'public/snapshot.json', 'annotations.json', 'verified_songs.json')
_BASIS_FILES = (*_ARTIFACT_NAMES, 'config.json', 'state.json', 'workflow.json', 'navigation.json')
verify_snapshot = partial(_native_verify_snapshot, validation_only=True)


def _read_identity_dictionary(wh, *, include_crc=True):
    users_by_uid: dict[int, str | None] = {}
    uid_by_md5: dict[str, int] = {}
    uid_by_unique_face: dict[str, int] = {}
    uids_by_crc32: dict[str, list[int]] = {}
    columns = {row[1] for row in wh.execute('PRAGMA table_info(dim_users)')} if include_crc else ()
    crc_column = 'uid_crc32' if 'uid_crc32' in columns else 'NULL'
    for uid, md5_val, crc_val, uname in wh.execute(
        f'SELECT uid, uid_md5, {crc_column}, latest_uname FROM dim_users ORDER BY uid'
    ):
        u_int = int(uid)
        clean = clean_uname(uname) if uname and not is_masked_name(uname) else None
        users_by_uid[u_int] = clean
        if isinstance(md5_val, str) and md5_val:
            uid_by_md5[md5_val] = u_int
        if isinstance(crc_val, str) and crc_val:
            uids_by_crc32.setdefault(crc_val.lower(), []).append(u_int)
    for sha1, uid in wh.execute('SELECT face_sha1, uid FROM v_unique_face_uid'):
        if isinstance(sha1, str) and sha1:
            uid_by_unique_face[sha1] = int(uid)
    return users_by_uid, uid_by_md5, uid_by_unique_face, uids_by_crc32


def _load_identity_dictionary(path):
    with closing(open_readonly_sqlite(path)) as wh:
        wh.execute('BEGIN')
        return _read_identity_dictionary(wh, include_crc=False)[:3]


def _load_crc_index(path):
    """匿名弹幕 CRC32 → UID 候选索引；与礼物 md5/头像索引同源。"""
    with closing(open_readonly_sqlite(path)) as wh:
        wh.execute('BEGIN')
        columns = {row[1] for row in wh.execute('PRAGMA table_info(dim_users)')}
        if 'uid_crc32' not in columns:
            return {}
        index: dict[str, list[int]] = {}
        for uid, crc_val in wh.execute('SELECT uid, uid_crc32 FROM dim_users WHERE uid_crc32 IS NOT NULL ORDER BY uid'):
            if isinstance(crc_val, str) and crc_val:
                index.setdefault(crc_val.lower(), []).append(int(uid))
        return index


def _load_blind_box_assignments(
    warehouse_path: Path, config: dict[str, Any], cutoff: float,
) -> dict[tuple[str, int], int] | None:
    """看板只复用数仓已归属结果；通过原始包 ID 还原看板使用的交易键。"""
    with closing(open_readonly_sqlite(warehouse_path)) as wh, closing(open_readonly_sqlite(Path(config['database']))) as db:
        with wh, db:
            return _blind_box_assignments(wh, db, config, cutoff)


def _blind_box_assignments(wh, db, config, cutoff, *, prefilter=False):
    scope = (_compute_session_key(config), str(Path(config['database']).resolve()))
    # 没有推断候选时不展开需要全局头像聚合的视图。
    if prefilter and not wh.execute('''
        SELECT 1 FROM fact_events JOIN dim_sessions USING(session_key)
        WHERE session_key=? AND source_db_path=?
          AND inference_method IN ('blind_box_rank_window', 'blind_box_rank_medal')
          AND inferred_uid IS NOT NULL LIMIT 1
    ''', scope).fetchone():
        return {}
    rows = wh.execute('''
        SELECT source_ref, resolved_uid, start_ts, cutoff_ts FROM v_resolved_events JOIN dim_sessions USING(session_key)
        WHERE session_key=? AND source_db_path=?
          AND resolution_basis IN ('blind_box_rank_window', 'blind_box_rank_medal')
    ''', scope).fetchall()
    if not rows:
        return {}
    refs = {}
    for ref, uid, start_ts, cutoff_ts in rows:
        if (start_ts, cutoff_ts) != (epoch(config['start_utc']), cutoff):
            return None
        tag, raw_id, index = ref.split(':')
        if tag != 'raw':
            raise ValueError('盲盒归因来源必须为原始礼物包')
        refs[(int(raw_id), int(index))] = uid
    raw = []
    for raw_id in sorted({rid for rid, _ in refs}):
        row = db.execute('SELECT id, received_utc, command, data FROM raw_events WHERE id=? AND room_id=?',
                         (raw_id, str(config['room_id']))).fetchone()
        if row is None:
            raise ValueError('盲盒原始包缺失')
        raw.append((*row[:3], json.loads(row[3])))
    assignments = {}
    for clue in extract_raw_gift_clues(raw)['all_gifts']:
        uid = refs.pop((clue['raw_id'], clue['batch_index']), None)
        if uid is None:
            continue
        key = (clue['tid'], clue['batch_index'])
        if not clue['tid'] or key in assignments:
            raise ValueError('盲盒看板交易键缺失或重复')
        assignments[key] = uid
    if refs:
        raise ValueError('盲盒归因与原始包不一致')
    return assignments


def overlay_session_gift_identities(
    source: dict[str, Any],
    users_by_uid: dict[int, str | None],
    uid_by_md5: dict[str, int],
    uid_by_unique_face: dict[str, int],
    blind_box_assignments: dict[tuple[str, int], int] | None = None,
    *,
    evidence=None,
) -> tuple[dict[str, Any], dict[str, int]]:
    """在内存副本上用全局身份字典消解本场礼物事件，绝不改动源数据。"""
    clues = extract_raw_gift_clues(source.get('raw', [])) if evidence is None else evidence
    by_tid_batch: dict[tuple[str, int], dict[str, Any]] = clues['by_tid_batch']
    unused_fallbacks = [g for g in clues['all_gifts'] if not g.get('tid')]

    session_plain_names: dict[int, str] = {}
    for _, _, item in source.get('items', []):
        if not isinstance(item, dict) or item.get('sender_hidden') or item.get('identity_status') == 'unresolved':
            continue
        gift_part = item.get('gift') if isinstance(item.get('gift'), dict) else {}
        uid = pos_int(item.get('sender_uid')) or pos_int(gift_part.get('sender_uid'))
        author = clean_uname(item.get('author'))
        if uid and author and not is_masked_name(author):
            session_plain_names[uid] = author

    counters = {'resolved_uid_gifts': 0, 'md5_pseudonym_gifts': 0, 'untouched_gifts': 0}
    new_items: list[tuple[str, str, dict[str, Any]]] = []

    for kind, at_utc, raw_data in source.get('items', []):
        if kind != 'gift' or not isinstance(raw_data, dict) or not isinstance(raw_data.get('gift'), dict):
            new_items.append((kind, at_utc, raw_data))
            continue

        data = deepcopy(raw_data)
        gift = data['gift']
        if data.get('sender_hidden'):
            counters['untouched_gifts'] += 1
            new_items.append((kind, at_utc, data))
            continue

        ev_type = str(gift.get('event_type') or '')
        native_uid = (
            None if data.get('identity_status') == 'unresolved'
            else (pos_int(gift.get('sender_uid')) or pos_int(data.get('sender_uid')))
        )
        clue: dict[str, Any] | None = None
        if ev_type in ('SEND_GIFT', 'SEND_GIFT_V2'):
            ev_id = gift.get('event_id')
            b_idx = int(gift.get('batch_index', 0) or 0)
            if ev_id:
                clue = by_tid_batch.get((str(ev_id), b_idx))
            elif unused_fallbacks:
                ev_at = gift.get('event_at_utc') or at_utc
                ev_ts = epoch(ev_at)
                gid = str(gift.get('gift_id') or '')
                num = pos_int(gift.get('num')) or 1
                for idx, cand in enumerate(unused_fallbacks):
                    if (cand['gift_id'] == gid and cand['quantity'] == num
                            and abs(cand['event_ts'] - ev_ts) <= 2.0):
                        clue = unused_fallbacks.pop(idx)
                        break

        if clue and clue.get('is_mystery'):
            counters['untouched_gifts'] += 1
            new_items.append((kind, at_utc, data))
            continue

        clue_md5 = clue.get('clue_md5') if clue else None
        clue_face = clue.get('clue_face_sha1') if clue else None
        captured_id = (str(gift.get('event_id') or ''), int(gift.get('batch_index', 0) or 0))
        from_warehouse = (blind_box_assignments or {}).get(captured_id) if clue and clue['is_blind_box'] else None
        # 首次可见积分可能含榜外历史分；该推断只留在数仓，不生成具名消费行。
        inferred_uid = from_warehouse or (clue.get('inferred_uid')
                                          if clue and clue.get('inference_method') != 'blind_box_first_rank_window'
                                          else None)
        raw_uid = native_uid or (clue.get('raw_uid') if clue else None)

        resolved_uid = (
            raw_uid
            or (uid_by_md5.get(clue_md5) if clue_md5 else None)
            or (uid_by_unique_face.get(clue_face) if clue_face else None)
            or inferred_uid
        )

        if resolved_uid is not None:
            display_name = (
                users_by_uid.get(resolved_uid)
                or session_plain_names.get(resolved_uid)
                or (clean_uname(clue.get('raw_uname')) if clue and not is_masked_name(clue.get('raw_uname')) else None)
                or clean_uname(data.get('author'))
                or '未命名观众'
            )
            uid_str = str(resolved_uid)
            data.pop('analysis_identity_basis', None)
            data['sender_uid'] = uid_str
            gift['sender_uid'] = uid_str
            data['identity_status'] = 'uid'
            data['sender_hidden'] = False
            data['author'] = display_name
            counters['resolved_uid_gifts'] += 1
        elif clue_md5:
            short_tag = f'#{clue_md5[:4]}'
            base_name = clean_uname(data.get('author')) or '未命名观众'
            display_name = base_name if base_name.endswith(short_tag) else f'{base_name} {short_tag}'
            pseudo_id = f'md5:{clue_md5}'
            data.pop('analysis_identity_basis', None)
            data['sender_uid'] = pseudo_id
            gift['sender_uid'] = pseudo_id
            data['identity_status'] = 'unresolved_md5'
            data['sender_hidden'] = False
            data['author'] = display_name
            counters['md5_pseudonym_gifts'] += 1
        else:
            counters['untouched_gifts'] += 1

        new_items.append((kind, at_utc, data))

    return {**source, 'items': new_items}, counters


def overlay_archive_gift_identities(source, warehouse_path, windows, *, session_configs=None):
    """周期统计复用数仓归属；榜单结果只用于匹配到的完整冻结场次。"""
    from bisect import bisect_right

    starts = [start for start, _ in windows]
    parts = {}
    items = list(source['items'])

    def window_index(at):
        stamp = epoch(at)
        i = bisect_right(starts, stamp) - 1
        return i if i >= 0 and stamp <= windows[i][1] else None

    for index, (_, at, item) in enumerate(items):
        i = window_index(at)
        if i is not None:
            parts.setdefault(i, {'indices': [], 'raw': [], 'needs_overlay': False})
            parts[i]['indices'].append(index)
            parts[i]['needs_overlay'] |= item.get('identity_status') == 'unresolved'
    for row in source['raw']:
        part = parts.get(window_index(row[0]))
        if part and part['needs_overlay']:
            part['raw'].append(row)
    names, md5, faces = _load_identity_dictionary(warehouse_path)
    for index, part in parts.items():
        if part['needs_overlay']:
            indices = part['indices']
            span = windows[index]
            cfg = (session_configs or {}).get(span)
            try:
                assignments = _load_blind_box_assignments(warehouse_path, cfg, span[1]) if cfg else None
            except (OSError, sqlite3.Error, ValueError):
                assignments = None
            resolved, _ = overlay_session_gift_identities(
                {'items': [items[index] for index in indices], 'raw': part['raw']}, names, md5, faces,
                assignments,
            )
            for index, row in zip(indices, resolved['items'], strict=True):
                items[index] = row
    return {**source, 'items': items}


_FULL_DICT_CACHE: dict[
    tuple[str, int, int, int],
    tuple[dict[int, str | None], dict[str, int], dict[str, int], dict[str, list[int]]],
] = {}


def _load_full_identity_dictionary(
    warehouse_path: Path,
) -> tuple[dict[int, str | None], dict[str, int], dict[str, int], dict[str, list[int]]]:
    resolved = warehouse_path.resolve()
    st = resolved.stat()
    wal = resolved.with_name(resolved.name + '-wal')
    try:
        wal_st = wal.stat()
        wal_sig = (wal_st.st_mtime_ns, wal_st.st_size)
    except OSError:
        wal_sig = (0, 0)
    cache_key = (str(resolved), st.st_mtime_ns, wal_sig[0], wal_sig[1])
    cached = _FULL_DICT_CACHE.get(cache_key)
    if cached is not None:
        return cached
    with closing(open_readonly_sqlite(resolved)) as wh:
        wh.execute('BEGIN')
        names, md5, faces, crc = _read_identity_dictionary(wh)
    result = (names, {key.lower(): uid for key, uid in md5.items()}, faces, crc)
    _FULL_DICT_CACHE.clear()
    _FULL_DICT_CACHE[cache_key] = result
    return result


def _is_valid_crc32(value: str) -> bool:
    return len(value) == 8 and value != '00000000' and all(c in '0123456789abcdef' for c in value)


def _is_mystery_danmaku_info(info: list[Any]) -> bool:
    if not info or not isinstance(info[0], list) or len(info[0]) <= 15 or not isinstance(info[0][15], dict):
        return False
    user = info[0][15].get('user')
    if isinstance(user, dict):
        base = user.get('base')
        if isinstance(base, dict) and base.get('is_mystery'):
            return True
    extra_raw = info[0][15].get('extra')
    if isinstance(extra_raw, str) and '"is_mystery":true' in extra_raw.replace(' ', ''):
        return True
    return False


def _danmaku_evidence(source):
    clues_by_source_key: dict[str, tuple[str, bool]] = {}
    clues_by_ts_text: dict[tuple[int, str], list[str]] = {}
    for entry in source.get('raw', []):
        if not isinstance(entry, (list, tuple)) or len(entry) < 3:
            continue
        received_utc, cmd, payload = entry[0], entry[1], entry[2]
        if not str(cmd or '').startswith('DANMU_MSG') or not isinstance(payload, dict):
            continue
        info = payload.get('info')
        if not isinstance(info, list) or len(info) < 3 or not isinstance(info[0], list):
            continue
        is_mystery = _is_mystery_danmaku_info(info)
        crc = str(info[0][7]).lower() if len(info[0]) > 7 and info[0][7] else ''
        if not _is_valid_crc32(crc):
            crc = ''
        skey = hashlib.sha256(json.dumps(info, ensure_ascii=False, sort_keys=True).encode()).hexdigest()
        if crc or is_mystery:
            clues_by_source_key[skey] = (crc, is_mystery)
        # Fallback bucket: only include unresolved (uid == 0), non-mystery packets so resolved users cannot contaminate
        raw_uid = pos_int(info[2][0]) if isinstance(info[2], list) and info[2] else None
        if crc and not is_mystery and not raw_uid:
            text = str(info[1])
            ts_raw = info[0][4] if len(info[0]) > 4 and isinstance(info[0][4], (int, float)) else 0
            if ts_raw > 10**11:
                ts_sec = int(ts_raw // 1000)
            elif ts_raw > 0:
                ts_sec = int(ts_raw)
            else:
                ts_sec = int(epoch(received_utc))
            clues_by_ts_text.setdefault((ts_sec, text), []).append(crc)
    return clues_by_source_key, clues_by_ts_text


def overlay_session_danmaku_identities(
    source: dict[str, Any],
    users_by_uid: dict[int, str | None],
    uids_by_crc32: dict[str, list[int]],
    *,
    evidence=None,
) -> tuple[dict[str, Any], dict[str, int]]:
    """在内存副本上用全局 CRC32 字典消解匿名弹幕事件，绝不改动源数据。"""
    clues_by_source_key, clues_by_ts_text = _danmaku_evidence(source) if evidence is None else evidence

    counters = {'resolved_uid_danmaku': 0, 'ambiguous_danmaku': 0, 'untouched_danmaku': 0}
    new_items = []
    for kind, at_utc, raw_data in source.get('items', []):
        if (kind != 'danmaku' or not isinstance(raw_data, dict)
                or raw_data.get('identity_status') != 'unresolved'
                or raw_data.get('sender_hidden')):
            new_items.append((kind, at_utc, raw_data))
            continue
        data = dict(raw_data)
        crc = None
        is_mystery = False
        skey = data.get('source_key')
        if isinstance(skey, str) and skey in clues_by_source_key:
            crc, is_mystery = clues_by_source_key[skey]
        else:
            text = str(data.get('text') or '')
            ts_sec = int(epoch(at_utc))
            for delta in (0, -1, 1, -2, 2):
                bucket = clues_by_ts_text.get((ts_sec + delta, text))
                if bucket:
                    crc = bucket.pop(0)
                    break
        if is_mystery or not crc:
            counters['untouched_danmaku'] += 1
            new_items.append((kind, at_utc, data))
            continue
        cands = list(uids_by_crc32.get(crc, ()))
        author_raw = str(data.get('author') or '').strip()
        if cands and author_raw and not author_raw.startswith('*'):
            prefix = author_raw.split('*')[0]
            if prefix:
                filtered = [
                    u for u in cands
                    if not users_by_uid.get(u) or (users_by_uid.get(u) or '').startswith(prefix)
                ]
                cands = filtered
        if len(cands) == 1:
            resolved_uid = cands[0]
            data.pop('analysis_identity_basis', None)
            data['sender_uid'] = str(resolved_uid)
            data['identity_status'] = 'uid'
            data['sender_hidden'] = False
            clean = users_by_uid.get(resolved_uid)
            if clean and (not author_raw or is_masked_name(author_raw)):
                data['author'] = clean
            counters['resolved_uid_danmaku'] += 1
        elif len(cands) > 1:
            counters['ambiguous_danmaku'] += 1
        else:
            counters['untouched_danmaku'] += 1
        new_items.append((kind, at_utc, data))
    return {**source, 'items': new_items}, counters


_LIVE_IDENTITY_CACHE = {}


def overlay_session_identities_from_warehouse(
    source: dict[str, Any],
    warehouse_path: Path,
    *,
    config: dict[str, Any] | None = None,
    cutoff: float | None = None,
    live_cache: bool = False,
) -> tuple[dict[str, Any], dict[str, int]]:
    """同时对匿名场次的礼物（MD5/头像/盲盒）与弹幕（CRC32）做全局数仓身份消解。"""
    path = warehouse_path.resolve()
    now = time.monotonic()
    cached = _LIVE_IDENTITY_CACHE.get(path) if live_cache else None
    if cached and now - cached[0] < 120:
        maps = cached[1]
    else:
        maps = _load_full_identity_dictionary(path)
        if live_cache:
            _LIVE_IDENTITY_CACHE.clear()
            _LIVE_IDENTITY_CACHE[path] = (now, maps)
    users_by_uid, uid_by_md5, uid_by_unique_face, uids_by_crc32 = maps
    blind_box = None
    if config is not None and cutoff is not None:
        try:
            blind_box = _load_blind_box_assignments(warehouse_path, config, cutoff)
        except Exception:
            blind_box = None
    resolved, gift_counters = overlay_session_gift_identities(
        source, users_by_uid, uid_by_md5, uid_by_unique_face, blind_box_assignments=blind_box,
    )
    resolved, dm_counters = overlay_session_danmaku_identities(resolved, users_by_uid, uids_by_crc32)
    return resolved, {**gift_counters, **dm_counters}


def _recompute_summaries(
    existing_snapshot: dict[str, Any],
    resolved_source: dict[str, Any],
    cutoff: float,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """仅重算 gift_summary 与 activity_summary（含单曲去重送礼人数），不动 followups 及其他快照字段。"""
    new_gift_summary = summarize_gifters(resolved_source)
    timed = [item[:4] for item in gift_observations(resolved_source, event_time_only=True)]
    new_activity_summary = deepcopy(existing_snapshot.get('activity_summary', []))

    for row in new_activity_summary:
        if row.get('time_unknown'):
            selected = [(cnt, amt, uid) for at, cnt, amt, uid in timed if at is None]
        else:
            start = epoch(row['start'])
            observed_end = epoch(row.get('window_end', row['end']))
            end = epoch(row['end'])
            selected = [
                (cnt, amt, uid)
                for at, cnt, amt, uid in timed
                if at is not None and (start <= at < observed_end or (at == cutoff == end and start <= at))
            ]
        row.update(
            gift_count=sum(cnt for cnt, _, _ in selected if cnt is not None),
            gift_count_unknown=sum(cnt is None for cnt, _, _ in selected),
            gift_users=len({str(uid) for _, _, uid in selected if uid}),
            gift_users_unknown_events=sum(not uid for _, _, uid in selected),
            gift_amount_yuan=sum(amt for _, amt, _ in selected if amt is not None) / 1000,
            gift_amount_unknown=sum(amt is None for _, amt, _ in selected),
        )
        value_fields(row)

    return new_gift_summary, new_activity_summary


def _compute_final_artifacts(workspace: Path) -> dict[str, str]:
    return {
        name: hashlib.sha256((workspace / name).read_bytes()).hexdigest()
        for name in _ARTIFACT_NAMES
        if (workspace / name).is_file()
    }


def _atomic_write_bytes(path: Path, content: bytes) -> None:
    tmp = path.with_suffix(path.suffix + '.atomic.tmp')
    with tmp.open('wb') as handle:
        handle.write(content)
        handle.flush()
        os.fsync(handle.fileno())
    tmp.replace(path)


_GIFT_RAW_COMMANDS = ('COMBO_SEND', 'ONLINE_RANK_V3', 'SEND_GIFT', 'SEND_GIFT_V2',
                      'GUARD_BUY', 'SUPER_CHAT_MESSAGE', 'USER_TOAST_MSG_V2',
                      INTERACTIVE_GIFT_COMMAND)
_EVIDENCE_MIN_RAW = 20_000


class _SummaryInput:
    """同一 SQLite 读快照供轻量指纹和冷路径取数使用，不读取 ASR/音频。"""

    def __init__(self, db, config, cutoff, linked):
        self.db = db
        self.params = (str(config['room_id']), config['start_utc'])
        self.cutoff = cutoff
        self.linked = linked
        self.tables = {row[0] for row in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        probe = self._rows('timeline', 'at_utc', 'kind', " AND kind='gift'", bounded=True, payload="''", ordered=False)
        with closing(probe):
            self.has_gift = next(probe, None) is not None
        if not self.has_gift:
            raw_probe = self._rows(
                'raw_events', 'received_utc', 'command',
                f" AND command='{INTERACTIVE_GIFT_COMMAND}'", bounded=True, payload="''", ordered=False,
            )
            with closing(raw_probe):
                self.has_gift = next(raw_probe, None) is not None

    def _rows(self, table, at, field, extra='', *, bounded, payload='data', ordered=True):
        if table not in self.tables:
            return
        sql = (f'SELECT id,{at},{field},CAST(({payload}) AS BLOB) FROM {table}'
               f' WHERE room_id=? AND {at}>=? AND {at}<?{extra}')
        params = (*self.params, '9999')
        if bounded:
            # SQLite 日期只做保守预筛；epoch 最终判断（含截止点及带时区偏移的旧数据）。
            sql += f' AND (julianday({at}) IS NULL OR julianday({at}) <= julianday(?))'
            params += (iso(self.cutoff + 1),)
        if ordered:
            # 配合采集库 (room_id, time, id) 索引；冷路径再恢复业务要求的插入顺序。
            sql += f' ORDER BY {at},id'
        for row in self.db.execute(sql, params):
            if not bounded or epoch(row[1]) <= self.cutoff:
                yield row

    def _group_specs(self):
        raw_filter = " AND (command IS NULL OR command='' OR command IN (" + ','.join(
            "'" + cmd + "'" for cmd in _GIFT_RAW_COMMANDS) + ')'
        if self.linked:
            raw_filter += " OR substr(command,1,9)='DANMU_MSG'"
        # 非礼物只给礼物提供 UID/昵称回退；仅待消解弹幕需要原文做 CRC32 匹配。
        # 用 -> 保留 JSON 布尔/数字/字符串类型（json_extract 会将布尔变成数字）。
        use_full = "kind='gift'"
        relevant = (" OR data -> '$.sender_uid' NOT IN ('null','false','0','\"\"')"
                    " OR data -> '$.gift.sender_uid' NOT IN ('null','false','0','\"\"')")
        if self.linked:
            unresolved = "data ->> '$.identity_status'='unresolved'"
            use_full += f" OR (kind='danmaku' AND {unresolved})"
            relevant += f' OR {unresolved}'
        payload = f'''CASE WHEN {use_full} THEN data ELSE json_object(
            'identity_status', data -> '$.identity_status', 'sender_hidden', data -> '$.sender_hidden',
            'sender_uid', data -> '$.sender_uid', 'author', data -> '$.author',
            'gift', json_object('sender_uid', data -> '$.gift.sender_uid')) END'''
        yield 'raw', 'raw_events', 'received_utc', 'command', raw_filter + ')', not self.linked, 'data'
        yield 'items', 'timeline', 'at_utc', 'kind', " AND (kind='gift'" + relevant + ')', not self.linked, payload

    def fingerprint_and_source(self, *, decode=True):
        """按组单遍扫描：始终产出字节流指纹；decode=True 时同遍解码出 source。

        指纹字节流与旧实现完全一致（SQL 顺序 raw→items）；warm 路径用 decode=False
        跳过解码，freshness 未失效时不再付出 json.loads 的代价。
        """
        if not self.has_gift:
            # 与旧实现一致：无礼物场次对空输入取哈希，旧收据不因本轮改动集体失效。
            return hashlib.sha256().hexdigest(), ({'raw': [], 'items': [], 'segments': []} if decode else None)
        result = hashlib.sha256()
        collected: dict[str, list] = {'raw': [], 'items': []}
        for group, table, at, field, extra, bounded, payload in self._group_specs():
            result.update(group.encode() + b'\0')
            for ident, at_val, kind, blob in self._rows(table, at, field, extra, bounded=bounded, payload=payload):
                payload_bytes = bytes(blob or b'')
                result.update(encoded([ident, at_val, kind, len(payload_bytes)]) + b'\0')
                result.update(payload_bytes)
                if decode:
                    collected[group].append((ident, at_val, kind, payload_bytes))
        if not decode:
            return result.hexdigest(), None
        source: dict[str, list] = {'raw': [], 'items': [], 'segments': []}
        for group in ('raw', 'items'):
            for ident, at_val, kind, payload_bytes in sorted(collected[group]):
                if group == 'raw' and kind == INTERACTIVE_GIFT_COMMAND:
                    try:
                        data = json_loads(payload_bytes)
                    except (ValueError, TypeError):
                        data = {}
                else:
                    data = json_loads(payload_bytes)
                if group == 'raw':
                    source[group].append((at_val, kind, data))
                else:
                    data['_record_id'] = ident
                    if kind == 'gift' and isinstance(data.get('gift'), dict):
                        data['text'] = gift_text(data['gift'], data.get('text', ''))
                    source[group].append((kind, at_val, data))
        source['guard_display_times'] = guard_display_times(source['raw'], source['items'], self.params[0])
        source['items'].extend(interactive_gift_rows(source['raw'], source['items'], self.params[0]))
        return result.hexdigest(), source


def _file_digest(path):
    try:
        with path.open('rb') as handle:
            return hashlib.file_digest(handle, 'sha256').hexdigest()
    except FileNotFoundError:
        return None


def _artifact_basis(session_dir):
    return {name: _file_digest(session_dir / name) for name in _BASIS_FILES}


def _pack_evidence(source, start, cutoff):
    def gift(raw):
        clues = extract_raw_gift_clues(raw)
        return [list(clues['by_tid_batch'].items()), [g for g in clues['all_gifts'] if not g.get('tid')]]

    dan_by_key, dan_by_text = _danmaku_evidence(source)
    scoped = scope_source(source, start, cutoff)
    return [source['items'], gift(source['raw']), [dan_by_key, list(dan_by_text.items())],
            gift(scoped['raw']), [row for row in scoped['raw'] if row[1] == 'USER_TOAST_MSG_V2'],
            source.get('guard_display_times', [])]


def _unpack_evidence(packed):
    def gift(rows):
        keys, fallback = rows
        return {'by_tid_batch': {tuple(k): v for k, v in keys}, 'all_gifts': fallback}

    items, full_gift, dan, scoped_gift, guard_toasts, display_times = packed
    by_key, by_text = dan
    return ({'items': items, 'raw': guard_toasts, 'segments': [], 'guard_display_times': display_times}, gift(full_gift),
            (by_key, {tuple(k): v for k, v in by_text}), gift(scoped_gift))


class _ReadRun:
    def __init__(self, stack, warehouse_path):
        self.stack = stack
        self.warehouse_path = warehouse_path.resolve()
        self.readers = {}
        self.wh, self.maps, _ = self.reader(self.warehouse_path)

    def reader(self, path):
        path = path.resolve()
        if path not in self.readers:
            wh = self.stack.enter_context(closing(open_readonly_sqlite(path)))
            wh.execute('BEGIN')
            names, md5, faces, crc = _read_identity_dictionary(wh)
            self.readers[path] = (wh, (names, md5, faces),
                                  (names, {key.lower(): uid for key, uid in md5.items()}, faces, crc))
        return self.readers[path]


def _process_single_session(
    session_dir: Path,
    run: _ReadRun,
    *,
    execute: bool,
    freshness: Freshness | None,
) -> dict[str, Any]:
    wf_path = session_dir / 'workflow.json'
    cfg_path = session_dir / 'config.json'
    snap_path = session_dir / 'public/snapshot.json'
    html_path = session_dir / 'public/index.html'
    state_path = session_dir / 'state.json'

    if not (wf_path.is_file() and cfg_path.is_file()):
        return {'status': 'skipped_missing_files'}

    workflow = json.loads(wf_path.read_text())
    stage = workflow.get('stage')
    if stage not in ('completed', 'attention'):
        return {'status': 'skipped_not_completed'}
    if stage == 'attention':
        if state_path.is_symlink():
            return {'status': 'skipped_workspace_mismatch'}
        if not state_path.is_file():
            return {'status': 'skipped_missing_files'}
        if not session_sealed_for_warehouse(workflow, json.loads(state_path.read_text())):
            return {'status': 'skipped_not_completed'}

    raw_cfg = json.loads(cfg_path.read_text())
    if raw_cfg.get('local_only') is not True:
        return {'status': 'skipped_not_local_only'}

    if not (snap_path.is_file() and html_path.is_file() and state_path.is_file()):
        return {'status': 'skipped_missing_files'}

    with ExitStack() as locks:
        if execute:
            try:
                for filename in ('workflow.lock', 'publisher.lock'):
                    path = session_dir / filename
                    fd = os.open(path, os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW, 0o600)
                    locks.callback(os.close, fd)
                    fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                return {'status': 'skipped_locked'}
        if not all(path.is_file() for path in (wf_path, cfg_path, snap_path, html_path, state_path)):
            return {'status': 'skipped_state_changed'}
        if (session_dir / 'public').is_symlink() or any(
            (session_dir / name).is_symlink() for name in (*_BASIS_FILES, 'identity_backfill_history.jsonl')
        ):
            return {'status': 'skipped_workspace_mismatch'}
        files = _artifact_basis(session_dir) if freshness else None
        old_wf_bytes = wf_path.read_bytes()
        wf_locked = json.loads(old_wf_bytes)
        state_locked = json.loads(state_path.read_text())
        config = load_config(cfg_path)
        if not session_sealed_for_warehouse(wf_locked, state_locked) or config.get('local_only') is not True:
            return {'status': 'skipped_state_changed'}
        workspace = Path(config['workspace']).resolve()
        if workspace != session_dir.resolve():
            return {'status': 'skipped_workspace_mismatch'}
        if wf_locked.get('stage') == 'attention' and not verify_snapshot(config).get('valid'):
            return {'status': 'skipped_unverified'}
        db_path = Path(config['database']).resolve()
        assert_distinct_warehouse_path(run.warehouse_path, [db_path])
        linked_path = Path(config['warehouse_database']).resolve() if config.get('warehouse_database') else None
        linked_maps = ()
        if linked_path is not None and linked_path.is_file():
            assert_distinct_warehouse_path(linked_path, [db_path])
            _, _, linked_maps = run.reader(linked_path)
        maps = (*run.maps, *linked_maps)
        _, cutoff = state_at_cutoff(config)
        cache = EvidenceCache(freshness) if freshness and linked_maps else None
        if cache is not None and not cache.enabled():
            cache = None
        cached = None
        with closing(open_readonly_sqlite(db_path)) as db:
            db.execute('PRAGMA temp_store=MEMORY')
            db.execute('BEGIN')
            assignments = _blind_box_assignments(run.wh, db, config, cutoff, prefilter=True)
            if assignments is None:
                return {'status': 'skipped_warehouse_window_mismatch'}
            inputs = _SummaryInput(db, config, cutoff, bool(linked_maps))
            fingerprint = None
            if freshness:
                # warm 路径只做字节哈希扫描，不解码；失效后才付出解码代价。
                fingerprint, _ = inputs.fingerprint_and_source(decode=False)
                basis = {
                    'files': files, 'source': fingerprint, 'cutoff': cutoff,
                    'linked': bool(linked_maps), 'blind': hashlib.sha256(encoded(sorted(assignments.items()))).hexdigest(),
                }
                outcome = freshness.outcome(workspace, basis, maps)
                if outcome is not None:
                    return {'status': outcome, 'cached': True}
            if cache is not None:
                packed = cache.read(workspace, fingerprint, config['start_utc'], cutoff)
                if packed is not None:
                    try:
                        cached = _unpack_evidence(packed)
                    except (TypeError, ValueError, KeyError):
                        pass
                    del packed
            if cached is None:
                _, source = inputs.fingerprint_and_source()

        gift_evidence = dan_evidence = scoped_evidence = None
        if cached is not None:
            source, gift_evidence, dan_evidence, scoped_evidence = cached
        elif (cache is not None and execute and len(source['raw']) >= _EVIDENCE_MIN_RAW
              and any(item.get('identity_status') == 'unresolved' for _, _, item in source['items'])):
            packed = _pack_evidence(source, config['start_utc'], cutoff)
            cache.write(workspace, fingerprint, config['start_utc'], cutoff, packed)
            _, gift_evidence, dan_evidence, scoped_evidence = _unpack_evidence(packed)
            del packed

        tracked, accesses = trace(maps) if freshness else (maps, None)
        if linked_maps and any(item.get('identity_status') == 'unresolved' for _, _, item in source['items']):
            # 与 read_session_source 一样先叠加再裁剪；后续证据可能参与旧礼物推断。
            names, md5, faces, crc = tracked[3:]
            source, _ = overlay_session_gift_identities(source, names, md5, faces, evidence=gift_evidence)
            source, _ = overlay_session_danmaku_identities(source, names, crc, evidence=dan_evidence)
        guard_display_count = sum(epoch(config['start_utc']) <= epoch(at) <= cutoff
                                  for at in source.get('guard_display_times', ()))
        source = scope_source(source, config['start_utc'], cutoff)
        resolved, counters = overlay_session_gift_identities(source, *tracked[:3], assignments, evidence=scoped_evidence)
        # 人工归属与发布分支同源：无效文件按自动归属继续，并计入回退。
        override_fallback = False
        try:
            resolved = apply_gift_identity_overrides(resolved, config, cutoff)
        except (OSError, KeyError, TypeError, ValueError):
            override_fallback = True
        old_snap_bytes = snap_path.read_bytes()
        locked_snapshot = json.loads(old_snap_bytes)
        locked_gift_summary, locked_activity_summary = _recompute_summaries(locked_snapshot, resolved, cutoff)
        expected_count = (locked_snapshot.get('session_summary') or {}).get('gift_count')
        actual_count = sum(row['gift_count'] for row in locked_gift_summary)

        def remember(expected_files, *, outcome='fresh'):
            if execute and freshness:
                after = _artifact_basis(workspace)
                if after == expected_files:
                    freshness.remember(workspace, {**basis, 'files': after}, maps, accesses, outcome=outcome)

        def skip_accounting_mismatch():
            if not override_fallback:
                remember(files, outcome=ACCOUNTING_MISMATCH)
            return {'status': ACCOUNTING_MISMATCH, 'recomputed': True}

        interactive_count = sum(
            int(item['gift'].get('num', 1) or 0)
            for kind, _, item in source['items']
            if kind == 'gift' and isinstance(item.get('gift'), dict)
            and item['gift'].get('event_type') == INTERACTIVE_GIFT_COMMAND
        )
        if expected_count is not None and actual_count != expected_count:
            if interactive_count and actual_count - interactive_count == expected_count:
                return skip_accounting_mismatch()
            # 旧快照把大航海特效另计一件；金额也不同，不能只改明细，留待整场重建。
            if guard_display_count and actual_count + guard_display_count == expected_count:
                return skip_accounting_mismatch()
            raise ValueError(f'回填后礼物件数不守恒：期望 {expected_count}，实际 {actual_count}')
        # 旧页若需改金额，应重建整场快照；身份回填不能只改明细、留下旧曲线和总额。
        if interactive_count or any(
            isinstance(item.get('gift'), dict) and item['gift'].get('guard_order_total_milli') is not None
            for _, _, item in source['items']
        ):
            previous = locked_snapshot.get('gift_summary', [])
            if (sum(row.get('gift_count', 0) for row in previous) != actual_count
                    or round(sum(row.get('value_yuan', 0) for row in previous), 3) != round(
                        sum(row.get('value_yuan', 0) for row in locked_gift_summary), 3)):
                return skip_accounting_mismatch()

        if (locked_gift_summary == locked_snapshot.get('gift_summary')
                and locked_activity_summary == locked_snapshot.get('activity_summary')):
            if execute and freshness:
                if not verify_snapshot(config).get('valid'):
                    return {'status': 'skipped_unverified', 'recomputed': True}
                remember(files)
            return {'status': 'unchanged', 'recomputed': True}

        change_detail = {
            'session_key': str(config.get('workflow_key') or session_dir.name),
            'room_id': str(config['room_id']),
            'gift_summary_rows_before': len(locked_snapshot.get('gift_summary', [])),
            'gift_summary_rows_after': len(locked_gift_summary),
            **counters,
        }
        if override_fallback:
            change_detail['override_fallback'] = True
        if not execute:
            return {'status': 'would_update', 'recomputed': True, **change_detail}
        old_html_bytes = html_path.read_bytes()
        history_path = workspace / 'identity_backfill_history.jsonl'
        old_history_bytes = history_path.read_bytes() if history_path.is_file() else None
        temp_paths = (
            html_path.with_suffix('.html.tmp'), snap_path.with_suffix('.json.tmp'),
            history_path.with_suffix('.jsonl.atomic.tmp'), wf_path.with_suffix('.json.tmp'),
            *(p.with_suffix(p.suffix + '.atomic.tmp') for p in (html_path, snap_path, wf_path)),
        )
        if any(p.is_symlink() or (p.exists() and (not p.is_file() or p.stat().st_nlink != 1)) for p in temp_paths):
            return {'status': 'skipped_workspace_mismatch', 'recomputed': True}
        before_sha = {
            'public/snapshot.json': hashlib.sha256(old_snap_bytes).hexdigest(),
            'public/index.html': hashlib.sha256(old_html_bytes).hexdigest(),
        }

        public_dir = workspace / 'public'
        try:
            updated_snapshot = deepcopy(locked_snapshot)
            updated_snapshot['gift_summary'] = locked_gift_summary
            updated_snapshot['activity_summary'] = locked_activity_summary
            write_snapshot(
                updated_snapshot,
                public_dir,
                navigation=workspace / 'navigation.json',
                temporary_suffix='.html.tmp',
            )

            verification = verify_snapshot(config)
            if not verification.get('valid'):
                raise ValueError(f"回填快照未通过原生校验：{verification.get('errors')}")

            after_sha = {
                'public/snapshot.json': hashlib.sha256(snap_path.read_bytes()).hexdigest(),
                'public/index.html': hashlib.sha256(html_path.read_bytes()).hexdigest(),
            }

            audit_entry = {
                'updated_at_utc': utc_now_iso(),
                'before_sha256': before_sha,
                'after_sha256': after_sha,
                **change_detail,
            }
            encoded_line = (json.dumps(audit_entry, ensure_ascii=False, separators=(',', ':')) + '\n').encode('utf-8')
            _atomic_write_bytes(history_path, (old_history_bytes or b'') + encoded_line)

            if wf_locked.get('stage') == 'completed':
                wf_locked['final_artifacts'] = _compute_final_artifacts(workspace)
                atomic_json(wf_path, wf_locked)
        except BaseException as exc:
            # 全链路异常恢复：任何中间步骤失败均还原页面、审计日志与 workflow.json
            for tmp_candidate in temp_paths:
                tmp_candidate.unlink(missing_ok=True)
            _atomic_write_bytes(snap_path, old_snap_bytes)
            _atomic_write_bytes(html_path, old_html_bytes)
            if old_history_bytes is None:
                history_path.unlink(missing_ok=True)
            else:
                _atomic_write_bytes(history_path, old_history_bytes)
            if wf_locked.get('stage') == 'completed':
                _atomic_write_bytes(wf_path, old_wf_bytes)
            if isinstance(exc, ValueError) and '已自动回滚' in str(exc):
                raise
            raise ValueError(f'回填执行失败，已自动回滚：{type(exc).__name__}: {exc}') from exc

        if freshness:
            remember({**files, **after_sha, 'workflow.json': _file_digest(wf_path)})
        return {'status': 'updated', 'recomputed': True, **audit_entry}


def backfill_local_pages(
    warehouse_path: Path,
    session_roots: list[Path],
    *,
    execute: bool = False,
    freshness_dir: Path | None = None,
    checkpoint: Path | None = None,
    budget_seconds: float | None = None,
    summary_only: bool = False,
    workers: int = 1,
) -> dict[str, Any]:
    """默认只读；执行时只为已验证产物保存收据，轮转断点不等于完成标记。"""
    started = time.monotonic()
    if not isinstance(workers, int) or workers < 1:
        raise ValueError('--workers 须为正整数')
    if budget_seconds is not None and (not math.isfinite(budget_seconds) or budget_seconds <= 0):
        raise ValueError('--budget-seconds 须为有限正数')
    if checkpoint is not None and (not execute or budget_seconds is None):
        raise ValueError('--checkpoint 需要 --execute 与 --budget-seconds')
    roots = sorted({root.resolve() for root in session_roots})
    databases = [warehouse_path, *collect_session_databases(roots)]
    assert_distinct_warehouse_path(warehouse_path, databases[1:])
    protected = {db.resolve().with_name(db.resolve().name + suffix)
                 for db in databases for suffix in ('', '-wal', '-shm', '-journal')}
    if freshness_dir is not None:
        freshness_dir = freshness_dir.resolve()
        if (any(freshness_dir.is_relative_to(root) or root.is_relative_to(freshness_dir) for root in roots)
                or any(path.is_relative_to(freshness_dir) for path in protected)):
            raise ValueError('收据目录须独立于数仓、源库和场次目录')
        if freshness_dir.exists() and (not freshness_dir.is_dir() or freshness_dir.stat().st_mode & 0o077):
            raise ValueError('收据目录须为私有目录（0700）')
        if execute and not freshness_dir.is_dir():
            raise ValueError('执行前须创建私有收据目录（0700）')
    if checkpoint is not None:
        checkpoint = checkpoint.resolve()
        lock_path = checkpoint.with_name(checkpoint.name + '.lock')
        for path in (checkpoint, lock_path):
            if (path.resolve() in protected or any(path.resolve().is_relative_to(root) for root in roots)
                    or (freshness_dir is not None and path.resolve().is_relative_to(freshness_dir))):
                raise ValueError('回填断点须独立于数仓、源库、收据和场次目录')
            assert_distinct_warehouse_path(path, protected)

    with ExitStack() as stack:
        if checkpoint is not None:
            _state_lock(stack, lock_path)
        if execute and freshness_dir is not None:
            _state_lock(stack, freshness_dir / '.lock')
        freshness = Freshness(freshness_dir, warehouse_path) if freshness_dir is not None else None
        run = _ReadRun(stack, warehouse_path)
        return _backfill_pages(run, roots, started, execute, freshness, checkpoint, budget_seconds, summary_only,
                               workers=workers)


def _state_lock(stack, path):
    fd = os.open(path, os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW, 0o600)
    stack.callback(os.close, fd)
    fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)


def _session_mode(entry):
    """统一遍历的路由：local_only 走本地回填，已发布走远程回填，其余不计入候选。"""
    try:
        cfg = json.loads((entry / 'config.json').read_text())
    except (OSError, ValueError):
        return None
    if cfg.get('local_only') is True:
        return ('local', None, ())
    if cfg.get('local_only') is False and cfg.get('remote') and cfg.get('url'):
        from .warehouse_remote_backfill import _target_keys

        return ('remote', (cfg['remote'], cfg['url']), _target_keys(cfg))
    return None


_POOL: dict[str, Any] = {}


def _identity_dictionary(run):
    """与串行远程路径同源：原始 md5，另附 crc，不用小写副本。"""
    _, maps, linked = run.reader(run.warehouse_path)
    return (*maps, linked[3])


def _release_pool():
    finalizer = _POOL.pop('finalizer', None)
    stack = _POOL.pop('stack', None)
    _POOL.clear()
    if finalizer is not None:
        finalizer.cancel()
    if stack is not None:
        stack.close()


def _pool_init(warehouse, freshness_dir):
    from multiprocessing.util import Finalize

    _release_pool()
    stack = ExitStack()
    finalizer = Finalize(stack, stack.close, exitpriority=10)
    warehouse_path = Path(warehouse)
    freshness_path = Path(freshness_dir) if freshness_dir else None
    run = _ReadRun(stack, warehouse_path)
    fresh = Freshness(freshness_path, warehouse_path) if freshness_path is not None else None
    _POOL.update(stack=stack, finalizer=finalizer, warehouse=warehouse_path, freshness_dir=freshness_path,
                 run=run, freshness=fresh)


def _run_session_task(task):
    """并行 worker 入口：复用进程内只读取器与收据环境；异常原样上抛以终止整轮。"""
    mode, entry_str, raw_target, execute = task
    entry = Path(entry_str)
    started = time.monotonic()
    run = _POOL['run']
    freshness = _POOL['freshness']
    if mode == 'local':
        outcome = _process_single_session(entry, run, execute=execute, freshness=freshness)
    else:
        from .warehouse_remote_backfill import _session as remote_session

        def dictionary():
            return _identity_dictionary(run)

        try:
            status = remote_session(entry, run.warehouse_path, dictionary, execute, raw_target)
            outcome = {'status': status}
        except Exception as exc:  # noqa: BLE001
            outcome = {'status': 'remote_failed', 'error': f'{type(exc).__name__}: {exc}'}
    outcome = dict(outcome)
    outcome['seconds'] = round(time.monotonic() - started, 3)
    return outcome


def _backfill_pages(run, roots, started, execute, freshness, checkpoint, budget_seconds, summary_only,
                    workers=1):

    counts = {
        'updated': 0,
        'would_update': 0,
        'unchanged': 0,
        'fresh': 0,
        'published': 0,
        'would_publish': 0,
        'pending_publication': 0,
        'remote_failed': 0,
        'failed': 0,
        'skipped_not_completed': 0,
        'skipped_not_local_only': 0,
        'skipped_not_remote': 0,
        'skipped_missing_files': 0,
        'skipped_locked': 0,
        'skipped_unverified': 0,
        'skipped_warehouse_window_mismatch': 0,
        'skipped_shared_destination': 0,
        'skipped_target_changed': 0,
        'skipped_workspace_mismatch': 0,
        'skipped_accounting_mismatch': 0,
        'skipped_incompatible_html': 0,
        'skipped_legacy_pending': 0,
        'skipped_state_changed': 0,
        'skipped_override_changed': 0,
        'skipped_local_entry_error': 0,
    }
    changed_sessions: list[dict[str, Any]] = []
    entries = [entry for root in roots for entry in sorted(root.iterdir())
               if not entry.is_symlink() and entry.is_dir()]
    entries_by_key = {digest(str(entry)): entry for entry in entries}
    scope = digest([str(run.warehouse_path), [str(root) for root in roots]])
    receipted_keys: set[str] = set(entries_by_key) if freshness is None else {
        key for key, entry in entries_by_key.items() if freshness.receipt_path(entry).is_file()}
    if checkpoint is not None:
        saved = Freshness._read(checkpoint)
        if (isinstance(saved, dict) and saved.get('scope') == scope and saved.get('version') == 2
                and isinstance(saved.get('last'), str)):
            keys = sorted(entries_by_key)
            start = bisect_right(keys, saved['last'])
        else:
            keys = sorted(entries_by_key)
            start = 0
        rotation = [entries_by_key[key] for key in keys[start:] + keys[:start]]
    else:
        rotation = [entries_by_key[key] for key in sorted(entries_by_key)]
    # 未处理优先：无收据的本地场次排最前，本轮新场次不等轮转；远程场次每轮都查，归入轮转类。
    planned = []
    targets: Counter = Counter()
    for entry in rotation:
        mode = _session_mode(entry)
        if mode is None:
            counts['skipped_local_entry_error'] += 1
            continue
        planned.append((entry, mode))
        targets.update(x for x in mode[2] if x[1])
    work = []
    for entry, mode in planned:
        if mode[0] == 'remote' and any(targets[x] > 1 for x in mode[2]):
            # 与远程独立通道一致：共享发布目的地的场次全部保守跳过。
            counts['skipped_shared_destination'] += 1
            continue
        work.append((entry, mode, mode[0] == 'local' and digest(str(entry)) not in receipted_keys))
    work = [item for item in work if item[2]] + [item for item in work if not item[2]]

    processed = recomputed = failed = 0
    max_session_seconds = 0.0
    accounting_mismatch_cached = 0
    accounting_mismatch_seconds = {'cached': 0.0, 'recomputed': 0.0}
    done_positions: set[int] = set()
    pointer = 0

    def note_completion(index):
        # 断点指针只在轮转类前缀全部确认完成后推进，避免乱序完成把未处理场次跳过。
        nonlocal pointer
        done_positions.add(index)
        while pointer < len(work):
            item = work[pointer]
            if item[2]:
                pointer += 1
                continue
            if pointer not in done_positions:
                break
            if checkpoint is not None:
                write_private_json(checkpoint, {'version': 2, 'scope': scope, 'last': digest(str(item[0]))})
            pointer += 1

    def absorb(outcome, entry, *, local):
        nonlocal processed, recomputed, failed, max_session_seconds, accounting_mismatch_cached
        st = outcome.get('status', 'failed')
        counts[st] = counts.get(st, 0) + 1
        failed += int(st == 'failed')
        recomputed += int(outcome.get('recomputed', False))
        if not summary_only and st in ('updated', 'would_update', 'published', 'would_publish'):
            if local:
                changed_sessions.append(outcome)
            else:
                changed_sessions.append({'session': entry.name, **{
                    k: v for k, v in outcome.items() if k not in ('files', 'before', 'target')}})
        processed += 1
        seconds = outcome.get('seconds')
        if st == ACCOUNTING_MISMATCH:
            hit = bool(outcome.get('cached'))
            accounting_mismatch_cached += int(hit)
            accounting_mismatch_seconds['cached' if hit else 'recomputed'] += seconds or 0.0
        if seconds is not None:
            max_session_seconds = max(max_session_seconds, seconds)

    def run_one(entry, kind, raw_target):
        # 本地异常直接上抛（与旧语义一致）：写回失败自动回滚等完整性信号不能被当作普通计数吞掉。
        # 远程发布按场次容错：单个 SSH/目标异常只计入 remote_failed，不终止整轮。
        session_started = time.monotonic()
        if kind == 'local':
            outcome = dict(_process_single_session(entry, run, execute=execute, freshness=freshness))
        else:
            from .warehouse_remote_backfill import _session as remote_session

            def dictionary():
                return _identity_dictionary(run)

            try:
                status = remote_session(entry, run.warehouse_path, dictionary, execute, raw_target)
                outcome = {'status': status}
            except Exception as exc:  # noqa: BLE001
                outcome = {'status': 'remote_failed', 'error': f'{type(exc).__name__}: {exc}'}
        outcome['seconds'] = round(time.monotonic() - session_started, 3)
        return outcome

    if workers <= 1:
        for index, (entry, mode, _front) in enumerate(work):
            if budget_seconds is not None and time.monotonic() - started >= budget_seconds:
                break
            outcome = run_one(entry, mode[0], mode[1])
            absorb(outcome, entry, local=mode[0] == 'local')
            note_completion(index)
    else:
        import multiprocessing
        from concurrent.futures import FIRST_COMPLETED, ProcessPoolExecutor, wait

        if execute and freshness is not None:
            freshness.ensure_key()
        cursor = 0
        with ProcessPoolExecutor(max_workers=workers, mp_context=multiprocessing.get_context('spawn'),
                                 initializer=_pool_init,
                                 initargs=(str(run.warehouse_path),
                                           str(freshness.directory) if freshness is not None else None)) as pool:
            futures: dict[Any, int] = {}

            def drain(done):
                for future in done:
                    index = futures.pop(future)
                    entry, mode, _front = work[index]
                    absorb(future.result(), entry, local=mode[0] == 'local')
                    note_completion(index)

            while cursor < len(work) or futures:
                budget_open = budget_seconds is None or time.monotonic() - started < budget_seconds
                while cursor < len(work) and budget_open and len(futures) < workers * 2:
                    entry, mode, _front = work[cursor]
                    future = pool.submit(_run_session_task, (mode[0], str(entry), mode[1], execute))
                    futures[future] = cursor
                    cursor += 1
                if not futures:
                    break
                done, _ = wait(list(futures), timeout=1.0, return_when=FIRST_COMPLETED)
                drain(done)
                if not budget_open:
                    # 预算用尽：不再提交新任务；在途任务自然收尾。
                    while futures:
                        done, _ = wait(list(futures), return_when=FIRST_COMPLETED)
                        drain(done)
                    break

    return {
        'mode': 'execute' if execute else 'dry_run',
        **({} if summary_only else {'warehouse': str(run.warehouse_path), 'changed_sessions': changed_sessions}),
        'elapsed_seconds': round(time.monotonic() - started, 3),
        'dictionary_known_uids': len(run.maps[0]),
        'dictionary_unique_faces': len(run.maps[2]),
        'counts': counts,
        'progress': {'processed': processed, 'candidates': len(work), 'freshness_enabled': freshness is not None,
                     'budget_exhausted': processed < len(work), 'recomputed': recomputed,
                     'max_session_seconds': round(max_session_seconds, 3),
                     'accounting_mismatch_cached': accounting_mismatch_cached,
                     'accounting_mismatch_worker_seconds': {
                         key: round(seconds, 3) for key, seconds in accounting_mismatch_seconds.items()}},
    }

from __future__ import annotations

import json
import sqlite3
from datetime import datetime, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

from bilibili_live_monitor.warehouse import (
    _aggregate_presence_for_sessions,
    _load_resolution_maps,
    open_warehouse,
    sync_warehouse,
)
from bilibili_live_monitor.warehouse_protocol import uid_crc32, uid_md5

BASE_TS = 1_800_100_000


def _iso(offset: float) -> str:
    return datetime.fromtimestamp(BASE_TS + offset, timezone.utc).isoformat()


def _create_source_db(path: Path) -> sqlite3.Connection:
    conn = sqlite3.connect(path)
    conn.executescript(
        """
        CREATE TABLE raw_events (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            room_id TEXT NOT NULL,
            received_utc TEXT NOT NULL,
            command TEXT NOT NULL,
            data TEXT NOT NULL
        );
        CREATE TABLE timeline (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            room_id TEXT NOT NULL,
            kind TEXT NOT NULL,
            at_utc TEXT NOT NULL,
            data TEXT NOT NULL
        );
        CREATE TABLE rooms (
            room_id TEXT PRIMARY KEY,
            data TEXT NOT NULL
        );
        """
    )
    conn.commit()
    return conn


def _create_completed_session(
    root: Path,
    name: str,
    db_path: Path,
    room_id: str,
    start_offset: int,
    end_offset: int,
    *,
    label: str = '测试房',
) -> Path:
    sdir = root / name
    sdir.mkdir(parents=True, exist_ok=True)
    cfg = {
        'workflow_key': name,
        'database': str(db_path),
        'room_id': room_id,
        'label': label,
        'workspace': str(sdir),
        'start_utc': _iso(start_offset),
        'live_start': datetime.fromtimestamp(BASE_TS + start_offset, ZoneInfo('Asia/Shanghai')).strftime('%Y-%m-%d %H:%M:%S'),
        'deadline': BASE_TS + end_offset + 60,
        'local_only': True,
        'content_mode': 'talk',
    }
    (sdir / 'config.json').write_text(json.dumps(cfg), encoding='utf-8')
    (sdir / 'workflow.json').write_text(json.dumps({'stage': 'completed'}), encoding='utf-8')
    (sdir / 'state.json').write_text(json.dumps({'cutoff': BASE_TS + end_offset}), encoding='utf-8')
    return sdir


def _reference_presence_rows(conn: sqlite3.Connection) -> list[tuple]:
    return conn.execute(
        """
        WITH resolved AS (
            SELECT * FROM v_resolved_events
        ),
        latest_medal AS (
            SELECT session_key, actor_key, medal_ruid, medal_room_id, medal_name, medal_level
            FROM (
                SELECT session_key, actor_key, medal_ruid, medal_room_id, medal_name, medal_level,
                       ROW_NUMBER() OVER (
                           PARTITION BY session_key, actor_key
                           ORDER BY event_ts DESC, event_seq DESC
                       ) AS rn
                FROM resolved
                WHERE medal_level IS NOT NULL OR medal_name IS NOT NULL OR medal_ruid IS NOT NULL
            )
            WHERE rn = 1
        ),
        latest_worn_medal AS (
            SELECT session_key, actor_key,
                   worn_medal_ruid, worn_medal_name, worn_medal_level, worn_medal_guard_level
            FROM (
                SELECT session_key, actor_key,
                       worn_medal_ruid, worn_medal_name, worn_medal_level, worn_medal_guard_level,
                       ROW_NUMBER() OVER (
                           PARTITION BY session_key, actor_key
                           ORDER BY event_ts DESC, event_seq DESC
                       ) AS rn
                FROM resolved
                WHERE worn_medal_level IS NOT NULL OR worn_medal_name IS NOT NULL OR worn_medal_ruid IS NOT NULL
            )
            WHERE rn = 1
        )
        SELECT
            r.session_key,
            r.actor_key,
            MIN(r.room_id) AS room_id,
            MAX(r.resolved_uid) AS resolved_uid,
            MIN(r.event_ts) AS first_event_ts,
            MAX(r.event_ts) AS last_event_ts,
            SUM(CASE WHEN r.kind = 'entry' THEN 1 ELSE 0 END) AS entry_count,
            SUM(CASE WHEN r.kind = 'danmaku' THEN 1 ELSE 0 END) AS danmaku_count,
            SUM(CASE WHEN r.kind = 'like' THEN 1 ELSE 0 END) AS like_count,
            SUM(CASE WHEN r.kind IN ('gift', 'guard', 'sc') THEN 1 ELSE 0 END) AS gift_event_count,
            SUM(COALESCE(r.paid_milli_yuan, 0)) AS paid_milli_yuan,
            SUM(COALESCE(r.output_milli_yuan, 0)) AS output_milli_yuan,
            COALESCE(MAX(r.wealth_level), 0) AS max_wealth_level,
            MIN(CASE WHEN r.guard_level IN (1, 2, 3) THEN r.guard_level END) AS guard_level,
            m.medal_ruid,
            m.medal_room_id,
            m.medal_name,
            m.medal_level,
            wm.worn_medal_ruid,
            wm.worn_medal_name,
            wm.worn_medal_level,
            wm.worn_medal_guard_level
        FROM resolved r
        LEFT JOIN latest_medal m
            ON r.session_key = m.session_key AND r.actor_key = m.actor_key
        LEFT JOIN latest_worn_medal wm
            ON r.session_key = wm.session_key AND r.actor_key = wm.actor_key
        GROUP BY r.session_key, r.actor_key
        ORDER BY r.session_key, r.actor_key
        """
    ).fetchall()


def _dump_all_tables(wh_path: Path) -> dict[str, list[tuple]]:
    tables = (
        ('dim_users', 'ORDER BY uid'),
        ('dim_user_faces', 'ORDER BY face_sha1, uid'),
        ('dim_rooms', 'ORDER BY room_id'),
        ('dim_sessions', 'ORDER BY session_key'),
        ('fact_events', 'ORDER BY session_key, event_seq'),
        ('fact_transcripts', 'ORDER BY session_key, seq'),
        ('fact_room_metrics', 'ORDER BY session_key, minute_ts'),
        ('fact_cohost_intervals', 'ORDER BY session_key, interval_seq'),
        ('fact_session_presence', 'ORDER BY session_key, actor_key'),
    )
    out: dict[str, list[tuple]] = {}
    with sqlite3.connect(wh_path) as conn:
        for tbl, order in tables:
            cols = [c[1] for c in conn.execute(f'PRAGMA table_info({tbl})') if c[1] != 'ingested_at_utc']
            sel = ', '.join(cols)
            out[tbl] = conn.execute(f'SELECT {sel} FROM {tbl} {order}').fetchall()
    return out


def test_single_pass_presence_matches_reference_sql_bit_for_bit(tmp_path: Path):
    wh_path = tmp_path / 'wh.sqlite3'
    face_unique = 'a' * 40
    face_shared = 'b' * 40
    with open_warehouse(wh_path) as wh:
        with wh:
            wh.executemany(
                'INSERT INTO dim_users (uid, uid_md5, uid_crc32, latest_uname, first_char, '
                'max_wealth_level, first_seen_ts, last_seen_ts) VALUES (?, ?, ?, ?, ?, ?, ?, ?)',
                [
                    (101, uid_md5(101), uid_crc32(101), '甲一', '甲', 20, 100.0, 200.0),
                    (102, uid_md5(102), uid_crc32(102), '乙二', '乙', 10, 100.0, 200.0),
                    (103, uid_md5(103), uid_crc32(103), None, None, 5, 100.0, 200.0),
                ],
            )
            wh.executemany(
                'INSERT INTO dim_user_faces (face_sha1, uid, first_seen_ts, last_seen_ts) VALUES (?, ?, ?, ?)',
                [
                    (face_unique, 101, 100.0, 200.0),
                    (face_shared, 101, 100.0, 200.0),
                    (face_shared, 102, 100.0, 200.0),
                ],
            )
            wh.execute(
                'INSERT INTO dim_sessions (session_key, room_id, source_instance, source_db_path, '
                'start_ts, cutoff_ts, extractor_version, ingested_at_utc) VALUES (?, ?, ?, ?, ?, ?, ?, ?)',
                ('s1', '1000', 'anon', '/tmp/s.db', 100.0, 500.0, 3, '2030-01-01T00:00:00+00:00'),
            )
            events = [
                # 1. raw_uid with early medal & guard=3
                ('s1', 1, '1000', 110.0, 't', 'entry', 0, 101, '甲一', '甲', None, None, None, None, None,
                 None, None, 15, 3, 900, '1000', '旧牌', 12, 800, '旧外牌', 20, 3, 0, 0),
                # 2. clue_md5 resolving to 101 with newer medal & guard=2 & gift
                ('s1', 2, '1000', 120.0, 't', 'gift', 0, None, '甲***', '甲', uid_md5(101), None, None, None, None,
                 None, None, 25, 2, 900, '1000', '新牌', 14, 801, '新外牌', 25, 2, 15000, 30000),
                # 3. unique_face danmaku matching crc32 for 101 (later ts, no medal)
                ('s1', 3, '1000', 130.0, 't', 'danmaku', 0, None, '甲***', '甲', None, face_unique, uid_crc32(101),
                 None, None, None, None, None, None, None, None, None, None, None, None, None, None, 0, 0),
                # 4. unique_face danmaku with MISMATCHED crc32 -> must stay crc32 pseudonym
                ('s1', 4, '1000', 135.0, 't', 'danmaku', 0, None, '甲***', '甲', None, face_unique, 'deadbeef',
                 None, None, None, None, 5, None, None, None, None, None, None, None, None, None, 0, 0),
                # 5. shared_face gift -> must stay anon
                ('s1', 5, '1000', 140.0, 't', 'gift', 0, None, '乙***', '乙', None, face_shared, None,
                 None, None, None, None, 8, None, None, None, None, None, None, None, None, None, 1000, 1000),
                # 6. mystery event
                ('s1', 6, '1000', 145.0, 't', 'gift', 1, None, '神秘人', None, None, None, None,
                 None, None, None, None, None, None, None, None, None, None, None, None, None, None, 5000, 5000),
                # 7. quarantined blind_box_first_rank_window -> anon
                ('s1', 7, '1000', 150.0, 't', 'gift', 0, None, '乙***', '乙', None, None, None,
                 None, None, 102, 'blind_box_first_rank_window', None, None, None, None, None, None,
                 None, None, None, None, 2000, 2000),
                # 8. blind_box_rank_medal -> resolves to 102
                ('s1', 8, '1000', 155.0, 't', 'gift', 0, None, '乙***', '乙', None, None, None,
                 None, None, 102, 'blind_box_rank_medal', 12, 2, 900, '1000', '牌乙', 32,
                 None, None, None, None, 15000, 20000),
                # 9. unresolved md5 pseudonym
                ('s1', 9, '1000', 160.0, 't', 'gift', 0, None, '丙***', '丙', 'c' * 32, None, None,
                 None, None, None, None, None, None, None, None, None, None, None, None, None, None, 500, 500),
                # 10. unresolved crc32 without first_char
                ('s1', 10, '1000', 165.0, 't', 'danmaku', 0, None, None, None, None, None, '12345678',
                 None, None, None, None, None, None, None, None, None, None, None, None, None, None, 0, 0),
                # 11. same event_ts tie broken by event_seq for latest_medal
                ('s1', 11, '1000', 120.0, 't', 'like', 0, 101, '甲一', '甲', None, None, None,
                 None, None, None, None, None, None, 900, '1000', '同秒更晚牌', 15,
                 None, None, None, None, 0, 0),
            ]
            wh.executemany(
                """
                INSERT INTO fact_events (
                    session_key, event_seq, room_id, event_ts, time_source, kind, is_mystery,
                    raw_uid, raw_uname, clue_first_char, clue_md5, clue_face_sha1, clue_crc32,
                    resolved_crc32_uid, crc32_status, inferred_uid, inference_method,
                    wealth_level, guard_level,
                    medal_ruid, medal_room_id, medal_name, medal_level,
                    worn_medal_ruid, worn_medal_name, worn_medal_level, worn_medal_guard_level,
                    paid_milli_yuan, output_milli_yuan
                ) VALUES (
                    ?, ?, ?, ?, ?, ?, ?,
                    ?, ?, ?, ?, ?, ?,
                    ?, ?, ?, ?,
                    ?, ?,
                    ?, ?, ?, ?,
                    ?, ?, ?, ?,
                    ?, ?
                )
                """,
                events,
            )

        ref_rows = _reference_presence_rows(wh)
        md5_map, uid_meta, _, uniq_face = _load_resolution_maps(wh)
        fast_rows = sorted(
            _aggregate_presence_for_sessions(wh, ['s1'], md5_map, uid_meta, uniq_face),
            key=lambda r: (r[0], r[1]),
        )
        assert fast_rows == ref_rows


def test_parallel_sync_matches_serial_and_incremental_dirty_sessions_are_exact(tmp_path: Path):
    src_db = tmp_path / 'source.sqlite3'
    sessions_dir = tmp_path / 'sessions'
    wh_serial = tmp_path / 'wh_serial.sqlite3'
    wh_parallel = tmp_path / 'wh_parallel.sqlite3'

    conn = _create_source_db(src_db)
    face_u2 = 'd' * 40
    # 6 sessions so workers > 1 activates parallel extraction (>= 4 sessions)
    for i in range(6):
        s_off = i * 300
        e_off = s_off + 120
        _create_completed_session(sessions_dir, f'sess_{i:02d}', src_db, '5001', s_off, e_off)
        # Normal gift with md5 only for uid 201 (unknown initially)
        conn.execute(
            'INSERT INTO raw_events (room_id, received_utc, command, data) VALUES (?, ?, ?, ?)',
            (
                '5001', _iso(s_off + 20), 'SEND_GIFT',
                json.dumps({
                    'data': {
                        'uid': 0, 'uname': '张***', 'giftName': '小心心', 'num': 1,
                        'coin_type': 'gold', 'price': 1000, 'total_coin': 1000,
                        'batch_combo_id': f'batch:gift:combo_id:{uid_md5(201)}:1:{i}',
                        'tid': f't-md5-{i}', 'timestamp': BASE_TS + s_off + 20,
                    },
                }),
            ),
        )
        # Gift with custom face only in sess_00 for uid 202 (unknown initially)
        if i == 0:
            conn.execute(
                'INSERT INTO raw_events (room_id, received_utc, command, data) VALUES (?, ?, ?, ?)',
                (
                    '5001', _iso(s_off + 30), 'SEND_GIFT',
                    json.dumps({
                        'data': {
                            'uid': 0, 'uname': '李***', 'giftName': '荧光棒', 'num': 1,
                            'coin_type': 'gold', 'price': 2000, 'total_coin': 2000,
                            'face': f'https://i0.hdslb.com/bfs/face/{face_u2}.jpg',
                            'tid': 't-face-0', 'timestamp': BASE_TS + s_off + 30,
                        },
                    }),
                ),
            )
        # Plaintext entry for uid 203 in every session
        conn.execute(
            'INSERT INTO raw_events (room_id, received_utc, command, data) VALUES (?, ?, ?, ?)',
            (
                '5001', _iso(s_off + 10), 'ENTRY_EFFECT',
                json.dumps({
                    'data': {
                        'uid': 203, 'uname': '王三', 'target_id': 9001,
                        'uinfo': {'uid': 203, 'base': {'name': '王三', 'is_mystery': False}},
                    },
                }),
            ),
        )
    conn.commit()

    res_s1 = sync_warehouse(wh_serial, sources=[('s', src_db)], session_roots=[sessions_dir], workers=1)
    res_p1 = sync_warehouse(wh_parallel, sources=[('s', src_db)], session_roots=[sessions_dir], workers=4)
    assert res_s1['sessions']['ingested'] == 6
    assert res_p1['sessions']['ingested'] == 6
    assert _dump_all_tables(wh_serial) == _dump_all_tables(wh_parallel)

    # Incremental update 1: add 1 new session (sess_06) with NO new dict clues for old sessions
    _create_completed_session(sessions_dir, 'sess_06', src_db, '5001', 2000, 2120)
    conn.execute(
        'INSERT INTO raw_events (room_id, received_utc, command, data) VALUES (?, ?, ?, ?)',
        (
            '5001', _iso(2010), 'ENTRY_EFFECT',
            json.dumps({'data': {'uid': 203, 'uname': '王三', 'target_id': 9001}}),
        ),
    )
    conn.commit()
    res_p2 = sync_warehouse(wh_parallel, sources=[('s', src_db)], session_roots=[sessions_dir], workers=4)
    res_s2 = sync_warehouse(wh_serial, sources=[('s', src_db)], session_roots=[sessions_dir], workers=1)
    assert res_p2['resolution']['rebuilt_presence_sessions'] == 1
    assert res_s2['resolution']['rebuilt_presence_sessions'] == 1
    assert _dump_all_tables(wh_serial) == _dump_all_tables(wh_parallel)

    # Incremental update 2: reveal uid 202 with face_u2 (only sess_00 has face_u2!)
    conn.execute(
        'INSERT INTO raw_events (room_id, received_utc, command, data) VALUES (?, ?, ?, ?)',
        (
            '5001', _iso(2500), 'ENTRY_EFFECT',
            json.dumps({
                'data': {
                    'uid': 202, 'uname': '李四', 'target_id': 9001,
                    'face': f'https://i0.hdslb.com/bfs/face/{face_u2}.jpg',
                },
            }),
        ),
    )
    conn.commit()
    res_p3 = sync_warehouse(wh_parallel, sources=[('s', src_db)], session_roots=[sessions_dir], workers=4)
    assert res_p3['resolution']['rebuilt_presence_sessions'] == 1
    with open_warehouse(wh_parallel) as wh:
        assert wh.execute(
            "SELECT resolved_uid, paid_milli_yuan FROM fact_session_presence "
            "WHERE session_key='sess_00' AND actor_key='uid:202'"
        ).fetchone() == (202, 2000)

    # Incremental update 3: second uid (204) shares face_u2 -> collision must un-resolve sess_00!
    conn.execute(
        'INSERT INTO raw_events (room_id, received_utc, command, data) VALUES (?, ?, ?, ?)',
        (
            '5001', _iso(2600), 'ENTRY_EFFECT',
            json.dumps({
                'data': {
                    'uid': 204, 'uname': '赵五', 'target_id': 9001,
                    'face': f'https://i0.hdslb.com/bfs/face/{face_u2}.jpg',
                },
            }),
        ),
    )
    conn.commit()
    res_p4 = sync_warehouse(wh_parallel, sources=[('s', src_db)], session_roots=[sessions_dir], workers=4)
    assert res_p4['resolution']['rebuilt_presence_sessions'] == 1
    with open_warehouse(wh_parallel) as wh:
        assert wh.execute(
            "SELECT COUNT(*) FROM fact_session_presence WHERE session_key='sess_00' AND actor_key='uid:202'"
        ).fetchone()[0] == 0
        assert _reference_presence_rows(wh) == wh.execute(
            'SELECT * FROM fact_session_presence ORDER BY session_key, actor_key'
        ).fetchall()

    # Incremental update 4: out-of-band delete on fact_session_presence is still repaired on no-op sync
    with sqlite3.connect(wh_parallel) as raw_wh:
        raw_wh.execute("DELETE FROM fact_session_presence WHERE session_key='sess_02'")
        raw_wh.commit()
    res_p5 = sync_warehouse(wh_parallel, sources=[('s', src_db)], session_roots=[sessions_dir], workers=4)
    assert res_p5['resolution']['rebuilt_presence_sessions'] == 1
    with open_warehouse(wh_parallel) as wh:
        assert _reference_presence_rows(wh) == wh.execute(
            'SELECT * FROM fact_session_presence ORDER BY session_key, actor_key'
        ).fetchall()
    conn.close()


def test_parallel_presence_workers_match_reference_sql_over_70_sessions(tmp_path: Path):
    from bilibili_live_monitor.warehouse import _resolve_danmaku_crc32_and_presence

    wh_path = tmp_path / 'wh70.sqlite3'
    face_a = 'e' * 40
    with open_warehouse(wh_path) as wh:
        with wh:
            wh.execute(
                'INSERT INTO dim_users (uid, uid_md5, uid_crc32, latest_uname, first_char, '
                'max_wealth_level, first_seen_ts, last_seen_ts) VALUES (?, ?, ?, ?, ?, ?, ?, ?)',
                (301, uid_md5(301), uid_crc32(301), '甲甲', '甲', 18, 100.0, 200.0),
            )
            wh.execute(
                'INSERT INTO dim_user_faces (face_sha1, uid, first_seen_ts, last_seen_ts) VALUES (?, ?, ?, ?)',
                (face_a, 301, 100.0, 200.0),
            )
            for idx in range(70):
                skey = f'sess_{idx:03d}'
                wh.execute(
                    'INSERT INTO dim_sessions (session_key, room_id, source_instance, source_db_path, '
                    'start_ts, cutoff_ts, extractor_version, ingested_at_utc) VALUES (?, ?, ?, ?, ?, ?, ?, ?)',
                    (skey, '8001', 'anon', '/tmp/s.db', 100.0 + idx, 200.0 + idx, 3, '2030-01-01T00:00:00+00:00'),
                )
                wh.executemany(
                    'INSERT INTO fact_events (session_key, event_seq, room_id, event_ts, time_source, kind, '
                    'is_mystery, raw_uid, clue_first_char, clue_md5, clue_face_sha1, clue_crc32, '
                    'wealth_level, guard_level, medal_ruid, medal_level, paid_milli_yuan, output_milli_yuan) '
                    'VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)',
                    [
                        (skey, 1, '8001', 110.0 + idx, 't', 'gift', 0, None, '甲', uid_md5(301), None, None,
                         18, 2, 900, 31, 15000, 20000),
                        (skey, 2, '8001', 120.0 + idx, 't', 'danmaku', 0, None, '甲', None, face_a, uid_crc32(301),
                         None, None, None, None, 0, 0),
                    ],
                )
        res = _resolve_danmaku_crc32_and_presence(wh, warehouse_path=wh_path, force_full=True, workers=4)
        assert res['rebuilt_presence_sessions'] == 70
        assert res['presence_rows'] == 70
        assert _reference_presence_rows(wh) == wh.execute(
            'SELECT * FROM fact_session_presence ORDER BY session_key, actor_key'
        ).fetchall()


def test_empty_new_session_does_not_wipe_existing_presence(tmp_path: Path):
    src_db = tmp_path / 'src.sqlite3'
    sessions_dir = tmp_path / 'sessions'
    wh_path = tmp_path / 'wh.sqlite3'
    conn = _create_source_db(src_db)

    _create_completed_session(sessions_dir, 'sess_old', src_db, '6001', 0, 120)
    conn.execute(
        'INSERT INTO raw_events (room_id, received_utc, command, data) VALUES (?, ?, ?, ?)',
        ('6001', _iso(20), 'ENTRY_EFFECT', json.dumps({'data': {'uid': 501, 'uname': '老客', 'target_id': 9100}})),
    )
    conn.commit()
    sync_warehouse(wh_path, sources=[('s', src_db)], session_roots=[sessions_dir], workers=1)

    # Add a brand-new EMPTY session (0 events) — must NOT trigger full wipe of sess_old
    _create_completed_session(sessions_dir, 'sess_empty', src_db, '6001', 300, 420)
    res = sync_warehouse(wh_path, sources=[('s', src_db)], session_roots=[sessions_dir], workers=1)
    assert res['resolution']['presence_rows'] == 1
    with open_warehouse(wh_path) as wh:
        assert wh.execute(
            "SELECT session_key, actor_key FROM fact_session_presence"
        ).fetchall() == [('sess_old', 'uid:501')]
    conn.close()


def test_interrupted_sync_recovers_stale_first_char_rename_via_dirty_marker(tmp_path: Path, monkeypatch):
    import bilibili_live_monitor.warehouse as wh_mod

    src_db = tmp_path / 'src.sqlite3'
    sessions_dir = tmp_path / 'sessions'
    wh_path = tmp_path / 'wh.sqlite3'
    conn = _create_source_db(src_db)

    _create_completed_session(sessions_dir, 'sess_dm', src_db, '6002', 0, 120)
    # Initial user 601 named '甲一' + masked danmaku from '甲***' with uid_crc32(601)
    conn.execute(
        'INSERT INTO raw_events (room_id, received_utc, command, data) VALUES (?, ?, ?, ?)',
        (
            '6002', _iso(10), 'ENTRY_EFFECT',
            json.dumps({
                'data': {
                    'uid': 601, 'target_id': 9200,
                    'uinfo': {'uid': 601, 'base': {'name': '甲一', 'is_mystery': False}},
                },
            }),
        ),
    )
    conn.execute(
        'INSERT INTO raw_events (room_id, received_utc, command, data) VALUES (?, ?, ?, ?)',
        (
            '6002', _iso(30), 'DANMU_MSG',
            json.dumps({
                'info': [
                    [0, 1, 25, 0, (BASE_TS + 30) * 1000, 0, 0, uid_crc32(601)],
                    'hello',
                    [0, '甲***'],
                ],
            }),
        ),
    )
    conn.commit()
    sync_warehouse(wh_path, sources=[('s', src_db)], session_roots=[sessions_dir], workers=1)
    with open_warehouse(wh_path) as wh:
        assert wh.execute(
            "SELECT resolved_crc32_uid FROM fact_events WHERE session_key='sess_dm' AND kind='danmaku'"
        ).fetchone() == (601,)

    # User 601 renames to '乙一' (first_char changes '甲' -> '乙'), and sync crashes right before resolution!
    conn.execute(
        'INSERT INTO raw_events (room_id, received_utc, command, data) VALUES (?, ?, ?, ?)',
        (
            '6002', _iso(500), 'ENTRY_EFFECT',
            json.dumps({
                'data': {
                    'uid': 601, 'target_id': 9200,
                    'uinfo': {'uid': 601, 'base': {'name': '乙一', 'is_mystery': False}},
                },
            }),
        ),
    )
    conn.commit()

    def crash_resolve(*_args, **_kwargs):
        raise RuntimeError('simulated crash after cursor commit')

    with monkeypatch.context() as m:
        m.setattr(wh_mod, '_resolve_danmaku_crc32_and_presence', crash_resolve)
        try:
            sync_warehouse(wh_path, sources=[('s', src_db)], session_roots=[sessions_dir], workers=1)
        except RuntimeError:
            pass

    # Cursor already advanced, but resolution_dirty marker must remain set and force repair on retry!
    with open_warehouse(wh_path) as wh:
        assert wh.execute("SELECT value FROM meta_sync_state WHERE key='resolution_dirty'").fetchone() == ('1',)

    sync_warehouse(wh_path, sources=[('s', src_db)], session_roots=[sessions_dir], workers=1)
    with open_warehouse(wh_path) as wh:
        assert wh.execute("SELECT value FROM meta_sync_state WHERE key='resolution_dirty'").fetchone() is None
        assert wh.execute(
            "SELECT resolved_crc32_uid FROM fact_events WHERE session_key='sess_dm' AND kind='danmaku'"
        ).fetchone() == (None,)
        assert _reference_presence_rows(wh) == wh.execute(
            'SELECT * FROM fact_session_presence ORDER BY session_key, actor_key'
        ).fetchall()
    conn.close()


def test_duplicate_workflow_key_preserves_first_wins_in_parallel_mode(tmp_path: Path):
    src_db = tmp_path / 'src.sqlite3'
    sessions_dir = tmp_path / 'sessions'
    wh_serial = tmp_path / 'wh_s.sqlite3'
    wh_parallel = tmp_path / 'wh_p.sqlite3'
    conn = _create_source_db(src_db)

    # Create 4 normal sessions + 2 directories sharing workflow_key='dup_key'
    for i in range(4):
        _create_completed_session(sessions_dir, f'a_sess_{i}', src_db, '6003', i * 200, i * 200 + 60)
        conn.execute(
            'INSERT INTO raw_events (room_id, received_utc, command, data) VALUES (?, ?, ?, ?)',
            ('6003', _iso(i * 200 + 10), 'ENTRY_EFFECT', json.dumps({'data': {'uid': 700 + i, 'uname': f'客{i}', 'target_id': 9300}})),
        )
    for dname, label, off in (('b_dup_first', '先来房', 1000), ('c_dup_second', '后来房', 1200)):
        sdir = _create_completed_session(sessions_dir, dname, src_db, '6003', off, off + 60, label=label)
        cfg = json.loads((sdir / 'config.json').read_text())
        cfg['workflow_key'] = 'dup_key'
        (sdir / 'config.json').write_text(json.dumps(cfg), encoding='utf-8')
        conn.execute(
            'INSERT INTO raw_events (room_id, received_utc, command, data) VALUES (?, ?, ?, ?)',
            ('6003', _iso(off + 10), 'ENTRY_EFFECT', json.dumps({'data': {'uid': 750 if off == 1000 else 751, 'uname': label, 'target_id': 9300}})),
        )
    conn.commit()

    sync_warehouse(wh_serial, sources=[('s', src_db)], session_roots=[sessions_dir], workers=1)
    sync_warehouse(wh_parallel, sources=[('s', src_db)], session_roots=[sessions_dir], workers=4)
    assert _dump_all_tables(wh_serial) == _dump_all_tables(wh_parallel)
    with open_warehouse(wh_parallel) as wh:
        assert wh.execute("SELECT raw_uid FROM fact_events WHERE session_key='dup_key'").fetchall() == [(750,)]
    conn.close()


def test_room_alias_merge_marks_resolution_dirty_atomically(tmp_path: Path, monkeypatch):
    import bilibili_live_monitor.warehouse as wh_mod

    wh_path = tmp_path / 'wh_merge.sqlite3'
    reg_path = tmp_path / 'registry.json'
    with open_warehouse(wh_path) as wh:
        with wh:
            wh.executemany(
                'INSERT INTO dim_rooms (room_id, anchor_uid, room_label, first_seen_ts, last_seen_ts) '
                'VALUES (?, ?, ?, ?, ?)',
                [
                    ('111', 9900, '短号房', 100.0, 200.0),
                    ('111000', 9900, '长号房', 100.0, 200.0),
                ],
            )
            wh.executemany(
                'INSERT INTO dim_sessions (session_key, room_id, source_instance, source_db_path, '
                'start_ts, cutoff_ts, extractor_version, ingested_at_utc) VALUES (?, ?, ?, ?, ?, ?, ?, ?)',
                [
                    ('s_short', '111', 'anon', '/tmp/s.db', 100.0, 200.0, 3, '2030-01-01T00:00:00+00:00'),
                    ('s_long', '111000', 'anon', '/tmp/s.db', 300.0, 400.0, 3, '2030-01-01T00:00:00+00:00'),
                ],
            )
            wh.executemany(
                'INSERT INTO fact_events (session_key, event_seq, room_id, event_ts, time_source, kind, '
                'is_mystery, raw_uid, raw_uname) VALUES (?, ?, ?, ?, ?, ?, 0, ?, ?)',
                [
                    ('s_short', 1, '111', 110.0, 't', 'entry', 801, '客一'),
                    ('s_long', 1, '111000', 310.0, 't', 'entry', 802, '客二'),
                ],
            )

    reg_path.write_text(json.dumps({'rooms': {'111000': {'short_room_id': '111', 'anchor_uid': 9900}}}), encoding='utf-8')

    def crash_resolve(*_args, **_kwargs):
        raise RuntimeError('simulated crash right after room merge')

    with monkeypatch.context() as m:
        m.setattr(wh_mod, '_resolve_danmaku_crc32_and_presence', crash_resolve)
        try:
            sync_warehouse(wh_path, sources=[], room_registries=[reg_path], workers=1)
        except RuntimeError:
            pass

    # Marker must already be persisted atomically with the room merge
    with open_warehouse(wh_path) as wh:
        assert wh.execute("SELECT value FROM meta_sync_state WHERE key='resolution_dirty'").fetchone() == ('1',)

    # Retry repairs presence and clears marker
    res = sync_warehouse(wh_path, sources=[], room_registries=[reg_path], workers=1)
    assert res['resolution']['presence_rows'] == 2
    with open_warehouse(wh_path) as wh:
        assert wh.execute("SELECT value FROM meta_sync_state WHERE key='resolution_dirty'").fetchone() is None
        assert _reference_presence_rows(wh) == wh.execute(
            'SELECT * FROM fact_session_presence ORDER BY session_key, actor_key'
        ).fetchall()


def test_crc32_danmaku_update_uses_room_crc32_index(tmp_path: Path):
    wh_path = tmp_path / 'wh_idx.sqlite3'
    with open_warehouse(wh_path) as wh:
        plan = wh.execute(
            """
            EXPLAIN QUERY PLAN
            UPDATE fact_events
            SET resolved_crc32_uid = ?, crc32_status = ?
            WHERE room_id = ? AND clue_crc32 = ? AND session_key = ?
              AND kind = 'danmaku' AND is_mystery = 0
              AND raw_uid IS NULL AND clue_first_char IS ?
            """,
            (1, 'resolved', '100', 'abcd1234', 's1', '甲'),
        ).fetchall()
    assert any('idx_events_crc32' in str(row[3]) for row in plan), plan

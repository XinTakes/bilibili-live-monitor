import json
import sqlite3
from datetime import datetime, timezone

import pytest

from bilibili_live_monitor import warehouse_backfill
from bilibili_live_monitor.warehouse_backfill import (
    _load_blind_box_assignments,
    overlay_session_gift_identities,
)
from bilibili_live_monitor.warehouse_protocol import extract_session_events

START = 1_800_000_000


def _row(seq, offset, command, data):
    return seq, datetime.fromtimestamp(START + offset, timezone.utc).isoformat(), command, {'data': data}


def _rank(seq, offset, score, *, other=30):
    return _row(seq, offset, 'ONLINE_RANK_V3', {'online_list': [
        {'uid': 42, 'uname': '灰头', 'score': str(score)},
        {'uid': 43, 'uname': '灰尾', 'score': str(other)},
    ]})


def _gift(seq, offset, price, *, uid=0, tid=None):
    return _row(seq, offset, 'SEND_GIFT', {
        'uid': uid, 'uname': '灰***', 'giftName': '测试结果', 'num': 1,
        'coin_type': 'gold', 'price': price, 'total_coin': price,
        'tid': tid or f'test-{seq}', 'timestamp': START + offset,
        'blind_gift': {'original_gift_name': '测试盲盒', 'original_gift_price': 15000},
    })


def _extract(rows, cutoff=60):
    return [e for e in extract_session_events('1', START, START + cutoff, rows) if e['kind'] == 'gift']


def test_split_rank_updates_match_face_value_without_changing_paid_cost():
    gifts = _extract([
        _rank(1, 1, 100), _gift(2, 10, 40000), _rank(3, 11, 500),
        _gift(4, 13, 9000), _rank(5, 16, 590),
    ])
    assert [(g['inferred_uid'], g['inference_method']) for g in gifts] == [(42, 'blind_box_rank_window')] * 2
    assert [(g['paid_milli_yuan'], g['output_milli_yuan']) for g in gifts] == [(15000, 40000), (15000, 9000)]


@pytest.mark.parametrize('first_score,expected', [(20, 42), (21, None)])
def test_first_blind_box_can_put_the_buyer_on_the_board(first_score, expected):
    before = _rank(1, 1, 0)
    before[3]['data']['online_list'].pop(0)
    gifts = _extract([
        before, _rank(3, 9.999, first_score), _gift(2, 10, 2000),
        _gift(4, 20, 9000), _rank(5, 62, 110),
    ], cutoff=90)
    assert [g['inferred_uid'] for g in gifts] == [expected, expected]
    assert [g['inference_method'] for g in gifts] == [
        'blind_box_first_rank_window' if expected else None,
    ] * 2


def test_first_visible_score_alone_does_not_attribute_a_gift():
    before = _rank(1, 1, 0)
    before[3]['data']['online_list'].pop(0)
    gift, = _extract([before, _gift(2, 10, 2000), _rank(3, 11, 20), _rank(4, 12, 20)])
    assert gift['inferred_uid'] is None


@pytest.mark.parametrize('difference,seen_before,expected', [(90, False, 42), (91, False, None), (90, True, None)])
def test_entry_with_an_independently_explained_competitor(difference, seen_before, expected):
    early = _rank(1, 1, 20)
    before = _rank(3, 10, 0)
    before[3]['data']['online_list'].pop(0)
    competing = _gift(2, 9.999, 9000)
    competing[3]['data']['uname'] = '-***'
    entry = _rank(4, 22.999, 20, other=30 + difference)
    tail = _rank(7, 80, 110, other=30 + difference)
    for frame in (early, before, entry, tail):
        frame[3]['data']['online_list'][-1]['uname'] = '-另一位'
    gifts = _extract(([early] if seen_before else []) + [
        competing, before, entry, _gift(5, 23, 2000), _gift(6, 38, 9000), tail,
    ], cutoff=90)
    assert [g['inferred_uid'] for g in gifts] == [None, expected, expected]


@pytest.mark.parametrize('after,other,cutoff', [(250, 30, 60), (500, 430, 60), (500, 30, 10), (500, 31, 60)])
def test_blind_box_rejects_wrong_amount_ambiguity_and_out_of_session_frames(after, other, cutoff):
    gift, = _extract([_rank(1, 1, 100), _gift(2, 10, 40000), _rank(3, 12, after, other=other)], cutoff)
    assert gift['inferred_uid'] is None


def test_native_identity_is_preserved_and_blocks_contaminated_window():
    gifts = _extract([
        _rank(1, 1, 100), _gift(2, 10, 40000), _gift(3, 11, 40000, uid=42), _rank(4, 12, 500),
    ])
    assert gifts[0]['inferred_uid'] is None
    assert gifts[1]['raw_uid'] == 42


def test_competing_score_before_competitor_drops_off_board_blocks_attribution():
    tail = _rank(5, 22, 590)
    tail[3]['data']['online_list'].pop()
    gifts = _extract([
        _rank(1, 1, 100), _gift(2, 10, 9000), _rank(3, 15, 100, other=120),
        _gift(4, 20, 40000), tail,
    ])
    assert all(g['inferred_uid'] is None for g in gifts)


def test_duplicate_transaction_does_not_create_an_inferred_gift():
    gifts = _extract([
        _rank(1, 1, 100), _gift(2, 10, 40000, tid='repeat'),
        _gift(3, 11, 40000, tid='repeat'), _rank(4, 12, 500),
    ])
    assert len(gifts) == 1
    assert gifts[0]['inferred_uid'] is None


@pytest.mark.parametrize('case', ['preexisting_jump', 'reset', 'bad_packet', 'unknown_face', 'missing_box_name', 'early_total'])
def test_unclean_window_is_not_assigned(case):
    gift = _gift(4, 20, 40000)
    rows = [_rank(1, 1, 100)]
    after = 500
    if case == 'preexisting_jump':
        rows.append(_rank(2, 19.5, 500))
    elif case == 'reset':
        rows.append(_rank(2, 19.5, 0))
    elif case == 'bad_packet':
        rows.append(_row(2, 19.5, 'SEND_GIFT_V2', {'pb': 'bad'}))
    elif case == 'unknown_face':
        other = _gift(2, 19, 9000)
        other[3]['data']['uname'] = '花***'
        del other[3]['data']['price']
        rows.append(other)
    elif case == 'early_total':
        rows.extend([_gift(2, 10, 9000), _rank(3, 15, 590)])
        after = 590
    else:
        del gift[3]['data']['blind_gift']['original_gift_name']
        after = 250
    rows.extend([gift, _rank(5, 21, after)])
    assert all(g['inferred_uid'] is None for g in _extract(rows))


def test_page_overlay_loads_same_assignment_from_warehouse(tmp_path):
    source_db, warehouse = tmp_path / 'source.db', tmp_path / 'warehouse.db'
    _, at, cmd, packet = _gift(2, 20, 40000)
    with sqlite3.connect(source_db) as db:
        db.execute('CREATE TABLE raw_events(id, room_id, received_utc, command, data)')
        db.execute('INSERT INTO raw_events VALUES (2, ?, ?, ?, ?)', ('1', at, cmd, json.dumps(packet)))
    with sqlite3.connect(warehouse) as db:
        db.execute('CREATE TABLE dim_sessions(session_key, source_db_path, start_ts, cutoff_ts)')
        db.execute('CREATE TABLE v_resolved_events(session_key, source_ref, resolved_uid, resolution_basis)')
        db.execute('INSERT INTO dim_sessions VALUES (?, ?, ?, ?)', ('s1', str(source_db.resolve()), START, START + 60))
        db.execute("INSERT INTO v_resolved_events VALUES ('s1', 'raw:2:0', 42, 'blind_box_rank_window')")
        db.execute('CREATE TABLE fact_events(session_key, inferred_uid, inference_method)')
        db.execute("INSERT INTO fact_events VALUES ('s1', 42, 'blind_box_rank_window')")
    config = {'workflow_key': 's1', 'database': str(source_db), 'room_id': '1',
              'start_utc': datetime.fromtimestamp(START, timezone.utc).isoformat()}
    assert _load_blind_box_assignments(warehouse, config, START + 25) is None
    identities = _load_blind_box_assignments(warehouse, config, START + 60)
    assert identities == {('test-2', 0): 42}
    item = {'author': '灰***', 'gift': {'event_id': 'test-2', 'event_type': 'SEND_GIFT'}}
    source = {'raw': [(at, cmd, packet)], 'items': [('gift', at, item)]}
    result, _ = overlay_session_gift_identities(source, {42: '灰头'}, {}, {}, identities)
    assert result['items'][0][2]['sender_uid'] == '42'
    assert 'sender_uid' not in item


def test_sessions_without_candidates_skip_the_global_identity_view(tmp_path):
    source_db, warehouse = tmp_path / 'source.db', tmp_path / 'warehouse.db'
    sqlite3.connect(source_db).close()
    # 故意不建 v_resolved_events：没有归属候选时不得查询这个需要全局聚合的视图。
    with sqlite3.connect(warehouse) as db:
        db.execute('CREATE TABLE dim_sessions(session_key, source_db_path, start_ts, cutoff_ts)')
        db.execute('CREATE TABLE fact_events(session_key, inferred_uid, inference_method)')
        db.execute('INSERT INTO dim_sessions VALUES (?, ?, ?, ?)', ('s1', str(source_db.resolve()), START, START + 60))
        db.execute("INSERT INTO fact_events VALUES ('s1', NULL, 'blind_box_rank_window')")
    config = {'workflow_key': 's1', 'database': str(source_db), 'room_id': '1',
              'start_utc': datetime.fromtimestamp(START, timezone.utc).isoformat()}
    assert _load_blind_box_assignments(warehouse, config, START + 60) == {}


def test_page_overlay_does_not_name_first_rank_guesses(monkeypatch):
    _, at, cmd, packet = _gift(2, 20, 40000)
    item = {'author': '灰***', 'gift': {'event_id': 'test-2', 'event_type': 'SEND_GIFT'}}
    source = {'raw': [(at, cmd, packet)], 'items': [('gift', at, item)]}
    extract = warehouse_backfill.extract_raw_gift_clues

    def clues(*args, **kwargs):
        result = extract(*args, **kwargs)
        result['all_gifts'][0].update(inferred_uid=42, inference_method='blind_box_first_rank_window')
        return result

    monkeypatch.setattr(warehouse_backfill, 'extract_raw_gift_clues', clues)
    result, _ = overlay_session_gift_identities(source, {42: '灰头'}, {}, {})
    gift = result['items'][0][2]
    assert gift['author'] == '灰***'
    assert 'sender_uid' not in gift


def _blind_gift_with_medal(
    seq, offset, price, *, uname='灰***', tid=None, event_offset=None,
    medal_ruid=1001, medal_level=32, guard_level=2,
    worn_ruid=0, worn_level=0, worn_guard=0,
):
    ev_ts = START + (offset if event_offset is None else event_offset)
    data = {
        'uid': 0, 'uname': uname, 'giftName': '测试结果', 'num': 1,
        'coin_type': 'gold', 'price': price, 'total_coin': price,
        'tid': tid or f'test-{seq}', 'timestamp': ev_ts,
        'guard_level': guard_level,
        'blind_gift': {'original_gift_name': '测试盲盒', 'original_gift_price': 15000},
    }
    if medal_ruid:
        data['sender_uinfo'] = {
            'uid': 0,
            'base': {'name': uname, 'is_mystery': False},
            'medal': {'ruid': medal_ruid, 'name': '测试牌', 'level': medal_level, 'guard_level': guard_level},
        }
    if worn_ruid:
        data['medal_info'] = {
            'target_id': worn_ruid, 'medal_name': '外房牌',
            'medal_level': worn_level, 'guard_level': worn_guard,
        }
    return _row(seq, offset, 'SEND_GIFT', data)


def test_mid_burst_arrival_jitter_resolves_without_breaking_early_total():
    # 服务端在 offset=10.0 处理盲盒，榜单帧 10.3 到达已记入 400 分，但盲盒包 10.6 才收到
    g1 = _blind_gift_with_medal(2, 10.6, 40000, event_offset=10.0, guard_level=0, medal_ruid=0, medal_level=0)
    g2 = _blind_gift_with_medal(4, 15.0, 9000, event_offset=14.8, guard_level=0, medal_ruid=0, medal_level=0)
    gifts = _extract([
        _rank(1, 1, 100), _rank(3, 10.3, 500), g1, g2, _rank(5, 18, 590),
    ])
    assert [(g['inferred_uid'], g['inference_method']) for g in gifts] == [(42, 'blind_box_rank_window')] * 2


def test_long_burst_and_quiet_pre_window_resolve_on_exact_closure():
    rows = [
        _rank(1, 1, 100),
        _gift(2, 85, 10000),
        _gift(3, 120, 10000),
        _gift(4, 155, 10000),
        _gift(5, 190, 10000),
        _gift(6, 225, 10000),
        _gift(7, 260, 10000),
        _gift(8, 295, 10000),
        _rank(9, 340, 800),
    ]
    gifts = _extract(rows, cutoff=400)
    assert len(gifts) == 7
    assert all(g['inferred_uid'] == 42 and g['inference_method'] == 'blind_box_rank_window' for g in gifts)


@pytest.mark.parametrize('blocker', [None, 'same_uid_guard', 'same_mask_sc', 'mystery_gift'])
def test_unrelated_paid_events_and_diff_mask_competitors_do_not_block(blocker):
    before = _row(1, 1, 'ONLINE_RANK_V3', {'online_list': [
        {'uid': 42, 'uname': '灰头', 'score': '100'},
        {'uid': 99, 'uname': '花卷', 'score': '50'},
    ]})
    after = _row(9, 25, 'ONLINE_RANK_V3', {'online_list': [
        {'uid': 42, 'uname': '灰头', 'score': '500'},
        {'uid': 99, 'uname': '花卷', 'score': '1050'},
    ]})
    unrelated_guard = _row(2, 8, 'GUARD_BUY', {'uid': 99, 'username': '花卷', 'guard_level': 3, 'price': 198000})
    unrelated_sc = _row(3, 9, 'SUPER_CHAT_MESSAGE', {
        'uid': 98, 'price': 30, 'message': 'hi', 'user_info': {'uname': '蓝鲸'},
    })
    dash_comp = _row(4, 11, 'SEND_GIFT', {
        'uid': 0, 'uname': '-***', 'giftName': '普通礼', 'num': 1,
        'coin_type': 'gold', 'price': 90000, 'total_coin': 90000,
        'tid': 'dash-4', 'timestamp': START + 11,
    })
    silver_comp = _row(5, 12, 'SEND_GIFT', {
        'uid': 0, 'uname': '灰***', 'giftName': '银瓜子', 'num': 1,
        'coin_type': 'silver', 'price': 100, 'total_coin': 100,
        'tid': 'silver-5', 'timestamp': START + 12,
    })
    rows = [before, unrelated_guard, unrelated_sc, dash_comp, silver_comp, _gift(6, 15, 40000)]
    if blocker == 'same_uid_guard':
        rows.append(_row(7, 16, 'GUARD_BUY', {'uid': 42, 'username': '灰头', 'guard_level': 3, 'price': 198000}))
    elif blocker == 'same_mask_sc':
        rows.append(_row(7, 16, 'SUPER_CHAT_MESSAGE', {
            'uid': 43, 'price': 30, 'message': 'hi', 'user_info': {'uname': '灰尾'},
        }))
    elif blocker == 'mystery_gift':
        rows.append(_row(7, 16, 'SEND_GIFT', {
            'uid': 0, 'uname': '神秘人', 'is_mystery': True, 'giftName': '普通礼', 'num': 1,
            'coin_type': 'gold', 'price': 1000, 'total_coin': 1000,
            'tid': 'mys-7', 'timestamp': START + 16,
        }))
    rows.append(after)
    gifts = [g for g in _extract(rows) if g['blind_orig_name'] == '测试盲盒']
    assert len(gifts) == 1
    if blocker is None:
        assert gifts[0]['inferred_uid'] == 42
        assert gifts[0]['inference_method'] == 'blind_box_rank_window'
    else:
        assert gifts[0]['inferred_uid'] is None


@pytest.mark.parametrize('case,expected', [
    ('exact_sum', 42),
    ('wrong_sum', None),
    ('boundary_gift', None),
    ('known_blind_box', None),
])
def test_same_uid_known_non_blind_gold_gift_deducted_cleanly(case, expected):
    from bilibili_live_monitor.warehouse_protocol import uid_md5

    own_offset = 0.6 if case == 'boundary_gift' else 12
    own_data = {
        'uid': 0, 'uname': '灰***', 'giftName': '人气票', 'num': 1,
        'coin_type': 'gold', 'price': 2000, 'total_coin': 2000,
        'batch_combo_id': f'batch:gift:combo_id:{uid_md5(42)}:1:1',
        'tid': 'own-3', 'timestamp': START + own_offset,
    }
    if case == 'known_blind_box':
        own_data['blind_gift'] = {'original_gift_name': '测试盲盒', 'original_gift_price': 15000}
    after_score = 500 if case == 'wrong_sum' else 520
    rows = [
        _rank(1, 1, 100),
        _gift(2, 10, 40000),
        _row(3, own_offset, 'SEND_GIFT', own_data),
        _rank(4, 18, after_score),
    ]
    gifts = [g for g in _extract(rows) if g['source_ref'] == 'raw:2:0']
    assert len(gifts) == 1
    assert gifts[0]['inferred_uid'] == expected
    if expected is not None:
        assert gifts[0]['inference_method'] == 'blind_box_rank_window'


def _full_board(seq, offset, entries):
    return _row(seq, offset, 'ONLINE_RANK_V3', {
        'online_list': [{'uid': u, 'uname': n, 'score': str(s)} for u, n, s in entries],
    })


def _entry_with_badge(seq, offset, uid, uname, *, ruid=1001, level=32, guard=2):
    return _row(seq, offset, 'ENTRY_EFFECT', {
        'uid': uid, 'uname': uname, 'privilege_type': guard,
        'uinfo': {
            'uid': uid,
            'base': {'name': uname, 'is_mystery': False},
            'medal': {'ruid': ruid, 'name': '测试牌', 'level': level, 'guard_level': guard},
        },
    })


def test_badge_anchor_resolves_unique_admiral_newcomer_with_rank_corroboration():
    base_board = [(10 + i, f'路人{i}', 300 + i * 10) for i in range(7)]
    after_board = [(42, '灰头', 450)] + base_board[:6]
    rows = [
        _entry_with_badge(1, 0.5, 42, '灰头', ruid=1001, level=32, guard=2),
        _full_board(2, 1, base_board),
        _blind_gift_with_medal(3, 10, 40000, medal_ruid=1001, medal_level=32, guard_level=2),
        _full_board(4, 15, after_board),
    ]
    gifts = _extract(rows)
    assert len(gifts) == 1
    assert gifts[0]['inferred_uid'] == 42
    assert gifts[0]['inference_method'] == 'blind_box_rank_medal'


@pytest.mark.parametrize('case', [
    'same_mask_badge_collision',
    'captain_only',
    'insufficient_gain',
    'own_other_gift_explains_gain',
    'passive_float_in',
    'other_same_mask_big_gain',
    'own_guard_buy_in_window',
])
def test_badge_anchor_rejects_ambiguous_or_uncorroborated_cases(case):
    from bilibili_live_monitor.warehouse_protocol import uid_md5

    base_board = [(10 + i, f'路人{i}', 300 + i * 10) for i in range(7)]
    guard_lv = 3 if case == 'captain_only' else 2
    after_score = 350 if case == 'insufficient_gain' else 450
    if case == 'passive_float_in':
        base_board = [(10 + i, f'路人{i}', 500 + i * 10) for i in range(7)]
        after_score = 450
    after_board = [(42, '灰头', after_score)] + base_board[:6]
    if case == 'other_same_mask_big_gain':
        after_board[-1] = (43, '灰尾', 420)
    rows = [
        _entry_with_badge(1, 0.5, 42, '灰头', ruid=1001, level=32, guard=guard_lv),
        _full_board(2, 1, base_board),
        _blind_gift_with_medal(3, 10, 40000, medal_ruid=1001, medal_level=32, guard_level=guard_lv),
    ]
    if case == 'same_mask_badge_collision':
        rows.append(_entry_with_badge(4, 2, 43, '灰尾', ruid=1001, level=38, guard=2))
    elif case == 'other_same_mask_big_gain':
        rows.append(_entry_with_badge(4, 2, 43, '灰尾', ruid=2002, level=20, guard=3))
    elif case == 'own_other_gift_explains_gain':
        rows.append(_row(4, 11, 'SEND_GIFT', {
            'uid': 0, 'uname': '灰***', 'giftName': '普通大礼', 'num': 1,
            'coin_type': 'gold', 'price': 40000, 'total_coin': 40000,
            'batch_combo_id': f'batch:gift:combo_id:{uid_md5(42)}:1:1',
            'tid': 'own-4', 'timestamp': START + 11,
        }))
    elif case == 'own_guard_buy_in_window':
        rows.append(_row(4, 11, 'GUARD_BUY', {'uid': 42, 'username': '灰头', 'guard_level': 3, 'price': 198000}))
    rows.append(_full_board(5, 15, after_board))
    gifts = [g for g in _extract(rows) if g['source_ref'] == 'raw:3:0']
    assert len(gifts) == 1
    assert gifts[0]['inferred_uid'] is None


def test_page_overlay_loads_rank_medal_assignment_from_warehouse(tmp_path):
    source_db, warehouse = tmp_path / 'source.db', tmp_path / 'warehouse.db'
    _, at, cmd, packet = _gift(2, 20, 40000)
    with sqlite3.connect(source_db) as db:
        db.execute('CREATE TABLE raw_events(id, room_id, received_utc, command, data)')
        db.execute('INSERT INTO raw_events VALUES (2, ?, ?, ?, ?)', ('1', at, cmd, json.dumps(packet)))
    with sqlite3.connect(warehouse) as db:
        db.execute('CREATE TABLE dim_sessions(session_key, source_db_path, start_ts, cutoff_ts)')
        db.execute('CREATE TABLE v_resolved_events(session_key, source_ref, resolved_uid, resolution_basis)')
        db.execute('INSERT INTO dim_sessions VALUES (?, ?, ?, ?)', ('s1', str(source_db.resolve()), START, START + 60))
        db.execute("INSERT INTO v_resolved_events VALUES ('s1', 'raw:2:0', 42, 'blind_box_rank_medal')")
        db.execute('CREATE TABLE fact_events(session_key, inferred_uid, inference_method)')
        db.execute("INSERT INTO fact_events VALUES ('s1', 42, 'blind_box_rank_medal')")
    config = {'workflow_key': 's1', 'database': str(source_db), 'room_id': '1',
              'start_utc': datetime.fromtimestamp(START, timezone.utc).isoformat()}
    assert _load_blind_box_assignments(warehouse, config, START + 60) == {('test-2', 0): 42}


def test_first_rank_guess_upgrades_to_rank_medal_when_unique_admiral_matches():
    before = _rank(1, 1, 0)
    before[3]['data']['online_list'].pop(0)
    gifts = _extract([
        _entry_with_badge(0, 0.5, 42, '灰头', ruid=1001, level=32, guard=2),
        before,
        _rank(3, 9.999, 20),
        _blind_gift_with_medal(2, 10, 2000, medal_ruid=1001, medal_level=32, guard_level=2),
        _blind_gift_with_medal(4, 20, 9000, medal_ruid=1001, medal_level=32, guard_level=2),
        _rank(5, 62, 110),
    ], cutoff=90)
    assert [(g['inferred_uid'], g['inference_method']) for g in gifts] == [(42, 'blind_box_rank_medal')] * 2


@pytest.mark.parametrize('worn_lv,expected', [(36, 42), (34, None)])
def test_badge_anchor_worn_external_admiral_threshold(worn_lv, expected):
    base_board = [(10 + i, f'路人{i}', 300 + i * 10) for i in range(7)]
    after_board = [(42, '灰头', 450)] + base_board[:6]
    rows = [
        _entry_with_badge(1, 0.5, 42, '灰头', ruid=2002, level=worn_lv, guard=2),
        _full_board(2, 1, base_board),
        _blind_gift_with_medal(
            3, 10, 40000, medal_ruid=0, medal_level=0, guard_level=0,
            worn_ruid=2002, worn_level=worn_lv, worn_guard=2,
        ),
        _full_board(4, 15, after_board),
    ]
    gifts = [e for e in extract_session_events('1', START, START + 60, rows, anchor_uid=1001) if e['kind'] == 'gift']
    assert len(gifts) == 1
    assert gifts[0]['inferred_uid'] == expected
    if expected is not None:
        assert gifts[0]['inference_method'] == 'blind_box_rank_medal'


def test_badge_anchor_rejects_external_medal_as_room_badge_when_anchor_uid_known():
    base_board = [(10 + i, f'路人{i}', 300 + i * 10) for i in range(7)]
    after_board = [(42, '灰头', 450)] + base_board[:6]
    rows = [
        _entry_with_badge(1, 0.5, 42, '灰头', ruid=2002, level=32, guard=2),
        _full_board(2, 1, base_board),
        _blind_gift_with_medal(3, 10, 40000, medal_ruid=2002, medal_level=32, guard_level=2),
        _full_board(4, 15, after_board),
    ]
    gifts = [e for e in extract_session_events('1', START, START + 60, rows, anchor_uid=1001) if e['kind'] == 'gift']
    assert gifts[0]['inferred_uid'] is None


@pytest.mark.parametrize('case', [
    'lv29_collision',
    'anon_non_blind_same_mask',
    'missing_baseline_frame',
    'uid_base_positive_float_in',
    'mixed_group_medal_levels',
])
def test_badge_anchor_hardened_guards(case):
    base_board = [(10 + i, f'路人{i}', 300 + i * 10) for i in range(7)]
    after_board = [(42, '灰头', 450)] + base_board[:6]
    rows = [_entry_with_badge(1, 0.5, 42, '灰头', ruid=1001, level=31, guard=2)]
    if case == 'uid_base_positive_float_in':
        early_board = [(42, '灰头', 40)] + [(10 + i, f'路人{i}', 50 + i * 10) for i in range(6)]
        base_board = [(10 + i, f'路人{i}', 500 + i * 10) for i in range(7)]
        after_board = [(42, '灰头', 450)] + base_board[:6]
        rows.append(_full_board(2, 1, early_board))
        rows.append(_full_board(3, 5, base_board))
    elif case != 'missing_baseline_frame':
        rows.append(_full_board(2, 1, base_board))

    if case == 'lv29_collision':
        rows.append(_entry_with_badge(4, 2, 43, '灰尾', ruid=1001, level=29, guard=2))
        rows.append(_blind_gift_with_medal(5, 10, 40000, medal_ruid=1001, medal_level=30, guard_level=2))
    elif case == 'mixed_group_medal_levels':
        rows.append(_blind_gift_with_medal(4, 10, 20000, medal_ruid=1001, medal_level=31, guard_level=2))
        rows.append(_blind_gift_with_medal(5, 12, 20000, medal_ruid=1001, medal_level=40, guard_level=2))
    else:
        rows.append(_blind_gift_with_medal(5, 10, 40000, medal_ruid=1001, medal_level=31, guard_level=2))

    if case == 'anon_non_blind_same_mask':
        rows.append(_row(6, 11, 'SEND_GIFT', {
            'uid': 0, 'uname': '灰***', 'giftName': '普通大礼', 'num': 1,
            'coin_type': 'gold', 'price': 40000, 'total_coin': 40000,
            'tid': 'anon-6', 'timestamp': START + 11,
        }))
    rows.append(_full_board(7, 15, after_board))
    gifts = [g for g in _extract(rows) if g['blind_orig_name'] == '测试盲盒']
    assert gifts
    assert all(g['inferred_uid'] is None for g in gifts)


def test_extract_raw_gift_clues_supports_three_tuples_without_session_bounds():
    from bilibili_live_monitor.warehouse_protocol import extract_raw_gift_clues

    _, at1, cmd1, pkt1 = _entry_with_badge(1, 0.5, 42, '灰头', ruid=1001, level=32, guard=2)
    _, at2, cmd2, pkt2 = _gift(2, 10, 40000)
    res = extract_raw_gift_clues([(at1, cmd1, pkt1), (at2, cmd2, pkt2)])
    assert len(res['all_gifts']) == 1
    assert res['all_gifts'][0]['inferred_uid'] is None


def test_interact_word_v2_records_badges_without_crashing_on_zero_guard():
    import base64

    from bilibili_live_monitor.warehouse_protocol import WareInteract

    def _interact_row(seq, offset, uid, uname, *, ruid, level, fm_guard):
        msg = WareInteract()
        msg.uid = uid
        msg.username = uname
        msg.uinfo.uid = uid
        msg.uinfo.base.name = uname
        msg.fans_medal.target_id = ruid
        msg.fans_medal.medal_level = level
        msg.fans_medal.guard_level = fm_guard
        return _row(seq, offset, 'INTERACT_WORD_V2', {'pb': base64.b64encode(msg.SerializeToString()).decode()})

    base_board = [(10 + i, f'路人{i}', 300 + i * 10) for i in range(7)]
    after_board = [(42, '灰头', 450)] + base_board[:6]
    rows = [
        _interact_row(1, 0.2, 55, '路人甲', ruid=1001, level=12, fm_guard=0),
        _interact_row(2, 0.5, 42, '灰头', ruid=1001, level=32, fm_guard=2),
        _full_board(3, 1, base_board),
        _blind_gift_with_medal(4, 10, 40000, medal_ruid=1001, medal_level=32, guard_level=2),
        _full_board(5, 15, after_board),
    ]
    gifts = [e for e in extract_session_events('1', START, START + 60, rows, anchor_uid=1001) if e['kind'] == 'gift']
    assert len(gifts) == 1
    assert (gifts[0]['inferred_uid'], gifts[0]['inference_method']) == (42, 'blind_box_rank_medal')

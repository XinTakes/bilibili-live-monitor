import json
import sqlite3
from datetime import datetime

import pytest

from bilibili_live_monitor.activity_summary import summarize_gifters
from bilibili_live_monitor.archive_metrics import aggregate_metrics
from bilibili_live_monitor.room_archive import archive_data
from bilibili_live_monitor.session_source import read_source, scope_source
from bilibili_live_monitor.time_utils import epoch
from bilibili_live_monitor.warehouse_backfill import _pack_evidence, _unpack_evidence

START = '2030-01-01T00:00:00+00:00'
AT = '2030-01-01T00:00:01+00:00'
LATE = '2030-01-01T00:00:03+00:00'
END = '2030-01-01T00:00:05+00:00'


@pytest.mark.parametrize(('case', 'expected'), [
    ('repeated_broadcast', 1800), ('conflicting_orders', 198), ('single_month', 198),
    ('no_toast', 198), ('wrong_month_count', 198), ('other_room', 198),
    ('late_toast', 198), ('late_conflict', 1800), ('two_purchases', 396), ('wrong_order', 198),
    ('overlapping_sessions', 1800),
])
def test_guard_order_total_reaches_both_summaries(tmp_path, case, expected):
    path = tmp_path / 'capture.sqlite3'
    months = 1 if case == 'single_month' else 12
    gift = {'event_type': 'GUARD_BUY', 'gift_name': '舰长', 'sender_uid': '123', 'num': months,
            'guard_level': 3, 'guard_price_gold': 198000, 'event_at_utc': AT, 'time_source': 'event'}
    toast = {'sender_uinfo': {'uid': 123},
             'guard_info': {'start_time': int(epoch(AT)), 'guard_level': 3, 'op_type': 2},
             'pay_info': {'num': 6 if case == 'wrong_month_count' else months, 'unit': '月',
                          'payflow_id': '98765', 'price': 1800000}}
    if case == 'wrong_order':
        gift['event_id'] = '12345'
    with sqlite3.connect(path) as db:
        db.execute('CREATE TABLE timeline(id INTEGER PRIMARY KEY, room_id, kind, at_utc, data)')
        db.execute('CREATE TABLE raw_events(id INTEGER PRIMARY KEY, room_id, received_utc, command, data)')
        db.execute('INSERT INTO timeline(room_id,kind,at_utc,data) VALUES (?,?,?,?)',
                   ('1', 'gift', AT, json.dumps({'gift': gift, 'author': 'test'})))
        if case == 'two_purchases':
            db.execute('INSERT INTO timeline(room_id,kind,at_utc,data) VALUES (?,?,?,?)',
                       ('1', 'gift', AT, json.dumps({'gift': {**gift, 'event_id': '98766'}, 'author': 'test'})))
        if case != 'no_toast':
            room = '2' if case == 'other_room' else '1'
            for order in ('98765', '98766' if case in ('conflicting_orders', 'late_conflict') else '98765'):
                toast['pay_info']['payflow_id'] = order
                db.execute('INSERT INTO raw_events(room_id,received_utc,command,data) VALUES (?,?,?,?)',
                           (room, LATE if case in ('late_toast', 'overlapping_sessions')
                            or (case == 'late_conflict' and order == '98766') else AT,
                            'USER_TOAST_MSG_V2', json.dumps({'data': toast})))

    source = read_source(path, '1', START)
    end = END if case == 'overlapping_sessions' else AT
    cutoff = epoch(end)
    row, = summarize_gifters(scope_source(source, START, cutoff))
    assert (row['gift_count'], row['value_yuan']) == (months * (2 if case == 'two_purchases' else 1), expected)
    assert aggregate_metrics(source, epoch(START), cutoff)['amount'] == expected
    assert source['items'][0][2]['gift']['guard_price_gold'] == 198000

    packed = json.loads(json.dumps(_pack_evidence(source, START, cutoff)))
    cached, *_ = _unpack_evidence(packed)
    assert summarize_gifters(scope_source(cached, START, cutoff)) == [row]

    root = tmp_path / 'sessions'
    session = root / ('a' * 24)
    (session / 'public').mkdir(parents=True)
    (session / 'config.json').write_text(json.dumps({'room_id': '1', 'start_utc': START}))
    (session / 'workflow.json').write_text('{"stage":"live"}')
    (session / 'public/snapshot.json').write_text(json.dumps({'session_start': START, 'updated_at': end,
                                                           'session_summary': {}}))
    if case == 'overlapping_sessions':
        overlap = root / ('b' * 24)
        (overlap / 'public').mkdir(parents=True)
        overlap_start = '2030-01-01T00:00:02+00:00'
        (overlap / 'config.json').write_text(json.dumps({'room_id': '1', 'start_utc': overlap_start}))
        (overlap / 'workflow.json').write_text('{"stage":"live"}')
        (overlap / 'public/snapshot.json').write_text(json.dumps({'session_start': overlap_start,
                                                                 'updated_at': END, 'session_summary': {}}))
    archive = archive_data(root, path, '1', '主播', now=datetime.fromisoformat(end))
    assert next(row for row in archive['sessions'] if row['key'] == session.name)['summary']['gift_amount_yuan'] == expected
    assert archive['days'][0]['gift_amount_yuan'] == expected
    assert archive['periods'][0]['gift_amount_yuan'] == expected

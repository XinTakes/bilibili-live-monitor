import json
import sqlite3

from bilibili_live_monitor.archive_metrics import aggregate_metrics
from bilibili_live_monitor.session_source import read_source, scope_source
from bilibili_live_monitor.time_utils import epoch

START = '2026-01-01T00:00:00+00:00'
AT = '2026-01-01T00:00:01+00:00'
END = '2026-01-01T00:00:10+00:00'


def packet(order, *, hidden=False, combo=1):
    return {'data': {'send_id': order, 'sender_uinfo': {'uid': 23456, 'base': {
        'name': 'Example', 'is_mystery': hidden}}, 'revenue_display_effect': [{
        'tid': f'interactive_pay:{order}', 'danmaku': {'gift_num': 1, 'combo_num': combo, 'total_num': combo},
        'combo_bar': {'combo_id': order, 'is_blind_gift': 0, 'batch': 0, 'count': combo, 'gift_num': 1,
                      'gift_id': 42, 'gift_name': 'Example gift', 'price': 999900, 'total_coin': 999900,
                      'real_single_price': 999900}}]}}


def test_session_gift_stream_counts_interactive_orders_once(tmp_path):
    path = tmp_path / 'monitor.sqlite3'
    with sqlite3.connect(path) as db:
        db.execute('CREATE TABLE raw_events (id INTEGER PRIMARY KEY, room_id TEXT, received_utc TEXT, command TEXT, data TEXT)')
        db.execute('CREATE TABLE timeline (id INTEGER PRIMARY KEY, room_id TEXT, at_utc TEXT, kind TEXT, data TEXT)')
        db.executemany('INSERT INTO raw_events (room_id, received_utc, command, data) VALUES (?, ?, ?, ?)',
                       [('42', AT, 'REVENUE_DISPLAY_EFFECT', json.dumps(p)) for p in (
                           packet('123'), packet('123'), packet('124'), packet('125', combo=2),
                           packet('126', hidden=True))])
        ordinary = {'sender_uid': '23456', 'gift': {'event_type': 'SEND_GIFT_V2', 'event_id': '124',
                    'sender_uid': '23456', 'num': 1, 'gift_name': 'Example gift', 'price': 999900, 'coin_type': 'gold'}}
        db.execute('INSERT INTO timeline (room_id, at_utc, kind, data) VALUES (?, ?, ?, ?)',
                   ('42', AT, 'gift', json.dumps(ordinary)))
    for filters in ({}, {'raw_commands': ('WATCHED_CHANGE',), 'item_json_kinds': ('gift',)}):
        source = scope_source(read_source(path, '42', START, END, **filters), START, epoch(END))
        metrics = aggregate_metrics(source, epoch(START), epoch(END), {'23456'})
        assert metrics['amount'] == 2999.7
        assert metrics['amount_nonself'] == 999.9
        _, _, hidden = source['items'][-1]
        assert hidden['author'] == '神秘人'
        assert hidden['sender_uid'] is None
        assert hidden['gift']['sender_uid'] is None


def test_guard_display_effect_is_not_a_second_payment(tmp_path):
    path = tmp_path / 'monitor.sqlite3'
    toast = {'data': {'sender_uinfo': {'uid': 23456}, 'guard_info': {'guard_level': 3, 'start_time': 1},
                      'pay_info': {'payflow_id': '123', 'price': 198000, 'num': 1, 'unit': '月'}}}
    with sqlite3.connect(path) as db:
        db.execute('CREATE TABLE raw_events (id INTEGER PRIMARY KEY, room_id TEXT, received_utc TEXT, command TEXT, data TEXT)')
        db.execute('CREATE TABLE timeline (id INTEGER PRIMARY KEY, room_id TEXT, at_utc TEXT, kind TEXT, data TEXT)')
        db.executemany('INSERT INTO raw_events (room_id, received_utc, command, data) VALUES (?, ?, ?, ?)', [
            # 特效先于付款回执到达；另一房间的同号回执不参与去重。
            ('42', AT, 'REVENUE_DISPLAY_EFFECT', json.dumps(packet('123'))),
            ('42', AT, 'REVENUE_DISPLAY_EFFECT', json.dumps(packet('124'))),
            ('42', AT, 'USER_TOAST_MSG_V2', json.dumps(toast)),
            ('42', AT, 'USER_TOAST_MSG_V2', json.dumps({'data': {'pay_info': None}})),
            ('43', AT, 'USER_TOAST_MSG_V2', json.dumps({'data': {'pay_info': {'payflow_id': '124'}}}))])
        guard = {'sender_uid': '23456', 'gift': {'event_type': 'GUARD_BUY', 'guard_level': 3, 'num': 1, 'guard_price_gold': 198000,
                 'sender_uid': '23456', 'gift_name': '舰长'}}
        db.execute('INSERT INTO timeline (room_id, at_utc, kind, data) VALUES (?, ?, ?, ?)',
                   ('42', AT, 'gift', json.dumps(guard)))
    for filters in ({}, {'raw_commands': ('WATCHED_CHANGE',), 'item_json_kinds': ('gift',)},
                    {'raw_commands': ('WATCHED_CHANGE',), 'optional_raw_commands': ('USER_TOAST_MSG_V2',),
                     'item_json_kinds': ('gift',)}):
        source = read_source(path, '42', START, END, **filters)
        effects = [item['gift']['event_id'] for _, _, item in source['items']
                   if item['gift']['event_type'] == 'REVENUE_DISPLAY_EFFECT']
        assert effects == ['interactive_pay:124']
        assert aggregate_metrics(scope_source(source, START, epoch(END)), epoch(START), epoch(END), set())['amount'] == 1197.9
    # 内部去重不让调用方看到未请求解码的回执。
    source = read_source(path, '42', START, END, raw_commands=('WATCHED_CHANGE',), item_json_kinds=('gift',))
    assert all(data == {} for _, command, data in source['raw'] if command == 'USER_TOAST_MSG_V2')

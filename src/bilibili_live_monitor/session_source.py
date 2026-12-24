"""只读载入单场原始记录并裁剪时间范围，不生成页面或触发任务。"""
import json
import sqlite3
from pathlib import Path

from .gift_value import gift_text, integer
from .interactive_gifts import COMMAND as INTERACTIVE_GIFT_COMMAND
from .interactive_gifts import GUARD_COMMAND, guard_orders, interactive_gift_rows
from .time_utils import epoch


def scope_source(source: dict, start: str, end: float) -> dict:
    lower = epoch(start)
    raw = [row for row in source['raw'] if lower <= epoch(row[0]) <= end]
    items = [row for row in source['items'] if lower <= epoch(row[1]) <= end]
    return {
        'raw': raw,
        'items': enrich_guard_orders(raw, items),
        'segments': [s for s in source['segments']
                     if lower <= epoch(s['start_utc']) <= epoch(s['end_utc']) <= end],
    }


def _in_clause(values: tuple[str, ...]) -> str:
    if not values:
        raise ValueError('过滤集合不能为空')
    return ','.join('?' for _ in values)


def _multi_month_guard_totals(raw):
    """同房间、同一平台时间、同用户及档位和月数；冲突或无凭据则保留原口径。"""
    orders = {}
    for _, command, packet in raw:
        if command != 'USER_TOAST_MSG_V2' or not isinstance(packet, dict):
            continue
        data = packet.get('data')
        if not isinstance(data, dict):
            continue
        sender, guard, pay = (data.get(k) for k in ('sender_uinfo', 'guard_info', 'pay_info'))
        if not all(isinstance(part, dict) for part in (sender, guard, pay)):
            continue
        uid, stamp, level, months = map(integer, (sender.get('uid'), guard.get('start_time'),
                                                  guard.get('guard_level'), pay.get('num')))
        total, order = integer(pay.get('price')), pay.get('payflow_id')
        if (uid and stamp and level in (1, 2, 3) and months and months > 1
                and pay.get('unit') == '月' and integer(guard.get('op_type')) == 2
                and total and isinstance(order, str) and order.isdecimal() and order.strip('0')):
            orders.setdefault((str(uid), stamp, level, months), set()).add((order, total))
    # 同一订单只有一个身份/时间绑定；重复广播允许，冲突不猜。
    by_order = {}
    for key, candidates in orders.items():
        for order, _ in candidates:
            by_order.setdefault(order, set()).add(key)
    return {key: (order, total) for key, candidates in orders.items() if len(candidates) == 1
            for order, total in candidates if len(by_order[order]) == 1}


def _guard_key(gift):
    if gift.get('event_type') != 'GUARD_BUY' or gift.get('time_source') != 'event':
        return None
    try:
        stamp = epoch(gift.get('event_at_utc'))
    except (ValueError, TypeError, AttributeError):
        return None
    return (str(gift.get('sender_uid')), stamp, integer(gift.get('guard_level')), integer(gift.get('num')))


def enrich_guard_orders(raw, items):
    guard_totals = _multi_month_guard_totals(raw)
    buyers = {}
    for kind, _, item in items:
        if guard_totals and kind == 'gift' and isinstance(item.get('gift'), dict):
            key = _guard_key(item['gift'])
            if key in guard_totals:
                buyers[key] = buyers.get(key, 0) + 1
    enriched = []
    for kind, at, item in items:
        if kind == 'gift' and isinstance(item.get('gift'), dict) and item['gift'].get('event_type') == 'GUARD_BUY':
            gift = dict(item['gift'])
            gift.pop('guard_order_total_milli', None)
            key = _guard_key(gift) if guard_totals else None
            if buyers.get(key) == 1:
                order, total = guard_totals[key]
                if not gift.get('event_id') or str(gift['event_id']) == order:
                    gift['guard_order_total_milli'] = total
            original = item.get('_original_gift_text', item.get('text', ''))
            item = {**item, 'gift': gift, 'text': gift_text(gift, original), '_original_gift_text': original}
        enriched.append((kind, at, item))
    return enriched


def guard_toast_index(raw):
    rows = sorted((epoch(at), index, (at, cmd, data)) for index, (at, cmd, data) in enumerate(raw)
                  if cmd == 'USER_TOAST_MSG_V2' and data)
    return [row[0] for row in rows], [row[2] for row in rows]


def guard_toasts_between(index, lower, upper):
    from bisect import bisect_left, bisect_right
    stamps, rows = index
    return rows[bisect_left(stamps, lower):bisect_right(stamps, upper)]


def _undecoded_guard_orders(db, room_id, start, end):
    """调用方未要求解码大航海回执时，单独取付款单号去重，不改变返回的 raw 载荷。"""
    packets = []
    for at, data in db.execute(
        'SELECT received_utc,data FROM raw_events WHERE room_id=? AND received_utc>=? AND received_utc<? '
        'AND command=?', (room_id, start, end, GUARD_COMMAND)):
        try:
            packets.append((at, GUARD_COMMAND, json.loads(data)))
        except (ValueError, TypeError):
            continue
    return guard_orders(packets)


def read_source(
    database: Path,
    room_id: str,
    start: str,
    end: str = '9999',
    *,
    raw_commands: tuple[str, ...] | None = None,
    optional_raw_commands: tuple[str, ...] = (),
    item_json_kinds: tuple[str, ...] | None = None,
    transcript_inputs_only: bool = False,
) -> dict:
    """读取[start, end)的记录；可选仅解码指定command/kind的大JSON载荷以加速归档聚合。"""
    with sqlite3.connect(database.resolve().as_uri() + '?mode=ro', uri=True) as db:
        db.execute('PRAGMA query_only=ON')
        db.execute('BEGIN')
        known_guard_orders = set()
        tables = {row[0] for row in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        if transcript_inputs_only or 'raw_events' not in tables:
            raw = []
        elif raw_commands is None:
            raw = [(at, cmd, json.loads(data)) for at, cmd, data in db.execute(
                'SELECT received_utc,command,data FROM raw_events WHERE room_id=? AND received_utc>=? AND received_utc<? '
                'ORDER BY id', (room_id, start, end))]
        else:
            # 顺着(room_id, received_utc)索引顺序扫描，再按id用Timsort恢复精确插入序，避免SQLite临时B-Tree排序。
            optional_raw_commands = (*optional_raw_commands, INTERACTIVE_GIFT_COMMAND)
            decoded = (*raw_commands, *optional_raw_commands)
            placeholders = _in_clause(decoded)
            raw_rows = db.execute(
                f'SELECT id,received_utc,command,CASE WHEN command IN ({placeholders}) THEN data END '
                'FROM raw_events WHERE room_id=? AND received_utc>=? AND received_utc<?',
                (*decoded, room_id, start, end),
            ).fetchall()
            raw_rows.sort(key=lambda r: r[0])
            raw = []
            for _, at, cmd, data in raw_rows:
                try:
                    packet = json.loads(data) if data is not None else {}
                except (ValueError, TypeError):
                    if cmd not in optional_raw_commands:
                        raise
                    packet = {}
                raw.append((at, cmd, packet))
            if GUARD_COMMAND not in decoded and any(cmd == INTERACTIVE_GIFT_COMMAND for _, cmd, _ in raw):
                known_guard_orders = _undecoded_guard_orders(db, room_id, start, end)

        if 'timeline' not in tables:
            items = []
        elif transcript_inputs_only:
            items = [(kind, at, {**json.loads(data), '_record_id': ident}) for ident, kind, at, data in db.execute(
                "SELECT id,kind,at_utc,data FROM timeline WHERE room_id=? AND at_utc>=? AND at_utc<? AND kind='danmaku' "
                'ORDER BY id', (room_id, start, end))]
        elif item_json_kinds is None:
            items = [(kind, at, {**json.loads(data), '_record_id': ident}) for ident, kind, at, data in db.execute(
                'SELECT id,kind,at_utc,data FROM timeline WHERE room_id=? AND at_utc>=? AND at_utc<? ORDER BY id',
                (room_id, start, end))]
        else:
            placeholders = _in_clause(item_json_kinds)
            item_rows = db.execute(
                f'SELECT id,kind,at_utc,CASE WHEN kind IN ({placeholders}) THEN data END '
                'FROM timeline WHERE room_id=? AND at_utc>=? AND at_utc<?',
                (*item_json_kinds, room_id, start, end),
            ).fetchall()
            item_rows.sort(key=lambda r: r[0])
            items = [
                (kind, at, ({**json.loads(data), '_record_id': ident} if data is not None else {'_record_id': ident}))
                for ident, kind, at, data in item_rows
            ]

        segments = [json.loads(data) for data, in db.execute(
            "SELECT data FROM segments WHERE room_id=? AND json_extract(data,'$.start_utc')>=? "
            "AND json_extract(data,'$.start_utc')<? ORDER BY seq", (room_id, start, end))] if 'segments' in tables else []
    for kind, _, item in items:
        if kind == 'gift' and isinstance(item.get('gift'), dict):
            item['text'] = gift_text(item['gift'], item.get('text', ''))
    if not transcript_inputs_only and (item_json_kinds is None or 'gift' in item_json_kinds):
        items.extend(interactive_gift_rows(raw, items, room_id, known_guard_orders=known_guard_orders))
    return {'raw': raw, 'items': enrich_guard_orders(raw, items), 'segments': segments}

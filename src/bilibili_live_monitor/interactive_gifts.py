"""Project confirmed interactive gift orders into the session gift stream."""

from .gift_value import gift_text, integer

COMMAND = 'REVENUE_DISPLAY_EFFECT'
GUARD_COMMAND = 'USER_TOAST_MSG_V2'


def _object(value):
    return value if isinstance(value, dict) else {}


def _order(value):
    if not isinstance(value, str):
        return None
    value = value.removeprefix('interactive_pay:')
    return value if value.isascii() and value.isdecimal() and value.strip('0') else None


def guard_orders(raw):
    """大航海付款单号；同一单另发的展示特效不是第二笔礼物。"""
    orders = set()
    for _, command, packet in raw:
        if command != GUARD_COMMAND:
            continue
        data = _object(_object(packet).get('data'))
        orders.add(_order(_object(data.get('pay_info')).get('payflow_id')))
    return orders - {None}


def guard_display_times(raw, items, room_id):
    """旧口径曾计为礼物、现按大航海单号去掉的特效接收时间，供核对旧快照件数。"""
    orders = guard_orders(raw)
    return [at for _, at, item in _effect_rows(raw, items, room_id, set())
            if _order(item['gift']['event_id']) in orders]


def interactive_gift_rows(raw, items, room_id, *, known_guard_orders=()):
    yield from _effect_rows(raw, items, room_id, guard_orders(raw) | set(known_guard_orders))


def _effect_rows(raw, items, room_id, excluded):
    # Ordinary order records win when both streams carry the same transaction.
    seen = {_order(_object(item.get('gift')).get('event_id')) for kind, _, item in items if kind == 'gift'}
    seen |= excluded
    for at, command, packet in raw:
        if command != COMMAND:
            continue
        data = _object(_object(packet).get('data'))
        order = _order(data.get('send_id'))
        effects = data.get('revenue_display_effect')
        if not order or order in seen or not isinstance(effects, list) or len(effects) != 1:
            continue
        effect = _object(effects[0])
        if effect.get('tid') != f'interactive_pay:{order}':
            continue
        bar = _object(effect.get('combo_bar'))
        notice = _object(effect.get('danmaku'))
        gift_id, price, total = map(integer, (bar.get('gift_id'), bar.get('price'), bar.get('total_coin')))
        name = bar.get('gift_name')
        # Support single, direct paid orders only; a combo display can carry cumulative totals.
        if (bar.get('is_blind_gift') != 0 or bar.get('batch') != 0 or bar.get('combo_id') != order
                or any(integer(bar.get(key)) != 1 for key in ('count', 'gift_num'))
                or any(integer(notice.get(key)) != 1 for key in ('gift_num', 'combo_num', 'total_num'))
                or not gift_id or not price or total != price or integer(bar.get('real_single_price')) != price
                or not isinstance(name, str) or not name.strip()):
            continue
        sender = _object(data.get('sender_uinfo'))
        base = _object(sender.get('base'))
        hidden = bool(base.get('is_mystery') or sender.get('anon'))
        uid = integer(sender.get('uid'))
        uid = str(uid) if uid and not hidden else None
        author = '神秘人' if hidden else base.get('name')
        if not isinstance(author, str) or not author:
            author = '未命名用户'
        gift = {'event_type': COMMAND, 'event_id': f'interactive_pay:{order}', 'dedup_basis': 'event_id',
                'sender_uid': uid, 'time_source': 'received', 'event_at_utc': None, 'gift_id': str(gift_id),
                'gift_name': name[:200], 'num': 1, 'price': price, 'total_coin': total, 'coin_type': 'gold'}
        seen.add(order)
        yield ('gift', at, {'kind': 'gift', 'at_utc': at, 'received_utc': at, 'room_id': room_id,
                            'source_key': gift['event_id'], 'gift': gift, 'text': gift_text(gift),
                            'author': author[:200], 'sender_uid': uid, 'sender_hidden': hidden,
                            'identity_status': 'platform_uid' if uid else 'unresolved'})

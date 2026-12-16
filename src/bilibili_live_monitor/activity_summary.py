"""按已标注的唱歌/杂谈区间汇总观测值，不将时间相关性解释为因果。"""
from bisect import bisect_left, bisect_right
from collections import Counter

from .gift_value import VALUE_BASIS, gift_value
from .time_utils import epoch, iso


def content_spans(activity, *, start=None, end=None, explain=False):
    """将内容标签规范为互斥区间；冲突、隐藏内容和缺口不猜归属。"""
    rows = [(epoch(r['start']), epoch(r['end']), r) for r in activity
            if epoch(r['end']) > epoch(r['start'])]
    if start is None:
        start = min((a for a, _, _ in rows), default=end)
    if end is None:
        end = max((b for _, b, _ in rows), default=start)
    if start is None or end is None or end <= start:
        return []
    events = {}
    for index, (a, b, row) in enumerate(rows):
        a, b = max(a, start), min(b, end)
        if b <= a:
            continue
        if row.get('music_source') == 'recording':
            key = ('unclassified', None)
        elif row.get('label') == 'singing' and row.get('music_source') == 'probable_live':
            key = ('song', row.get('song'))
        elif row.get('label') == 'speaking' and row.get('music_source') in ('none', 'probable_live'):
            key = ('talk', None)
        else:
            key = ('unclassified', None)
        events.setdefault(a, []).append((1, index, b, key))
        events.setdefault(b, []).append((-1, index, b, key))
    # 分片粒度不决定归属；任意同时覆盖的矛盾标签均保守归为未分类。
    active, spans = Counter(), []
    points = sorted({start, end, *events})
    for a, b in zip(points, points[1:]):
        for action, index, stop, key in events.get(a, []):
            active[key] += action
        keys = {key for key, count in active.items() if count > 0}
        kind, title = next(iter(keys)) if len(keys) == 1 else ('unclassified', None)
        details = ({'reason': 'gap' if not keys else 'conflict' if len(keys) > 1 else 'unclassified'}
                   if explain and kind == 'unclassified' else {})
        if (spans and (spans[-1]['kind'], spans[-1]['title']) == (kind, title)
                and spans[-1].get('reason') == details.get('reason')):
            spans[-1]['end'] = b
        else:
            spans.append({'start': a, 'end': b, 'kind': kind, 'title': title, **details})
    return spans


def content_blocks(activity, *, include_segments=False):
    blocks = []
    for item in sorted(activity, key=lambda row: epoch(row['start'])):
        if item.get('music_source') == 'recording':
            continue
        if item['label'] == 'singing' and item.get('music_source') == 'probable_live':
            kind, title = 'song', item.get('song')
        elif item['label'] in ('speaking', 'mixed'):
            kind, title = 'talk', None
        else:
            continue
        start, end = epoch(item['start']), epoch(item['end'])
        if end <= start:
            continue
        # 按展示行相邻关系分组；segments仍保留缺录/隐藏内容，不能据外包络涂满覆盖。
        if blocks and blocks[-1]['kind'] == kind and blocks[-1]['title'] == title:
            blocks[-1]['end'] = max(blocks[-1]['end'], end)
            blocks[-1]['segments'].append({'start': start, 'end': end})
        else:
            blocks.append({'kind': kind, 'title': title, 'start': start, 'end': end,
                           'segments': [{'start': start, 'end': end}]})
    return [{k: v for k, v in block.items() if include_segments or k != 'segments'}
            for block in blocks]


def nonnegative_integer(value):
    return value if type(value) is int and value >= 0 else None


def gift_amount(gift):
    """兼容已有聚合调用名；统一返回主播收到礼物的价值（千分元）。"""
    return gift_value(gift)


def unique_gift_items(items):
    seen = set()
    for index, (kind, at, data) in enumerate(items):
        gift = data.get('gift')
        if kind != 'gift' or not isinstance(gift, dict):
            continue
        family = gift.get('event_type', '')
        family = 'SEND_GIFT' if family.startswith('SEND_GIFT') else family
        event = gift.get('event_id')
        key = ((family, gift.get('sender_uid'), event, gift.get('batch_index', 0))
               if event else ('source', data.get('source_key') or data.get('_record_id') or index))
        if key in seen:
            continue
        seen.add(key)
        yield kind, at, data


def gift_observations(source, *, platform_uid=False, event_time_only=False, deduplicate=True, guard_window=None):
    gifts = []
    items = unique_gift_items(source['items']) if deduplicate else source['items']
    for _, at, data in items:
        gift = data['gift']
        count = nonnegative_integer(gift.get('num'))
        from .identity import analysis_key
        uid = (analysis_key(data) if data.get('analysis_identity_basis') == 'nickname'
               else gift.get('sender_uid') or data.get('sender_uid'))
        if platform_uid:
            uid = gift.get('sender_uid') or data.get('sender_uid')
            if (data.get('sender_hidden') or data.get('identity_status') == 'unresolved'
                    or not str(uid).isdigit() or int(uid) <= 0):
                uid = None
        observed_at = epoch(at)
        if event_time_only:
            event_at = gift.get('event_at_utc')
            try:
                observed_at = epoch(event_at) if event_at and gift.get('time_source') != 'received' else None
            except (ValueError, TypeError, AttributeError):
                observed_at = None
        receipt = gift.get('guard_order_received_ts')
        amount = (nonnegative_integer(gift.get('guard_price_gold'))
                  if guard_window and receipt is not None and not guard_window[0] <= receipt <= guard_window[1]
                  else gift_amount(gift))
        gifts.append((observed_at, count, amount, uid, str(data.get('author') or '')[:200]))
    return gifts


def observations(source):
    stocks = sorted((epoch(at), data['data']['fans']) for at, command, data in source['raw']
                    if command == 'ROOM_REAL_TIME_MESSAGE_UPDATE'
                    and isinstance(data.get('data'), dict)
                    and nonnegative_integer(data['data'].get('fans')) is not None)
    gifts = [item[:3] for item in gift_observations(source)]
    return stocks, gifts


def summarize_gifters(source):
    """Group by private identity; publish only names and aggregate totals."""
    manual_names = {str(data['sender_uid']): data['author'] for kind, _, data in source['items']
                    if kind == 'gift' and data.get('identity_source') == 'manual'}
    people = {}
    for at, count, amount, uid, name in gift_observations(source):
        key = ('uid', str(uid)) if uid else ('unknown',)
        row = people.setdefault(key, {'name': name if uid and name else
                                     '未命名观众' if uid else '未识别观众（合计）',
                                     'gift_count':0, 'gift_count_unknown':0,
                                     'amount_milli':0, 'amount_unknown':0})
        if uid and name:
            row['name'] = manual_names.get(str(uid), name)
        row['gift_count'] += count or 0
        row['gift_count_unknown'] += count is None
        row['amount_milli'] += amount or 0
        row['amount_unknown'] += amount is None
    return [{'name':row['name'], 'gift_count':row['gift_count'],
              'gift_count_unknown':row['gift_count_unknown'],
             'gift_value_basis': VALUE_BASIS, 'value_yuan': row['amount_milli']/1000,
             'amount_yuan':row['amount_milli']/1000, 'amount_unknown':row['amount_unknown']}
            for row in sorted(people.values(), key=lambda item:-item['amount_milli'])]


def render_gifters(rows):
    import html

    body = ''.join('<tr><td>'+html.escape(row['name'])+'</td><td>'+str(row['gift_count'])+
                   ('+' if row['gift_count_unknown'] else '')+'</td><td>'+
                   (f'{row["value_yuan"]:.2f}' if row.get('gift_value_basis') == VALUE_BASIS and row.get('value_yuan') is not None else '—')+
                   ('+' if row['amount_unknown'] else '')+'</td></tr>' for row in rows)
    return ('<section id="gift-summary"><h2>每人送礼汇总</h2>'
            '<div class="activity-table"><table><thead><tr><th>观众</th><th>礼物件数</th>'
            '<th>礼物价值（元）</th></tr></thead><tbody>'+ (body or '<tr><td colspan="3">暂无礼物记录</td></tr>')+
            '</tbody></table></div><p>盲盒按抽中礼物面值统计，非主播实收。'
            '“+”表示另有金额或数量未知的礼物。</p></section>')


def summarize_activity(source, activity, cutoff, *, completed=False, start=None):
    blocks = content_spans(activity, start=start, end=cutoff)
    starts = sorted(epoch(item['start']) for item in activity)
    stocks, gifts = observations(source)
    gifts = [item[:4] for item in gift_observations(source, event_time_only=True)]
    times = [time for time, _ in stocks]
    result = []
    for block in blocks:
        start, end = block['start'], block['end']
        target = end
        observed_end = min(target, cutoff)
        start_index, end_index = bisect_right(times, start) - 1, bisect_left(times, observed_end) - 1
        change = stocks[end_index][1] - stocks[start_index][1] if start_index >= 0 and end_index >= 0 else None
        selected = [(count, amount, uid) for at, count, amount, uid in gifts if at is not None and
                    (start <= at < observed_end or at == cutoff == end)]
        next_start = bisect_left(starts, end)
        closed = completed or (end < cutoff and next_start < len(starts) and starts[next_start] <= cutoff)
        result.append({'kind': block['kind'], 'title': block['title'], 'start': iso(start), 'end': iso(end),
                       'window_end': iso(observed_end), 'followers_change': change,
                       'gift_count': sum(count for count, _, _ in selected if count is not None),
                       'gift_count_unknown': sum(count is None for count, _, _ in selected),
                       'gift_users': len({str(uid) for _, _, uid in selected if uid}),
                       'gift_users_unknown_events': sum(not uid for _, _, uid in selected),
                       'gift_amount_yuan': sum(amount for _, amount, _ in selected if amount is not None) / 1000,
                       'gift_amount_unknown': sum(amount is None for _, amount, _ in selected),
                       'status': 'complete' if closed and cutoff >= target else
                        'partial' if completed else 'collecting'})
    uncertain = [(count, amount, uid) for at, count, amount, uid in gifts if at is None]
    if uncertain:
        result.append({'kind': 'unclassified', 'title': None, 'time_unknown': True,
                       'start': result[0]['start'] if result else iso(cutoff), 'end': iso(cutoff),
                       'window_end': iso(cutoff), 'followers_change': None,
                       'gift_count': sum(count for count, _, _ in uncertain if count is not None),
                       'gift_count_unknown': sum(count is None for count, _, _ in uncertain),
                       'gift_users': len({str(uid) for _, _, uid in uncertain if uid}),
                       'gift_users_unknown_events': sum(not uid for _, _, uid in uncertain),
                       'gift_amount_yuan': sum(amount for _, amount, _ in uncertain if amount is not None) / 1000,
                       'gift_amount_unknown': sum(amount is None for _, amount, _ in uncertain),
                       'status': 'complete' if completed else 'collecting'})
    return result


def summarize_session(source):
    stocks, gifts = observations(source)
    watched = sorted((epoch(at), packet['data']['num']) for at, command, packet in source['raw']
                     if command == 'WATCHED_CHANGE' and isinstance(packet.get('data'), dict)
                     and nonnegative_integer(packet['data'].get('num')) is not None)
    return {'followers_change': stocks[-1][1] - stocks[0][1] if stocks else None,
            'gift_count': sum(count for _, count, _ in gifts if count is not None),
            'gift_count_unknown': sum(count is None for _, count, _ in gifts),
            'gift_amount_yuan': sum(amount for _, _, amount in gifts if amount is not None) / 1000,
            'gift_amount_unknown': sum(amount is None for _, _, amount in gifts),
            'watched': watched[-1][1] if watched else None}


def accounting_errors(snapshot):
    """新版金额分区必须守恒，旧快照在回填前不冒充新版数据。"""
    if snapshot.get('activity_accounting_version') != 2:
        return []
    rows, total = snapshot['activity_summary'], snapshot['session_summary']
    errors = []
    for field in ('gift_count', 'gift_count_unknown', 'gift_amount_yuan', 'gift_amount_unknown'):
        actual = sum(round(row[field] * 1000) for row in rows) if field == 'gift_amount_yuan' else sum(row[field] for row in rows)
        expected = round(total[field] * 1000) if field == 'gift_amount_yuan' else total[field]
        if actual != expected:
            errors.append('activity_accounting_mismatch:' + field)
    return errors

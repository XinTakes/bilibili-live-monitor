"""私有房间主页的只读聚合；只返回日期与场次指标，不返回原始消息。"""
import json
import math
import re
import sqlite3
from bisect import bisect_left, bisect_right
from datetime import date as date_cls
from datetime import datetime, time, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

from .activity_summary import gift_observations, nonnegative_integer, unique_gift_items
from .gift_value import value_fields
from .session_source import enrich_guard_orders, guard_toast_index, guard_toasts_between, read_source
from .song_followers import merged_windows
from .time_utils import epoch, iso

ZONE = ZoneInfo('Asia/Shanghai')
_ARCHIVE_RAW_COMMANDS = ('ONLINE_RANK_COUNT', 'WATCHED_CHANGE', 'ROOM_REAL_TIME_MESSAGE_UPDATE')
_HISTORY_RAW_COMMANDS = _ARCHIVE_RAW_COMMANDS + ('INTERACT_WORD', 'INTERACT_WORD_V2')
_DAY_CACHE: dict[int, str] = {}


def _shanghai_date(stamp: float) -> str:
    # 1992年后Asia/Shanghai恒为UTC+8无夏令时；按整天缓存避免百万次datetime构造。
    if stamp >= 700_000_000:
        day_num = (math.floor(stamp) + 28800) // 86400
        cached = _DAY_CACHE.get(day_num)
        if cached is None:
            cached = date_cls.fromordinal(day_num + 719163).isoformat()
            if len(_DAY_CACHE) < 4096:
                _DAY_CACHE[day_num] = cached
        return cached
    return datetime.fromtimestamp(stamp, ZONE).date().isoformat()


def within(root, path):
    root, path = Path(root).resolve(), Path(path).resolve()
    if not path.is_relative_to(root):
        raise ValueError('场次文件超出配置目录')
    return path


def read_json(root, path):
    return json.loads(within(root, path).read_text())


def read_object(root, path):
    value = read_json(root, path)
    if not isinstance(value, dict):
        raise ValueError('场次元数据须为对象')
    return value


def usable_segment(segment):
    return (isinstance(segment, dict) and not segment.get('error') and
            segment.get('status', 'done') in ('done', 'empty', 'silent', 'transcribing'))


def day_windows(start, end):
    while start < end:
        local = datetime.fromtimestamp(start, ZONE)
        midnight = datetime.combine(local.date() + timedelta(days=1), time(), ZONE).timestamp()
        upper = min(end, midnight)
        yield local.date().isoformat(), start, upper
        start = upper


def history_cutoffs(history_sources):
    """跨实例交接前的数据来源；每项含database、session_root及交接截止until，按截止排序后各取相邻截止之间的区间。"""
    result = []
    for item in history_sources or ():
        if not isinstance(item, dict) or not all(isinstance(item.get(k), str) for k in ('database', 'session_root', 'until')):
            raise ValueError('历史来源须含database、session_root与until')
        until = epoch(item['until'])
        if not math.isfinite(until):
            raise ValueError('历史来源截止时间无效')
        result.append({**item, 'until_epoch': until})
    result.sort(key=lambda item: item['until_epoch'])
    for index, item in enumerate(result):
        item['since_epoch'] = result[index - 1]['until_epoch'] if index else -math.inf
    return result


def merge_sources(main, parts, cutoff):
    """每段只取自身区间，当前来源只取最后截止之后，避免交接边界重复计数。

    各段按时间先后拼接，不重新排序，保留各库内原有的记录顺序。"""
    def keep(source, lower, upper):
        return {'raw': [row for row in source['raw'] if lower <= epoch(row[0]) < upper],
                'items': [row for row in source['items'] if lower <= epoch(row[1]) < upper],
                'segments': [s for s in source['segments'] if lower <= epoch(s['start_utc']) < upper]}
    merged = {'raw': [], 'items': [], 'segments': []}
    for part in [keep(source, lower, upper) for source, lower, upper in parts] + [keep(main, cutoff, math.inf)]:
        for key in merged:
            merged[key].extend(part[key])
    return merged


def session_record(root, directory, *, config=None):
    cfg = read_object(root, directory / 'config.json') if config is None else config
    start = epoch(cfg['start_utc'])
    workflow = read_object(root, directory / 'workflow.json')
    snap_path = within(root, directory / 'public/snapshot.json')
    snap = read_object(root, snap_path) if snap_path.is_file() else None
    if snap and epoch(snap['session_start']) != start:
        raise ValueError('场次身份不一致')
    end = epoch(snap['updated_at']) if snap else start
    if not math.isfinite(start) or not math.isfinite(end) or end < start:
        raise ValueError('场次时间无效')
    if not isinstance((snap or {}).get('session_summary', {}), dict):
        raise ValueError('场次汇总须为对象')
    return cfg, start, end, workflow, snap


def session_priority(start, end, workflow):
    return end > start, workflow.get('stage') == 'completed'


def gift_scope_windows(sessions, windows, history):
    """在场次和采集库交接边界切断线索查找，窗口的总统计范围不变。"""
    edges = sorted({epoch(row[field]) for row in sessions for field in ('start', 'end')}
                   | {item['until_epoch'] for item in history})
    result = []
    for start, end in windows:
        points = [start, *edges[bisect_right(edges, start):bisect_left(edges, end)], end]
        result.extend(zip(points, points[1:]))
    return result


def archive_data(session_root, database, room_id, name, include_summaries=True, *, gift_share=None, now=None,
                 historical_windows=(), historical_root=None, history_sources=(), warehouse_database=None):
    from .warehouse import session_sealed_for_warehouse

    root = Path(session_root).resolve()
    sessions, windows, coverage, offline_keys = [], [], [], set()
    warnings = 0
    share_enabled = isinstance(gift_share, dict) and gift_share.get('enabled') is True
    share_uids = set(str(uid) for uid in gift_share.get('uids', []) if str(uid).isdigit()) if share_enabled else set()
    share_label = str(gift_share.get('label') or '指定观众')[:80] if share_enabled and share_uids else None
    sources = history_cutoffs(history_sources)
    roots = [root]
    if historical_root and Path(historical_root).resolve() != root:
        roots.append(Path(historical_root).resolve())
    roots = [(r, None) for r in roots] + [(Path(item['session_root']).resolve(), item) for item in sources]
    selected = {}
    for root, bounds, directory in [(r, b, d) for r, b in roots for d in sorted(r.iterdir())]:
        if not re.fullmatch(r'[a-f0-9]{24}', directory.name):
            continue
        try:
            cfg = read_object(root, directory / 'config.json')
            if str(cfg.get('room_id')) != room_id:
                continue
            _, start, end, wf, snap = session_record(root, directory, config=cfg)
            if bounds and not bounds['since_epoch'] <= start < bounds['until_epoch']:
                continue
            summary = (snap or {}).get('session_summary', {})
            summary = {**summary, 'gift_amount_yuan': summary.get('gift_value_yuan')}
            row = {'key': directory.name, 'start': iso(start), 'end': iso(end),
                   'status': wf.get('stage', 'created'), 'has_result': snap is not None,
                   'summary': {k: summary.get(k)
                               for k in ('followers_change', 'gift_count', 'gift_amount_yuan', 'watched')},
                   'dates': [d for d, _, _ in day_windows(start, end)] or
                             [_shanghai_date(start)]}
            priority = session_priority(start, end, wf)
            previous = selected.get(directory.name)
            if previous and previous[0] >= priority:
                continue
            offline_path = within(root, directory / 'offline_segments.json')
            staged_coverage = []
            has_offline = False
            if wf.get('stage') == 'completed' and offline_path.is_file():
                try:
                    offline = read_json(root, offline_path)
                    if not isinstance(offline, list) or not all(isinstance(s, dict) for s in offline):
                        raise ValueError('离线转写须为窗口列表')
                    for segment in offline:
                        a, b = max(start, epoch(segment['start_utc'])), min(end, epoch(segment['end_utc']))
                        if not math.isfinite(a) or not math.isfinite(b):
                            raise ValueError('转写时间无效')
                        if a < b and usable_segment(segment):
                            staged_coverage.append((a, b))
                    has_offline = True
                except (OSError, ValueError, TypeError, KeyError):
                    # 整份离线文件验证后才纳入，避免部分解析结果抬高覆盖率。
                    staged_coverage = []
                    warnings += 1
            sealed = wf.get('stage') == 'completed'
            if wf.get('stage') == 'attention':
                try:
                    sealed = session_sealed_for_warehouse(wf, read_object(root, directory / 'state.json'))
                except (OSError, ValueError, TypeError, KeyError):
                    warnings += 1
            selected[directory.name] = (priority, row, staged_coverage, has_offline, (start, end),
                                        cfg if sealed else None)
        except (OSError, ValueError, TypeError, KeyError):
            warnings += 1
    session_configs = {}
    for _, row, staged_coverage, has_offline, span, cfg in selected.values():
        sessions.append(row)
        # 只有已冻结截止点的场次才能套用数仓的盲盒归属。
        if cfg and cfg.get('database') and cfg.get('start_utc'):
            if span in session_configs:
                session_configs[span] = None
            else:
                session_configs[span] = cfg
        coverage.extend(staged_coverage)
        if has_offline:
            offline_keys.add(row['key'])
        if span[1] > span[0]:
            windows.append(span)

    history = []
    for window in historical_windows:
        start, end = epoch(window['start']), epoch(window['end'])
        if not math.isfinite(start) or not math.isfinite(end) or end <= start:
            raise ValueError('历史统计时间无效')
        history.append((start, end))
    windows.extend(history)
    if not sessions and not windows:
        from .period_overview import period_overview
        result = {'room_id': room_id, 'name': name, 'timezone': 'Asia/Shanghai',
                'sessions': [], 'days': [], 'periods': period_overview([], now=now, share_label=share_label),
                'warnings': warnings, 'updated_at': None}
        if share_label is not None:
            result['gift_share'] = {'label': share_label, 'percentage': None}
        return value_fields(result)
    earliest = min([a for a, _ in windows] + [epoch(s['start']) for s in sessions])
    raw_cmds = _HISTORY_RAW_COMMANDS if history else _ARCHIVE_RAW_COMMANDS
    gift_cmds = (('SEND_GIFT', 'SEND_GIFT_V2', 'COMBO_SEND', 'GUARD_BUY', 'SUPER_CHAT_MESSAGE', 'USER_TOAST_MSG_V2')
                 if share_label and warehouse_database else ('USER_TOAST_MSG_V2',))
    item_kinds = ('gift', 'entry') if history else ('gift',)
    source = read_source(Path(database), room_id, iso(earliest),
                         raw_commands=raw_cmds, optional_raw_commands=gift_cmds, item_json_kinds=item_kinds)
    if sources:
        # 历史库只读到截止前（多读一秒，再按精确边界过滤）。
        source = merge_sources(source, [(read_source(Path(item['database']), room_id, iso(earliest),
                                                     iso(item['until_epoch'] + 1),
                                                      raw_commands=raw_cmds, optional_raw_commands=gift_cmds,
                                                      item_json_kinds=item_kinds),
                                         item['since_epoch'], item['until_epoch']) for item in sources],
                               sources[-1]['until_epoch'])
    if history:
        # 早期归档可能只有原始进房报文；仅补足已授权历史窗口的缺失事件。
        from .danmaku import entry_message
        merged_history = merged_windows(history)
        hist_starts = [a for a, _ in merged_history]
        seen = {item.get('source_key') for kind, _, item in source['items'] if kind == 'entry'}
        for at, command, packet in source['raw']:
            if command not in ('INTERACT_WORD', 'INTERACT_WORD_V2'):
                continue
            stamp = epoch(at)
            h_idx = bisect_right(hist_starts, stamp) - 1
            if not (h_idx >= 0 and stamp <= merged_history[h_idx][1]):
                continue
            try:
                entry = entry_message({**packet, 'cmd': command}, received_utc=at)
            except (ValueError, TypeError, KeyError):
                warnings += 1
                continue
            if entry and entry['source_key'] not in seen:
                source['items'].append(('entry', at, entry))
                seen.add(entry['source_key'])
    from .archive_summary import summaries
    all_summaries = summaries(source, sessions)
    session_summaries = all_summaries if include_summaries else []
    # 场次卡片不再依赖旧快照的投入口径；直接复用同范围原子事件的结果价值。
    computed = {row['key']: row['metrics']['amount'] for row in all_summaries}
    for session in sessions:
        session['summary']['gift_amount_yuan'] = computed.get(session['key'])
    windows = merged_windows(windows)
    win_starts = [a for a, _ in windows]

    def observed(at):
        idx = bisect_right(win_starts, at) - 1
        return idx >= 0 and at <= windows[idx][1]

    # 已完成场次使用离线覆盖，其余场次使用当前转写覆盖；区间合并防止滑窗重复计时。
    live_windows = [(epoch(s['start']), epoch(s['end'])) for s in sessions if s['key'] not in offline_keys] + history
    for segment in source['segments']:
        if not usable_segment(segment):
            continue
        a, b = epoch(segment['start_utc']), epoch(segment['end_utc'])
        for lo, hi in live_windows:
            left, right = max(a, lo), min(b, hi)
            if left < right:
                coverage.append((left, right))
    coverage = merged_windows(coverage)
    days = {}
    for date in {date for session in sessions for date in session['dates']} | {
            date for start, end in history for date, _, _ in day_windows(start, end)}:
        days[date] = {'date': date, 'session_keys': [], 'observed_seconds': 0,
                                   'coverage_seconds': 0, 'danmaku': 0, 'entries': 0,
                                   'gift_count': 0, 'gift_amount_yuan': 0,
                                   'gift_count_unknown': 0, 'gift_amount_unknown': 0,
                                   'followers_change': None, 'followers_partial': False}
    for session in sessions:
        for date in session['dates']:
            days[date]['session_keys'].append(session['key'])
    for field, spans in [('observed_seconds', windows), ('coverage_seconds', coverage)]:
        for start, end in spans:
            for date, a, b in day_windows(start, end):
                days[date][field] += b - a

    observed_message_dates: set[str] = set()
    gift_items_only = []
    for kind, at, item in source['items']:
        stamp = epoch(at)
        if observed(stamp):
            date = _shanghai_date(stamp)
            observed_message_dates.add(date)
            if kind in ('danmaku', 'entry') and date in days:
                days[date]['danmaku' if kind == 'danmaku' else 'entries'] += 1
        if kind == 'gift':
            gift_items_only.append((kind, at, item))

    # Value against each owning session's full window before deduplicating the rollup.
    # Earlier sessions own an event in an overlap; synthetic history covers the rest.
    toasts = guard_toast_index(source['raw'])
    ordered_gifts = sorted(enumerate(gift_items_only), key=lambda pair: epoch(pair[1][1]))
    gift_stamps = [epoch(row[1]) for _, row in ordered_gifts]
    valued = {}
    full_sessions = sorted((epoch(row['start']), epoch(row['end']), row['key']) for row in sessions)
    fallback = [(lower, upper, '') for lower, upper in gift_scope_windows(sessions, windows, sources)]
    for lower, upper, _ in full_sessions + fallback:
        left, right = bisect_left(gift_stamps, lower), bisect_right(gift_stamps, upper)
        window = ordered_gifts[left:right]
        if not window or all(index in valued for index, _ in window):
            continue
        items = enrich_guard_orders(guard_toasts_between(toasts, lower, upper), [row for _, row in window])
        for (index, _), row in zip(window, items, strict=True):
            valued.setdefault(index, row)
    gift_items_only = list(unique_gift_items(valued[index] for index in sorted(valued)))
    share_amounts = {}
    unassigned_dates = set()
    if share_label and warehouse_database and any(item.get('identity_status') == 'unresolved'
                                                  for _, _, item in gift_items_only):
        from .warehouse_backfill import overlay_archive_gift_identities
        try:
            gift_items_only = overlay_archive_gift_identities(
                {'items': gift_items_only, 'raw': [row for row in source['raw']
                                                   if isinstance(row[2], dict) and row[2] and row[1] in gift_cmds]},
                Path(warehouse_database), gift_scope_windows(sessions, windows, sources),
                session_configs=session_configs,
            )['items']
        except (OSError, sqlite3.Error, ValueError, TypeError):
            warnings += 1
    for stamp, count, amount, uid, _ in gift_observations({'items': gift_items_only}, platform_uid=True, deduplicate=False):
        date = _shanghai_date(stamp)
        if observed(stamp) and date in days:
            day = days[date]
            day['gift_count'] += count or 0
            day['gift_count_unknown'] += count is None
            day['gift_amount_yuan'] += (amount or 0) / 1000
            day['gift_amount_unknown'] += amount is None
            if share_label is not None and amount is not None:
                if uid is None and amount > 0:
                    unassigned_dates.add(date)
                elif str(uid) in share_uids:
                    share_amounts[date] = share_amounts.get(date, 0) + amount / 1000

    points = []
    clubs = []
    watched = []
    for at, command, packet in source['raw']:
        stamp = epoch(at)
        is_obs = observed(stamp)
        if is_obs:
            observed_message_dates.add(_shanghai_date(stamp))
        if command == 'ROOM_REAL_TIME_MESSAGE_UPDATE' and isinstance(packet.get('data'), dict):
            data = packet['data']
            if nonnegative_integer(data.get('fans')) is not None:
                points.append((stamp, data['fans']))
            if is_obs and nonnegative_integer(data.get('fans_club')) is not None:
                clubs.append((stamp, data['fans_club']))
        elif command == 'WATCHED_CHANGE' and isinstance(packet.get('data'), dict):
            if nonnegative_integer(packet['data'].get('num')) is not None:
                watched.append((stamp, packet['data']['num']))
    points.sort()
    clubs.sort()
    watched.sort()
    point_epochs = [p[0] for p in points]
    watched_epochs = [w[0] for w in watched]

    # 每个场次分别求观察端点差，不把离线期间的粉丝变化归给下一场。
    sessions_by_key = {s['key']: (epoch(s['start']), epoch(s['end']), s) for s in sessions}
    for date, day in days.items():
        day_end = datetime.combine(datetime.fromisoformat(date).date() + timedelta(days=1), time(), ZONE).timestamp()
        day['watched_sessions'] = []
        for s_key in day['session_keys']:
            start, end, session = sessions_by_key[s_key]
            w_left = bisect_left(watched_epochs, start)
            w_right = min(bisect_right(watched_epochs, end), bisect_left(watched_epochs, day_end))
            last_watched = watched[w_right - 1] if w_right > w_left else None
            day['watched_sessions'].append({'key': session['key'], 'start': session['start'],
                'value': last_watched[1] if last_watched else None,
                'observed_at': iso(last_watched[0]) if last_watched else None})
        changes = []
        for start, end in windows:
            for d, a, b in day_windows(start, end):
                if d != date:
                    continue
                p_a = bisect_left(point_epochs, a)
                p_b = bisect_left(point_epochs, b)
                p_start = bisect_left(point_epochs, start)
                selected = points[p_a:p_b]
                prior_last = [points[p_a - 1]] if p_a > p_start else []
                values = prior_last + selected
                if len(values) >= 2:
                    changes.append(values[-1][1] - values[0][1])
                    day['followers_partial'] |= not prior_last and values[0][0] > a
                else:
                    day['followers_partial'] = True
        day['followers_change'] = sum(changes) if changes else None
        day['gift_amount_yuan'] = round(day['gift_amount_yuan'], 3)
        day['has_message_observations'] = date in observed_message_dates
        day['has_observations'] = day['coverage_seconds'] > 0 or day['has_message_observations']
        if not day['has_message_observations']:
            for field in ('danmaku', 'entries', 'gift_count', 'gift_amount_yuan'):
                day[field] = None
    closes = {}
    for at, value in clubs:
        closes[_shanghai_date(at)] = (at, value)
    previous = None
    for date in sorted(days):
        day = days[date]
        close = closes.get(date)
        day['fans_club_close'] = close[1] if close else None
        day['fans_club_close_at'] = iso(close[0]) if close else None
        # 与上一个有推送的日期比较，跨过下播期间，到期熄灭也计入变化。
        day['fans_club_change'] = close[1] - previous[1] if close and previous else None
        day['fans_club_change_since'] = previous[0] if close and previous else None
        if close:
            previous = (date, close[1])
    from .period_overview import overall_share, period_overview
    result = {'room_id': room_id, 'name': name, 'timezone': 'Asia/Shanghai',
            'sessions': sorted(sessions, key=lambda s: s['start'], reverse=True),
            'days': sorted(days.values(), key=lambda d: d['date'], reverse=True),
            'summaries': session_summaries, 'summary_source': 'recorded',
             'warnings': warnings, 'updated_at': iso(max([b for _, b in windows] +
                                                         [epoch(s['end']) for s in sessions]))}
    result['periods'] = period_overview(result['days'], now=now, share_amounts=share_amounts, share_label=share_label,
                                        unassigned_dates=unassigned_dates)
    if share_label is not None:
        result['gift_share'] = overall_share(result['days'], share_amounts, share_label,
                                             unassigned_dates=unassigned_dates)
    return value_fields(result)

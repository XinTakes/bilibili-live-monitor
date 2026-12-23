"""Opt-in identity backfill for already published single-session pages."""
import fcntl
import hashlib
import html
import json
import logging
import os
import posixpath
import re
import shlex
import subprocess
import tempfile
from collections import Counter
from contextlib import ExitStack
from datetime import datetime
from pathlib import Path
from urllib.parse import unquote, urlsplit
from zoneinfo import ZoneInfo

from . import warehouse_backfill as local_backfill
from .activity_summary import render_gifters
from .activity_table import render_rows, row_views
from .gift_identity_overrides import OVERRIDE_FILE, apply_gift_identity_overrides
from .live_share import atomic_json
from .live_share_control import load_config, source_at_cutoff, verify_snapshot
from .session_runner import read_remote_artifact, verify_remote
from .warehouse import session_sealed_for_warehouse
from .warehouse_backfill import (
    _atomic_write_bytes,
    _compute_final_artifacts,
    _load_blind_box_assignments,
    _recompute_summaries,
    assert_distinct_warehouse_path,
    overlay_session_danmaku_identities,
    overlay_session_gift_identities,
)
from .warehouse_protocol import clean_uname, is_masked_name, pos_int

FILES = ('index.html', 'snapshot.json')
# 旧候选按「公开页换名」规则生成，不能在新规则下续跑。
IDENTITY_PROJECTION = 2
ACCOUNTING = ('gift_count', 'gift_count_unknown', 'gift_amount_yuan', 'gift_amount_unknown')

# Compare at the write destination under a directory lock, not just at the CDN.
_REMOTE_INSTALL = '''
import ctypes, fcntl, hashlib, json, os, pathlib, shutil, sys, tempfile
root = pathlib.Path(sys.argv[1])
tx = json.load(sys.stdin)
if root.resolve(strict=True) != root:
    raise ValueError('noncanonical origin directory')
fd = os.open(root.parent, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
fcntl.flock(fd, fcntl.LOCK_EX)
try:
    names = ('index.html', 'snapshot.json')
    if root.resolve(strict=True) != root or set(p.name for p in root.iterdir()) != set(names):
        raise ValueError('unexpected origin directory')
    root_stat = root.stat()
    staged = pathlib.Path(tempfile.mkdtemp(prefix='.identity-', dir=root.parent))
    changed = False
    initial = {}
    for name in names:
        path = root / name
        if path.is_symlink() or not path.is_file():
            raise ValueError('invalid artifact')
        data = tx['files'][name].encode()
        current = hashlib.sha256(path.read_bytes()).hexdigest()
        initial[name] = current
        new = hashlib.sha256(data).hexdigest()
        if current not in {tx['before'][name], new}:
            raise ValueError('destination changed')
        changed |= current != new
        meta = path.stat()
        with (staged / name).open('xb') as temp:
            os.fchown(temp.fileno(), meta.st_uid, meta.st_gid)
            os.fchmod(temp.fileno(), meta.st_mode & 0o7777)
            temp.write(data)
            temp.flush()
            os.fsync(temp.fileno())
    if changed:
        os.chown(staged, root_stat.st_uid, root_stat.st_gid)
        os.chmod(staged, root_stat.st_mode & 0o7777)
        if (root.resolve(strict=True) != root or root.stat().st_ino != root_stat.st_ino
                or set(p.name for p in root.iterdir()) != set(names)
                or any(hashlib.sha256((root / n).read_bytes()).hexdigest() != initial[n] for n in names)):
            raise ValueError('destination changed while staging')
        lib = ctypes.CDLL(None, use_errno=True)
        if sys.platform == 'darwin':
            result = lib.renamex_np(os.fsencode(root), os.fsencode(staged), 2)
        else:
            result = lib.renameat2(-100, os.fsencode(root), -100, os.fsencode(staged), 2)
        if result:
            err = ctypes.get_errno()
            raise OSError(err, os.strerror(err))
finally:
    if 'staged' in locals():
        shutil.rmtree(staged)
    os.close(fd)
'''


def _publish(config, transaction):
    host, directory = config['remote'].split(':', 1)
    subprocess.run(['ssh', '-o', 'BatchMode=yes', '-o', 'ConnectTimeout=10', '--', host,
                    shlex.join(['python3', '-c', _REMOTE_INSTALL, directory.rstrip('/')])],
                   input=json.dumps({key: transaction[key] for key in ('before', 'files')}).encode(),
                   capture_output=True, check=True, timeout=45)


def _hash(data):
    return hashlib.sha256(data).hexdigest()


def _target_keys(config):
    host, _, directory = (config.get('remote') or '').partition(':')
    url = urlsplit(config.get('url') or '')
    # Different SSH aliases can target the same machine; conservatively reserve each directory path once.
    return (('ssh', posixpath.normpath('/' + directory.lstrip('/')) if host else None),
            ('https', url.hostname, url.port or 443, posixpath.normpath('/' + unquote(url.path).lstrip('/'))))


def _write_pending(path, data):
    with tempfile.NamedTemporaryFile(dir=path.parent, delete=False) as temp:
        try:
            temp.write(json.dumps(data, ensure_ascii=False).encode())
            temp.flush()
            os.fsync(temp.fileno())
            os.replace(temp.name, path)
        finally:
            Path(temp.name).unlink(missing_ok=True)


def _candidate_valid(config, staged, workflow):
    report = verify_snapshot(config, public_dir=staged, validation_only=True)
    if report['valid']:
        return True
    if workflow.get('stage') == 'attention':
        try:
            snap = json.loads((staged / 'snapshot.json').read_text())
        except (OSError, ValueError):
            return False
        if snap.get('phase') == 'live' and report.get('errors') == ['completed_page_still_live']:
            return True
    return False


def _patch_artifacts(page_text, snapshot, merged, cutoff):
    previous = snapshot['gift_summary']
    gifts, activity = _recompute_summaries(snapshot, merged, cutoff)
    for key in ('gift_count', 'gift_count_unknown', 'value_yuan', 'amount_unknown'):
        if len({round(sum(row.get(key, 0) for row in rows), 3)
                for rows in (gifts, previous)}) != 1:
            return 'skipped_accounting_mismatch', None
    for old, new in zip(snapshot['activity_summary'], activity, strict=True):
        if any(old.get(key) != new.get(key) for key in ACCOUNTING):
            return 'skipped_accounting_mismatch', None
    # Only take identity metrics from the recomputation; preserve existing time/amount rules.
    activity = [{**old, **{key: new[key] for key in ('gift_users', 'gift_users_unknown_events')}}
                for old, new in zip(snapshot['activity_summary'], activity, strict=True)]
    if previous == gifts and snapshot['activity_summary'] == activity:
        return 'unchanged', None
    try:
        page = _update_html(page_text, snapshot, gifts, activity)
    except (ValueError, StopIteration):
        return 'skipped_incompatible_html', None
    return 'patched', {
        'index.html': page,
        'snapshot.json': json.dumps({**snapshot, 'gift_summary': gifts, 'activity_summary': activity},
                                    ensure_ascii=False, separators=(',', ':')),
    }


def _apply(config, workflow, pending, transaction):
    workspace = pending.parent
    public = workspace / 'public'
    if transaction['target'] != [config['remote'], config['url']]:
        raise ValueError('发布地址已变化，不能自动续跑')
    if transaction['config_hash'] != _hash((workspace / 'config.json').read_bytes()):
        raise ValueError('配置已变化，不能自动续跑')
    local_before = transaction.get('local_before', transaction['before'])
    local_files = transaction.get('local_files', transaction['files'])
    for name in FILES:
        old_local = local_before[name]
        new_local = _hash(local_files[name].encode())
        if _hash((public / name).read_bytes()) not in {old_local, new_local}:
            raise ValueError('页面在回填后另有修改，不能自动覆盖')
        old_remote = transaction['before'][name]
        new_remote = _hash(transaction['files'][name].encode())
        remote = _hash(read_remote_artifact(config, name))
        if remote not in {old_remote, new_remote}:
            raise ValueError('远端页面已另有修改，不能自动覆盖')
    with tempfile.TemporaryDirectory(dir=workspace) as directory:
        staged_workspace = Path(directory)
        staged = staged_workspace / 'public'
        staged.mkdir()
        for name in FILES:
            (staged / name).write_bytes(transaction['files'][name].encode())
        if not _candidate_valid(config, staged, workflow):
            raise ValueError('候选页面未通过本地校验')
        if local_files != transaction['files']:
            staged_local = staged_workspace / 'local_public'
            staged_local.mkdir()
            for name in FILES:
                (staged_local / name).write_bytes(local_files[name].encode())
            if not verify_snapshot(config, public_dir=staged_local, validation_only=True)['valid']:
                raise ValueError('候选页面未通过本地校验')
        if any(transaction['before'][name] != _hash(transaction['files'][name].encode()) for name in FILES):
            _publish(config, transaction)
            verify_remote({**config, 'workspace': str(staged_workspace)})
    for name in FILES:
        if local_before[name] != _hash(local_files[name].encode()):
            _atomic_write_bytes(public / name, local_files[name].encode())
    if workflow.get('stage') != 'attention':
        workflow['final_artifacts'] = _compute_final_artifacts(workspace)
        atomic_json(workspace / 'workflow.json', workflow)
    pending.unlink()


def _replace_section(page, section_id, transform):
    pattern = re.compile(r'(<section id="' + section_id + r'"(?: data-activity-display="[23]")?>).*?</section>', re.S)
    result, count = pattern.subn(lambda match: transform(match.group()), page)
    if count != 1:
        raise ValueError('页面汇总区块不存在或重复')
    return result


def _users(row):
    return ('—' if row.get('gift_users') is None else
            str(row['gift_users']) + ('+' if row.get('gift_users_unknown_events') else ''))


def _period_title(row):
    if row.get('time_unknown'):
        return '—', '未分类／礼物事件时间不明'
    period = '–'.join(datetime.fromisoformat(row[k]).astimezone(ZoneInfo('Asia/Shanghai')).strftime('%H:%M:%S')
                      for k in ('start', 'end'))
    title = ((row['title'] or '歌名待确认') if row['kind'] == 'song' else
             '杂谈' if row['kind'] == 'talk' else '未分类／无内容记录')
    return period, title


def _update_html(page, previous, gifts, activity):
    if previous['gift_summary'] != gifts:
        page = _replace_section(page, 'gift-summary', lambda _: render_gifters(gifts))
    if previous['activity_summary'] == activity or previous.get('content_mode') == 'talk':
        return page

    def update(section):
        header = '<th>礼物数</th><th>金额（元）</th>'
        legacy = '送礼人数</th>' not in section and section.count(header) == 1
        if legacy:
            section = section.replace(header, '<th>礼物数</th><th>送礼人数</th><th>金额（元）</th>', 1)
        table = re.search(r'<tbody>(.*?)</tbody>', section, re.S)
        if table is None:
            raise ValueError('页面缺少活动表')
        old_rows = previous['activity_summary']
        if section.startswith('<section id="activity-summary" data-activity-display="3">'):
            if table[1] != render_rows(previous, old_rows):
                raise ValueError('页面和快照的区间表不一致')
            lo, hi = table.span(1)
            return section[:lo] + render_rows(previous, activity) + section[hi:]
        modern = section.startswith('<section id="activity-summary" data-activity-display="2">')
        old_views = row_views(previous, old_rows) if modern else ((*_period_title(r), False) for r in old_rows)
        new_views = (row_views(previous, ({**old, **new} for old, new in zip(old_rows, activity, strict=True)))
                     if modern else ((None, None, False) for _ in activity))
        rows = iter(zip(old_rows, activity, old_views, new_views, strict=True))

        def row(match):
            before, after, (period, title, hidden), (_, _, new_hidden) = next(rows)
            cells = list(re.finditer(r'<td(?: [^>]*)?>(.*?)</td>', match[0], re.S))
            if len(cells) != (6 if legacy else 7) or (not legacy and cells[4][1] != _users(before)):
                raise ValueError('页面和快照的区间人数不一致')
            if (tuple(html.unescape(re.sub(r'<[^>]+>', '', cell[1])) for cell in cells[:2]) != (period, title)
                    or match[0].startswith('<tr hidden>') != hidden):
                raise ValueError('页面和快照的区间身份不一致')
            if legacy:
                at = cells[4].start()
                return match[0][:at] + f'<td>{_users(after)}</td>' + match[0][at:]
            lo, hi = cells[4].span(1)
            updated = match[0][:lo] + _users(after) + match[0][hi:]
            return ('<tr hidden>' if new_hidden else '<tr>') + updated[updated.index('>') + 1:]

        body = re.sub(r'<tr(?: hidden)?>.*?</tr>', row, table[1], flags=re.S)
        if next(rows, None) is not None:
            raise ValueError('页面和快照的区间数量不一致')
        lo, hi = table.span(1)
        return section[:lo] + body + section[hi:]

    return _replace_section(page, 'activity-summary', update)


def _merged_gift_source(source, resolved):
    """已确认的账号带上数仓里的最新昵称；未解出的行保持采集原样。"""
    items = []
    for old, new in zip(source['items'], resolved['items'], strict=True):
        kind, _, data = new
        name = clean_uname(data.get('author'))
        if (kind == 'gift' and data.get('identity_status') == 'uid' and pos_int(data.get('sender_uid'))
                and not old[2].get('sender_hidden') and not data.get('sender_hidden')):
            items.append((kind, new[1], {**data, 'author': name if name and not is_masked_name(name)
                                          else '已识别观众'}))
        else:
            items.append(old)
    return {**source, 'items': items}


def _override_fingerprint(workspace):
    path = workspace / OVERRIDE_FILE
    return None if not path.is_file() else _hash(path.read_bytes())


def _session(workspace, warehouse, dictionary, execute, target, fallbacks=None):
    fallbacks = [] if fallbacks is None else fallbacks
    cfg_path = workspace / 'config.json'
    wf_path = workspace / 'workflow.json'
    if not cfg_path.is_file() or not wf_path.is_file():
        return 'skipped_missing_files'
    with ExitStack() as stack:
        if execute:
            try:
                for name in ('workflow.lock', 'publisher.lock'):
                    fd = os.open(workspace / name, os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW, 0o600)
                    stack.callback(os.close, fd)
                    fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                return 'skipped_locked'
        workflow = json.loads(wf_path.read_text())
        stage = workflow.get('stage')
        if stage not in ('completed', 'attention'):
            return 'skipped_not_completed'
        state_path = workspace / 'state.json'
        if stage == 'attention':
            if state_path.is_symlink():
                return 'skipped_workspace_mismatch'
            if not state_path.is_file():
                return 'skipped_missing_files'
            if not session_sealed_for_warehouse(workflow, json.loads(state_path.read_text())):
                return 'skipped_not_completed'
        config = load_config(cfg_path)
        if config.get('local_only') is not False or not config.get('remote') or not config.get('url'):
            return 'skipped_not_remote'
        if target != (config['remote'], config['url']):
            return 'skipped_target_changed'
        public = workspace / 'public'
        pending = workspace / 'identity_remote_pending.json'
        paths = [cfg_path, wf_path, state_path, pending, public, *(public / name for name in FILES)]
        if Path(config['workspace']).resolve() != workspace.resolve() or any(p.is_symlink() for p in paths):
            return 'skipped_workspace_mismatch'
        if not all((public / name).is_file() for name in FILES):
            return 'skipped_missing_files'
        if stage == 'attention' and not verify_snapshot(config, public_dir=public, validation_only=True)['valid']:
            return 'skipped_unverified'
        if pending.exists():
            transaction = json.loads(pending.read_text())
            if transaction.get('identity_projection') != IDENTITY_PROJECTION:
                return 'skipped_legacy_pending'
            if transaction.get('override_hash') != _override_fingerprint(workspace):
                return 'skipped_override_changed'
            if transaction.get('override_fallback'):
                fallbacks.append({'session': workspace.name, 'reason': 'invalid_override'})
            if not execute:
                return 'pending_publication'
            _apply(config, workflow, pending, transaction)
            return 'published'
        assert_distinct_warehouse_path(warehouse, [Path(config['database'])])
        _, cutoff, source = source_at_cutoff({**config, '_raw_identity_source': True})
        assignments = _load_blind_box_assignments(warehouse, config, cutoff)
        if assignments is None:
            return 'skipped_warehouse_window_mismatch'
        snapshot = json.loads((public / 'snapshot.json').read_text())
        names, md5, faces, crc_index = dictionary()
        resolved, _ = overlay_session_gift_identities(source, names, md5, faces, assignments)
        # 与本地分支同一条解析管线：gift 之后叠加匿名弹幕实名（结果不影响礼物汇总，保持口径一致）。
        resolved, _ = overlay_session_danmaku_identities(resolved, names, crc_index)
        # 公开页与私网页渲染同一份合并结果：昵称取自数仓，不再按场次筛名字。
        override_hash = _override_fingerprint(workspace)
        merged = _merged_gift_source(source, resolved)
        override_fallback = False
        try:
            merged = apply_gift_identity_overrides(merged, config, cutoff)
        except (OSError, KeyError, TypeError, ValueError):
            logging.getLogger(__name__).warning('人工归属未能应用，按自动归属继续：%s', workspace.name)
            override_fallback = True
            fallbacks.append({'session': workspace.name, 'reason': 'invalid_override'})
        local_bytes = {name: (public / name).read_bytes() for name in FILES}
        local_before = {name: _hash(data) for name, data in local_bytes.items()}
        local_status, local_files = _patch_artifacts(
            local_bytes['index.html'].decode(), snapshot, merged, cutoff,
        )
        if local_status in ('skipped_accounting_mismatch', 'skipped_incompatible_html'):
            return local_status
        if local_status == 'unchanged' and not (stage == 'attention' and execute):
            return 'unchanged'
        if not execute:
            return 'would_publish'
        if local_status == 'unchanged':
            local_files = {name: data.decode() for name, data in local_bytes.items()}
        before = local_before
        files = local_files
        extra_tx = {}
        if stage == 'attention':
            # 终审超时进入 attention 时，本地 public 可能已导出离线草稿而远端仍停留在直播末版；
            # 按远端现网副本独立就地修补送礼身份，不把未完成终审的本地草稿覆盖到公开页。
            remote_bytes = {name: read_remote_artifact(config, name) for name in FILES}
            remote_before = {name: _hash(data) for name, data in remote_bytes.items()}
            if remote_before == local_before:
                if local_status == 'unchanged':
                    return 'unchanged'
            else:
                remote_snap = json.loads(remote_bytes['snapshot.json'].decode())
                remote_html = remote_bytes['index.html'].decode()
                remote_status, remote_files = _patch_artifacts(remote_html, remote_snap, merged, cutoff)
                if remote_status in ('skipped_accounting_mismatch', 'skipped_incompatible_html'):
                    return remote_status
                if remote_status == 'unchanged':
                    if local_status == 'unchanged':
                        return 'unchanged'
                    remote_files = {'index.html': remote_html, 'snapshot.json': remote_bytes['snapshot.json'].decode()}
                before = remote_before
                files = remote_files
                extra_tx = {'local_before': local_before, 'local_files': local_files}
        transaction = {'identity_projection': IDENTITY_PROJECTION, 'target': [config['remote'], config['url']],
                       'override_hash': override_hash, 'override_fallback': override_fallback,
                       'before': before, 'files': files, **extra_tx,
                       'config_hash': _hash(cfg_path.read_bytes())}
        with tempfile.TemporaryDirectory(dir=workspace) as directory:
            staged_root = Path(directory)
            staged_remote = staged_root / 'remote'
            staged_remote.mkdir()
            for name, text in files.items():
                (staged_remote / name).write_bytes(text.encode())
            if not _candidate_valid(config, staged_remote, workflow):
                raise ValueError('候选页面未通过本地校验')
            if local_files != files:
                staged_local = staged_root / 'local'
                staged_local.mkdir()
                for name, text in local_files.items():
                    (staged_local / name).write_bytes(text.encode())
                if not verify_snapshot(config, public_dir=staged_local, validation_only=True)['valid']:
                    raise ValueError('候选页面未通过本地校验')
        _write_pending(pending, transaction)
        _apply(config, workflow, pending, transaction)
        return 'published'


def backfill_remote_pages(warehouse, roots, *, execute=False):
    """Scan existing roots; dry-run makes no writes or remote requests."""
    counts = Counter()
    failures = []
    fallbacks = []
    dictionary = None
    crc_index = None
    entries = []
    targets = Counter()

    def load_dictionary():
        nonlocal dictionary, crc_index
        if dictionary is None:
            dictionary = local_backfill._load_identity_dictionary(warehouse)
            crc_index = local_backfill._load_crc_index(warehouse)
        return (*dictionary, crc_index)

    for root in sorted({root.resolve() for root in roots}):
        for entry in sorted(root.iterdir()):
            if entry.is_symlink() or not entry.is_dir():
                continue
            try:
                cfg = entry / 'config.json'
                if not cfg.is_file() or cfg.is_symlink():
                    continue
                data = json.loads(cfg.read_text())
                if data.get('local_only') is not False:
                    continue
                target = _target_keys(data)
                targets.update(x for x in target if x[1])
                entries.append((entry, target, (data.get('remote'), data.get('url'))))
            except Exception as exc:
                counts['failed'] += 1
                failures.append({'session': entry.name, 'reason': type(exc).__name__})
    for entry, target, raw_target in entries:
        try:
            if any(targets[x] > 1 for x in target):
                counts['skipped_shared_destination'] += 1
                continue
            counts[_session(entry, warehouse, load_dictionary, execute, raw_target, fallbacks)] += 1
        except Exception as exc:
            counts['failed'] += 1
            failures.append({'session': entry.name, 'reason': type(exc).__name__})
    return {'counts': dict(counts), 'fallbacks': fallbacks, 'failures': failures}

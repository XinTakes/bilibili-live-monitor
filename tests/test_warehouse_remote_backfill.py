import json
import subprocess
import sys

import pytest

from bilibili_live_monitor import warehouse_remote_backfill as backfill
from bilibili_live_monitor.activity_summary import summarize_gifters
from bilibili_live_monitor.gift_identity_overrides import OVERRIDE_FILE
from bilibili_live_monitor.time_utils import epoch


def test_backfill_publishes_merged_names_including_names_known_from_other_sessions():
    old = [('gift', 't1', {'author': 'Visible Here', 'gift': {'sender_uid': '11'}}),
           ('gift', 't2', {'author': 'V***', 'identity_status': 'unresolved', 'gift': {}}),
           ('gift', 't3', {'author': 'V***', 'identity_status': 'unresolved', 'gift': {}}),
           ('gift', 't4', {'author': '神秘人', 'sender_hidden': True, 'gift': {}}),
           ('danmaku', 't5', {'author': 'Chat Only', 'sender_uid': '22'})]
    resolved = [old[0], ('gift', 't2', {'author': 'Global Name', 'sender_uid': '11', 'identity_status': 'uid'}),
                ('gift', 't3', {'author': 'Visible Here', 'sender_uid': '22', 'identity_status': 'uid'}),
                ('gift', 't4', {'author': 'Global Name', 'sender_uid': '11', 'identity_status': 'uid'}), old[4]]
    result = backfill._merged_gift_source({'items': old}, {'items': resolved})
    assert [item['author'] for _, _, item in result['items']] == [
        'Visible Here', 'Global Name', 'Visible Here', '神秘人', 'Chat Only',
    ]
    assert [item.get('sender_uid') for _, _, item in result['items']] == [None, '11', '22', None, '22']
    assert old[1][2]['author'] == 'V***' and 'sender_uid' not in old[1][2]


def _published_session(tmp_path, monkeypatch, source, resolved):
    start, end = '2026-01-01T00:00:00+00:00', '2026-01-01T01:00:00+00:00'
    cfg = {'workspace': str(tmp_path), 'room_id': '1', 'start_utc': start, 'database': str(tmp_path / 'source.db'),
           'local_only': False, 'remote': 'host:/archive/', 'url': 'https://example.test/archive/'}
    (tmp_path / 'config.json').write_text(json.dumps(cfg))
    (tmp_path / 'workflow.json').write_text('{"stage":"completed"}')
    public = tmp_path / 'public'
    public.mkdir()
    (public / 'index.html').write_text('<section id="gift-summary">Old</section>')
    (public / 'snapshot.json').write_text(json.dumps({'session_start': start, 'updated_at': end,
                                                      'gift_summary': summarize_gifters(source),
                                                      'activity_summary': []}))
    monkeypatch.setattr(backfill, 'load_config', lambda _: cfg)
    monkeypatch.setattr(backfill, 'source_at_cutoff', lambda _: ({}, epoch(end), source))
    monkeypatch.setattr(backfill, 'overlay_session_gift_identities', lambda *_args, **_kw: (resolved, {}))
    monkeypatch.setattr(backfill, '_load_blind_box_assignments', lambda *args: {})
    monkeypatch.setattr(backfill, 'verify_snapshot', lambda *args, **kw: {'valid': True})
    publications = []
    fallbacks = []

    def capture(_cfg, _workflow, pending, transaction):
        publications.append(transaction['files'])
        pending.unlink()

    monkeypatch.setattr(backfill, '_apply', capture)

    def run(execute=True):
        return backfill._session(tmp_path, tmp_path / 'warehouse.db', lambda: ({}, {}, {}, {}), execute,
                                 (cfg['remote'], cfg['url']), fallbacks)

    return run, publications, fallbacks


def test_published_page_and_snapshot_carry_the_same_merged_names(tmp_path, monkeypatch):
    gift = {'room_id': '1', 'gift': {'event_type': 'SEND_GIFT', 'event_id': 'example', 'batch_index': 0,
                                     'num': 1, 'price': 1000, 'coin_type': 'gold'}}
    source = {'items': [('gift', '2026-01-01T01:00:00+00:00', {**gift, 'author': 'A***', 'identity_status': 'unresolved'})]}
    resolved = {'items': [('gift', '2026-01-01T01:00:00+00:00',
                           {**gift, 'author': 'Known Elsewhere', 'sender_uid': '11', 'identity_status': 'uid'})]}
    run, publications, _ = _published_session(tmp_path, monkeypatch, source, resolved)
    assert run() == 'published'
    page = publications[0]['index.html']
    assert 'Known Elsewhere' in page and '已识别观众' not in page and 'A***' not in page
    rows = json.loads(publications[0]['snapshot.json'])['gift_summary']
    assert [row['name'] for row in rows] == ['Known Elsewhere'] and rows[0]['value_yuan'] == 1
    assert not (tmp_path / 'gift_identity_summary.json').exists()
    (tmp_path / 'public/index.html').write_text(page)
    (tmp_path / 'public/snapshot.json').write_text(publications[0]['snapshot.json'])
    assert run() == 'unchanged' and len(publications) == 1


def test_candidates_staged_under_the_old_name_rule_are_not_resumed(tmp_path, monkeypatch):
    source = resolved = {'items': []}
    run, _, _ = _published_session(tmp_path, monkeypatch, source, resolved)
    pending = tmp_path / 'identity_remote_pending.json'
    pending.write_text(json.dumps({'identity_projection': 1}))
    assert run() == 'skipped_legacy_pending'
    pending.write_text(json.dumps({'identity_projection': backfill.IDENTITY_PROJECTION, 'override_hash': None}))
    assert run(execute=False) == 'pending_publication' and pending.exists()
    (tmp_path / OVERRIDE_FILE).write_text('{}')
    assert run(execute=False) == 'skipped_override_changed' and pending.exists()


def test_interrupted_candidate_is_not_published_after_the_override_file_changes(tmp_path, monkeypatch):
    start, end = '2026-01-01T00:00:00+00:00', '2026-01-01T01:00:00+00:00'
    gift = {'room_id': '1', 'author': 'A***', 'identity_status': 'unresolved',
            'gift': {'event_type': 'SEND_GIFT', 'event_id': 'example', 'batch_index': 0,
                     'num': 1, 'price': 1000, 'coin_type': 'gold'}}
    item = ('gift', end, gift)
    found = ('gift', end, {**gift, 'author': 'Known', 'sender_uid': '11', 'identity_status': 'uid'})
    run, _, fallbacks = _published_session(tmp_path, monkeypatch, {'items': [item]}, {'items': [found]})
    attempts = []

    def apply(_cfg, _workflow, pending, transaction):
        attempts.append(transaction['files'])
        if len(attempts) == 1:
            raise OSError('interrupted')
        pending.unlink()

    monkeypatch.setattr(backfill, '_apply', apply)
    override = tmp_path / OVERRIDE_FILE
    override.write_text('{}')
    pending = tmp_path / 'identity_remote_pending.json'
    with pytest.raises(OSError):
        run()
    assert pending.is_file() and len(attempts) == 1 and 'Known' in attempts[0]['index.html']
    assert fallbacks == [{'session': tmp_path.name, 'reason': 'invalid_override'}]
    override.write_text(json.dumps({
        'schema_version': 1, 'room_id': '1', 'session_start': start, 'cutoff': end,
        'assignments': [{'uid': '11', 'name': 'Manual Name', 'transactions': [['example', 0]]}]}))
    assert run() == 'skipped_override_changed' and len(attempts) == 1
    pending.unlink()
    assert run() == 'published' and 'Manual Name' in attempts[1]['index.html']


def test_resumed_candidate_reports_the_automatic_fallback_again(tmp_path, monkeypatch):
    end = '2026-01-01T01:00:00+00:00'
    gift = {'room_id': '1', 'author': 'A***', 'identity_status': 'unresolved',
            'gift': {'event_type': 'SEND_GIFT', 'event_id': 'example', 'batch_index': 0,
                     'num': 1, 'price': 1000, 'coin_type': 'gold'}}
    item = ('gift', end, gift)
    found = ('gift', end, {**gift, 'author': 'Known', 'sender_uid': '11', 'identity_status': 'uid'})
    run, _, fallbacks = _published_session(tmp_path, monkeypatch, {'items': [item]}, {'items': [found]})
    (tmp_path / OVERRIDE_FILE).write_text('{}')
    attempts = []

    def apply(_cfg, _workflow, pending, transaction):
        attempts.append(transaction['files'])
        if len(attempts) == 1:
            raise OSError('interrupted')
        pending.unlink()

    monkeypatch.setattr(backfill, '_apply', apply)
    with pytest.raises(OSError):
        run()
    assert run() == 'published' and attempts[0] == attempts[1]
    assert fallbacks == [{'session': tmp_path.name, 'reason': 'invalid_override'}] * 2


def test_partial_upload_retries_without_overwriting_unrelated_remote(tmp_path, monkeypatch):
    cfg_path = tmp_path / 'config.json'
    cfg_path.write_text('{}')
    public = tmp_path / 'public'
    public.mkdir()
    config = {'remote': 'example:/published/', 'url': 'https://example.org/published/'}
    remote = {}
    for name in backfill.FILES:
        remote[name] = b'old'
        (public / name).write_bytes(b'old')
    transaction = {'target': list(config.values()), 'config_hash': backfill._hash(b'{}'),
                   'before': {name: backfill._hash(b'old') for name in backfill.FILES},
                   'files': {name: 'new' for name in backfill.FILES}}
    pending = tmp_path / 'identity_remote_pending.json'
    backfill._write_pending(pending, transaction)
    monkeypatch.setattr(backfill, 'read_remote_artifact', lambda _, name: remote[name])
    monkeypatch.setattr(backfill, 'verify_snapshot', lambda *a, **kw: {'valid': True, 'unpublished_songs': []})

    def upload(_, tx):
        remote['index.html'] = tx['files']['index.html'].encode()
        raise OSError('interrupted')

    monkeypatch.setattr(backfill, '_publish', upload)
    with pytest.raises(OSError):
        backfill._apply(config, {}, pending, transaction)
    assert pending.is_file() and (public / 'index.html').read_bytes() == b'old'
    remote['snapshot.json'] = b'newer operator change'
    with pytest.raises(ValueError, match='远端页面'):
        backfill._apply(config, {}, pending, transaction)
    remote['snapshot.json'] = b'old'
    monkeypatch.setattr(backfill, '_publish', lambda _, tx: remote.update({k: v.encode() for k, v in tx['files'].items()}))
    monkeypatch.setattr(backfill, 'verify_remote', lambda _: None)
    backfill._apply(config, {}, pending, transaction)
    assert not pending.exists()
    assert all((public / name).read_bytes() == b'new' for name in backfill.FILES)
    assert json.loads((tmp_path / 'workflow.json').read_text())['final_artifacts']['public/index.html']


def test_invalid_candidate_never_reaches_publisher(tmp_path, monkeypatch):
    (tmp_path / 'config.json').write_text('{}')
    public = tmp_path / 'public'
    public.mkdir()
    for name in backfill.FILES:
        (public / name).write_bytes(b'old')
    config = {'remote': 'example:/published/', 'url': 'https://example.org/published/'}
    transaction = {'target': list(config.values()), 'config_hash': backfill._hash(b'{}'),
                   'before': {name: backfill._hash(b'old') for name in backfill.FILES},
                   'files': {name: 'unverified' for name in backfill.FILES}}
    monkeypatch.setattr(backfill, 'read_remote_artifact', lambda *_: b'old')
    monkeypatch.setattr(backfill, 'verify_snapshot', lambda *a, **kw: {'valid': False})
    monkeypatch.setattr(backfill, '_publish', lambda *_: pytest.fail('must not publish'))
    with pytest.raises(ValueError, match='本地校验'):
        backfill._apply(config, {}, tmp_path / 'identity_remote_pending.json', transaction)
    assert all((public / name).read_bytes() == b'old' for name in backfill.FILES)


def test_origin_installer_refuses_changed_peer_before_replacing_either_file(tmp_path):
    tmp_path = tmp_path.resolve()
    (tmp_path / 'index.html').write_bytes(b'old')
    (tmp_path / 'snapshot.json').write_bytes(b'changed')
    tx = {'before': {name: backfill._hash(b'old') for name in backfill.FILES},
          'files': {name: 'new' for name in backfill.FILES}}
    args = [sys.executable, '-c', backfill._REMOTE_INSTALL, str(tmp_path)]
    payload = json.dumps(tx).encode()
    assert subprocess.run(args, input=payload, capture_output=True, check=False).returncode != 0
    assert (tmp_path / 'index.html').read_bytes() == b'old'
    (tmp_path / 'index.html').write_bytes(b'new')
    (tmp_path / 'snapshot.json').write_bytes(b'old')
    subprocess.run(args, input=payload, capture_output=True, check=True)
    assert all((tmp_path / name).read_bytes() == b'new' for name in backfill.FILES)


def test_origin_installer_refuses_ancestor_alias(tmp_path):
    real = tmp_path.resolve() / 'real'
    real.mkdir()
    directory = real / 'page'
    directory.mkdir()
    for name in backfill.FILES:
        (directory / name).write_bytes(b'old')
    alias = tmp_path.resolve() / 'alias'
    alias.symlink_to(real)
    tx = {'before': {name: backfill._hash(b'old') for name in backfill.FILES},
          'files': {name: 'new' for name in backfill.FILES}}
    proc = subprocess.run([sys.executable, '-c', backfill._REMOTE_INSTALL, str(alias / 'page')],
                          input=json.dumps(tx).encode(), capture_output=True, check=False)
    assert proc.returncode != 0 and b'noncanonical origin' in proc.stderr
    assert all((directory / name).read_bytes() == b'old' for name in backfill.FILES)


def test_html_only_changes_activity_user_cell():
    page = ('<nav><a href="/existing">back</a></nav><section id="activity-summary">'
            '<table><tbody><tr><td>08:00:00–08:01:00</td><td><a href="/song">song</a></td><td>0</td>'
            '<td>3</td><td>0+</td><td>10</td><td></td></tr></tbody></table></section>')
    before = {'gift_summary': [], 'activity_summary': [{'gift_users': 0, 'gift_users_unknown_events': 3,
              'kind': 'song', 'title': 'song', 'start': '2026-01-01T00:00:00+00:00',
              'end': '2026-01-01T00:01:00+00:00'}]}
    assert backfill._update_html(page, before, [], [{'gift_users': 1}]) == page.replace('<td>0+</td>', '<td>1</td>')
    with pytest.raises(ValueError, match='区间身份'):
        backfill._update_html(page.replace('>song<', '>other<'), before, [], [{'gift_users': 1}])
    legacy = page.replace('<td>0+</td>', '').replace('<tbody>', '<thead><tr><th>礼物数</th><th>金额（元）</th></tr></thead><tbody>')
    assert backfill._update_html(legacy, before, [], [{'gift_users': 1}]) == legacy.replace(
        '<td>10</td>', '<td>1</td><td>10</td>').replace('<th>金额（元）</th>', '<th>送礼人数</th><th>金额（元）</th>')


def test_unified_pass_skips_shared_destinations(tmp_path):
    import sqlite3

    from bilibili_live_monitor.warehouse_backfill import backfill_local_pages

    warehouse = tmp_path / 'wh.sqlite3'
    with sqlite3.connect(warehouse) as db:
        db.execute('CREATE TABLE dim_users(uid INTEGER PRIMARY KEY, uid_md5 TEXT, uid_crc32 TEXT,'
                   ' latest_uname TEXT, first_seen_ts REAL, last_seen_ts REAL)')
        db.execute('CREATE VIEW v_unique_face_uid AS SELECT NULL AS face_sha1, NULL AS uid WHERE 0')
    root = tmp_path / 'sessions'
    for name in ('a', 'b'):
        entry = root / name
        entry.mkdir(parents=True)
        (entry / 'config.json').write_text(json.dumps({
            'workspace': str(entry), 'local_only': False,
            'remote': 'host:/archive/', 'url': 'https://example.test/archive/'}))
    result = backfill_local_pages(warehouse, [root])
    assert result['counts']['skipped_shared_destination'] == 2
    assert result['progress']['candidates'] == 0
    assert result['progress']['budget_exhausted'] is False


def test_sealed_attention_remote_backfill_and_guards(tmp_path, monkeypatch):
    gift = {'room_id': '1', 'gift': {'event_type': 'SEND_GIFT', 'event_id': 'example_attn', 'batch_index': 0,
                                     'num': 1, 'price': 2000, 'coin_type': 'gold'}}
    source = {'items': [('gift', '2026-01-01T01:00:00+00:00', {**gift, 'author': 'B***', 'identity_status': 'unresolved'})]}
    resolved = {'items': [('gift', '2026-01-01T01:00:00+00:00',
                           {**gift, 'author': 'Unmasked Viewer', 'sender_uid': '22', 'identity_status': 'uid'})]}
    run, publications, _ = _published_session(tmp_path, monkeypatch, source, resolved)
    wf_raw = json.dumps({'stage': 'attention', 'last_error': 'timeout'})
    (tmp_path / 'workflow.json').write_text(wf_raw)

    # 1) 缺 state.json -> skipped_missing_files
    assert run() == 'skipped_missing_files'

    # 2) 未封口 state.phase=live -> skipped_not_completed
    (tmp_path / 'state.json').write_text(json.dumps({'phase': 'live'}))
    assert run() == 'skipped_not_completed'

    # 3) 已封口但快照校验不通过 -> skipped_unverified
    (tmp_path / 'state.json').write_text(json.dumps({'phase': 'completed', 'stop_intent': True}))
    with monkeypatch.context() as m:
        m.setattr(backfill, 'verify_snapshot', lambda *args, **kw: {'valid': False, 'errors': ['stale_or_incorrect_cutoff']})
        assert run() == 'skipped_unverified'

    # 4) 已封口且快照有效 -> 正常发布，且 _apply 不改写 attention 的 workflow.json
    public = tmp_path / 'public'
    monkeypatch.setattr(backfill, 'read_remote_artifact', lambda _, name: (public / name).read_bytes())
    assert run(execute=False) == 'would_publish'
    assert run(execute=True) == 'published'
    assert len(publications) == 1
    assert 'Unmasked Viewer' in publications[0]['index.html']

    # 验证真实 _apply 对 attention 场次不写 final_artifacts
    cfg = json.loads((tmp_path / 'config.json').read_text())
    tx = {'target': [cfg['remote'], cfg['url']],
          'config_hash': backfill._hash((tmp_path / 'config.json').read_bytes()),
          'before': {name: backfill._hash((public / name).read_bytes()) for name in backfill.FILES},
          'files': publications[0]}
    pending = tmp_path / 'identity_remote_pending.json'
    backfill._write_pending(pending, tx)
    monkeypatch.setattr(backfill, 'read_remote_artifact', lambda _, name: (public / name).read_bytes())
    monkeypatch.setattr(backfill, '_publish', lambda *_: None)
    monkeypatch.setattr(backfill, 'verify_remote', lambda *_: None)
    backfill._apply(cfg, json.loads(wf_raw), pending, tx)
    assert not pending.exists()
    assert (tmp_path / 'workflow.json').read_text() == wf_raw


def test_diverged_attention_remote_patches_live_origin_without_leaking_local_draft(tmp_path, monkeypatch):
    """终审超时进入 attention 且本地已导出草稿、远端仍为 live 版时，分别就地修补送礼身份而不泄露本地草稿。"""
    start, end = '2026-01-01T00:00:00+00:00', '2026-01-01T01:00:00+00:00'
    gift = {'room_id': '1', 'gift': {'event_type': 'SEND_GIFT', 'event_id': 'example_div', 'batch_index': 0,
                                     'num': 1, 'price': 2000, 'coin_type': 'gold'}}
    source = {'items': [('gift', end, {**gift, 'author': 'B***', 'identity_status': 'unresolved'})]}
    resolved = {'items': [('gift', end, {**gift, 'author': 'Unmasked Viewer', 'sender_uid': '22', 'identity_status': 'uid'})]}
    cfg = {'workspace': str(tmp_path), 'room_id': '1', 'start_utc': start, 'database': str(tmp_path / 'source.db'),
           'local_only': False, 'remote': 'host:/archive/', 'url': 'https://example.test/archive/'}
    (tmp_path / 'config.json').write_text(json.dumps(cfg))
    wf_raw = json.dumps({'stage': 'attention', 'last_error': 'timeout'})
    (tmp_path / 'workflow.json').write_text(wf_raw)
    (tmp_path / 'state.json').write_text(json.dumps({'phase': 'completed', 'stop_intent': True}))

    public = tmp_path / 'public'
    public.mkdir()
    local_snap = {'session_start': start, 'updated_at': end, 'phase': 'completed',
                  'gift_summary': summarize_gifters(source), 'activity_summary': [], 'activity': [{'song': '本地草稿曲'}]}
    (public / 'index.html').write_text('<main>本地草稿曲</main><section id="gift-summary">Old</section>')
    (public / 'snapshot.json').write_text(json.dumps(local_snap, ensure_ascii=False))

    remote_snap = {'session_start': start, 'updated_at': end, 'phase': 'live',
                   'gift_summary': summarize_gifters(source), 'activity_summary': [], 'activity': []}
    remote_store = {
        'index.html': b'<main>live origin</main><section id="gift-summary">Old</section>',
        'snapshot.json': json.dumps(remote_snap, ensure_ascii=False).encode(),
    }

    monkeypatch.setattr(backfill, 'load_config', lambda _: cfg)
    monkeypatch.setattr(backfill, 'source_at_cutoff', lambda _: ({}, epoch(end), source))
    monkeypatch.setattr(backfill, 'overlay_session_gift_identities', lambda *_a, **_kw: (resolved, {}))
    monkeypatch.setattr(backfill, '_load_blind_box_assignments', lambda *_: {})
    monkeypatch.setattr(backfill, 'read_remote_artifact', lambda _, name: remote_store[name])

    def fake_verify(_cfg, public_dir=None, validation_only=False):
        snap = json.loads((public_dir / 'snapshot.json').read_text())
        if snap.get('phase') == 'live':
            return {'valid': False, 'errors': ['completed_page_still_live']}
        return {'valid': True, 'errors': []}

    monkeypatch.setattr(backfill, 'verify_snapshot', fake_verify)
    monkeypatch.setattr(backfill, '_publish', lambda _, tx: remote_store.update(
        {k: v.encode() for k, v in tx['files'].items()}
    ))
    monkeypatch.setattr(backfill, 'verify_remote', lambda _: None)

    # 干跑不发远端请求
    with monkeypatch.context() as m:
        m.setattr(backfill, 'read_remote_artifact', lambda *_: pytest.fail('干跑不应读取远端'))
        assert backfill._session(
            tmp_path, tmp_path / 'warehouse.db', lambda: ({}, {}, {}, {}), False, (cfg['remote'], cfg['url']),
        ) == 'would_publish'

    assert backfill._session(
        tmp_path, tmp_path / 'warehouse.db', lambda: ({}, {}, {}, {}), True, (cfg['remote'], cfg['url']),
    ) == 'published'

    # 远端仅更新 gift_summary，仍保持 live 阶段且不泄露本地草稿曲
    published_snap = json.loads(remote_store['snapshot.json'].decode())
    assert published_snap['phase'] == 'live'
    assert published_snap['activity'] == []
    assert [r['name'] for r in published_snap['gift_summary']] == ['Unmasked Viewer']
    assert 'Unmasked Viewer' in remote_store['index.html'].decode()
    assert '本地草稿曲' not in remote_store['index.html'].decode()

    # 本地也同步更新 gift_summary，保留本地草稿结构且不动 workflow.json
    updated_local_snap = json.loads((public / 'snapshot.json').read_text())
    assert updated_local_snap['phase'] == 'completed'
    assert updated_local_snap['activity'] == [{'song': '本地草稿曲'}]
    assert [r['name'] for r in updated_local_snap['gift_summary']] == ['Unmasked Viewer']
    assert (tmp_path / 'workflow.json').read_text() == wf_raw

    # 再次运行直接 unchanged（零额外发布）
    assert backfill._session(
        tmp_path, tmp_path / 'warehouse.db', lambda: ({}, {}, {}, {}), True, (cfg['remote'], cfg['url']),
    ) == 'unchanged'


def test_diverged_attention_one_sided_changes_candidate_guards_and_pending_resume(tmp_path, monkeypatch):
    """覆盖：单边变更跳过无变更端写入、_candidate_valid 精确放行与拒绝、pending 续跑及双端乐观锁。"""
    start, end = '2026-01-01T00:00:00+00:00', '2026-01-01T01:00:00+00:00'
    gift = {'room_id': '1', 'gift': {'event_type': 'SEND_GIFT', 'event_id': 'example_one', 'batch_index': 0,
                                     'num': 1, 'price': 2000, 'coin_type': 'gold'}}
    source = {'items': [('gift', end, {**gift, 'author': 'B***', 'identity_status': 'unresolved'})]}
    resolved = {'items': [('gift', end, {**gift, 'author': 'Unmasked Viewer', 'sender_uid': '22', 'identity_status': 'uid'})]}
    cfg = {'workspace': str(tmp_path), 'room_id': '1', 'start_utc': start, 'database': str(tmp_path / 'source.db'),
           'local_only': False, 'remote': 'host:/archive/', 'url': 'https://example.test/archive/'}
    (tmp_path / 'config.json').write_text(json.dumps(cfg))
    (tmp_path / 'workflow.json').write_text(json.dumps({'stage': 'attention'}))
    (tmp_path / 'state.json').write_text(json.dumps({'phase': 'completed', 'stop_intent': True}))

    public = tmp_path / 'public'
    public.mkdir()
    # 1) _candidate_valid 精确放行与负向拒绝
    (public / 'snapshot.json').write_text(json.dumps({'phase': 'live'}))
    monkeypatch.setattr(backfill, 'verify_snapshot', lambda *a, **kw: {'valid': False, 'errors': ['completed_page_still_live']})
    assert backfill._candidate_valid(cfg, public, {'stage': 'attention'}) is True
    assert backfill._candidate_valid(cfg, public, {'stage': 'completed'}) is False
    (public / 'snapshot.json').write_text(json.dumps({'phase': 'completed'}))
    assert backfill._candidate_valid(cfg, public, {'stage': 'attention'}) is False
    (public / 'snapshot.json').write_text(json.dumps({'phase': 'live'}))
    monkeypatch.setattr(
        backfill, 'verify_snapshot',
        lambda *a, **kw: {'valid': False, 'errors': ['completed_page_still_live', 'private_field:uid']},
    )
    assert backfill._candidate_valid(cfg, public, {'stage': 'attention'}) is False

    # 2) 本地已是最新(unchanged)，但远端 live 仍滞后 -> 仅修补远端，不改本地草稿
    merged = backfill._merged_gift_source(source, resolved)
    local_snap_done = {'session_start': start, 'updated_at': end, 'phase': 'completed',
                       'gift_summary': summarize_gifters(merged), 'activity_summary': [], 'activity': [{'song': '草稿'}]}
    local_html_done = '<main>草稿</main>' + backfill.render_gifters(local_snap_done['gift_summary'])
    (public / 'index.html').write_text(local_html_done)
    (public / 'snapshot.json').write_text(json.dumps(local_snap_done, ensure_ascii=False))
    local_before_bytes = {n: (public / n).read_bytes() for n in backfill.FILES}

    remote_snap_old = {'session_start': start, 'updated_at': end, 'phase': 'live',
                       'gift_summary': summarize_gifters(source), 'activity_summary': [], 'activity': []}
    remote_store = {
        'index.html': b'<main>live origin</main><section id="gift-summary">Old</section>',
        'snapshot.json': json.dumps(remote_snap_old, ensure_ascii=False).encode(),
    }
    monkeypatch.setattr(backfill, 'load_config', lambda _: cfg)
    monkeypatch.setattr(backfill, 'source_at_cutoff', lambda _: ({}, epoch(end), source))
    monkeypatch.setattr(backfill, 'overlay_session_gift_identities', lambda *_a, **_kw: (resolved, {}))
    monkeypatch.setattr(backfill, '_load_blind_box_assignments', lambda *_: {})
    monkeypatch.setattr(backfill, 'read_remote_artifact', lambda _, name: remote_store[name])
    monkeypatch.setattr(
        backfill, 'verify_snapshot',
        lambda _c, public_dir=None, validation_only=False: (
            {'valid': False, 'errors': ['completed_page_still_live']}
            if json.loads((public_dir / 'snapshot.json').read_text()).get('phase') == 'live'
            else {'valid': True, 'errors': []}
        ),
    )
    pub_calls = []
    monkeypatch.setattr(backfill, '_publish', lambda _, tx: (
        pub_calls.append(tx), remote_store.update({k: v.encode() for k, v in tx['files'].items()}),
    ))
    monkeypatch.setattr(backfill, 'verify_remote', lambda _: None)

    assert backfill._session(
        tmp_path, tmp_path / 'warehouse.db', lambda: ({}, {}, {}, {}), True, (cfg['remote'], cfg['url']),
    ) == 'published'
    assert len(pub_calls) == 1
    assert [r['name'] for r in json.loads(remote_store['snapshot.json'].decode())['gift_summary']] == ['Unmasked Viewer']
    assert all((public / n).read_bytes() == local_before_bytes[n] for n in backfill.FILES)

    # 3) 远端已是最新(unchanged)，但本地滞后 -> 不调用 _publish，直接更新本地
    local_snap_old = {**local_snap_done, 'gift_summary': summarize_gifters(source)}
    (public / 'index.html').write_text('<main>草稿</main><section id="gift-summary">Old</section>')
    (public / 'snapshot.json').write_text(json.dumps(local_snap_old, ensure_ascii=False))
    pub_calls.clear()
    assert backfill._session(
        tmp_path, tmp_path / 'warehouse.db', lambda: ({}, {}, {}, {}), True, (cfg['remote'], cfg['url']),
    ) == 'published'
    assert pub_calls == []
    assert [r['name'] for r in json.loads((public / 'snapshot.json').read_text())['gift_summary']] == ['Unmasked Viewer']

    # 4) 分叉 pending 续跑与双端乐观锁拦截
    (public / 'index.html').write_text('<main>草稿</main><section id="gift-summary">Old</section>')
    (public / 'snapshot.json').write_text(json.dumps(local_snap_old, ensure_ascii=False))
    remote_store['index.html'] = b'<main>live origin</main><section id="gift-summary">Old</section>'
    remote_store['snapshot.json'] = json.dumps(remote_snap_old, ensure_ascii=False).encode()
    with monkeypatch.context() as m:
        m.setattr(backfill, '_publish', lambda *_: (_ for _ in ()).throw(OSError('interrupted')))
        with pytest.raises(OSError):
            backfill._session(
                tmp_path, tmp_path / 'warehouse.db', lambda: ({}, {}, {}, {}), True, (cfg['remote'], cfg['url']),
            )
    pending = tmp_path / 'identity_remote_pending.json'
    assert pending.is_file()
    # 本地文件被篡改 -> 拦截
    saved_local_html = (public / 'index.html').read_bytes()
    (public / 'index.html').write_bytes(b'tampered local')
    with pytest.raises(ValueError, match='页面在回填后另有修改'):
        backfill._session(
            tmp_path, tmp_path / 'warehouse.db', lambda: ({}, {}, {}, {}), True, (cfg['remote'], cfg['url']),
        )
    (public / 'index.html').write_bytes(saved_local_html)
    # 远端文件被篡改 -> 拦截
    saved_remote_html = remote_store['index.html']
    remote_store['index.html'] = b'tampered remote'
    with pytest.raises(ValueError, match='远端页面已另有修改'):
        backfill._session(
            tmp_path, tmp_path / 'warehouse.db', lambda: ({}, {}, {}, {}), True, (cfg['remote'], cfg['url']),
        )
    remote_store['index.html'] = saved_remote_html
    # 恢复后正常续跑完成并清理 pending
    assert backfill._session(
        tmp_path, tmp_path / 'warehouse.db', lambda: ({}, {}, {}, {}), True, (cfg['remote'], cfg['url']),
    ) == 'published'
    assert not pending.exists()

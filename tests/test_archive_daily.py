import json
import sys
import threading
from concurrent.futures import ThreadPoolExecutor

import pytest
from test_recording_archive import accepted, fixture, snapshot

from bilibili_live_monitor import archive_daily as daily
from bilibili_live_monitor import recording_archive as archive


def test_dry_run_never_creates_locks_reports_or_media(tmp_path, monkeypatch):
    root, _, _ = fixture(tmp_path)
    before = snapshot(tmp_path)
    monkeypatch.setattr(archive, 'encode', lambda *_: pytest.fail('dry run encoded'))
    result = daily.run([root], trash_originals=True, report_dir=tmp_path / 'reports')
    assert result['planned'] == 1 and result['read_only']
    assert snapshot(tmp_path) == before


def test_shared_source_with_unfinished_or_conflicting_session_is_skipped(tmp_path):
    root, _, row = fixture(tmp_path)
    other = root / 'two'
    (other / 'offline').mkdir(parents=True)
    (other / 'workflow.json').write_text('{"stage":"offline_review"}')
    manifest = other / 'offline/manifest.json'
    manifest.write_text(json.dumps({'rows': [row]}))
    assert daily.plan([root])[0]['reason'] == 'referenced_by_unfinished_session'
    (other / 'workflow.json').write_text('{"stage":"completed"}')
    manifest.write_text(json.dumps({'rows': [{**row, 'sha256': 'different'}]}))
    assert daily.plan([root])[0]['reason'] == 'conflicting_source_identity'


def test_two_workers_deduplicate_roots_hold_all_locks_and_resume(tmp_path, monkeypatch):
    root, source, row = fixture(tmp_path / 'a')
    other, source2, row2 = fixture(tmp_path / 'b')
    barrier = threading.Barrier(2)
    seen = []

    def encode(item, locks):
        assert len(locks) == 2
        for directory in (root, other):
            with pytest.raises(BlockingIOError):
                with archive.writer_lock(directory):
                    pass
        barrier.wait(timeout=5)
        seen.append(item['source'])
        accepted(source if item['source'] == str(source) else source2,
                 row if item['source'] == str(source) else row2)
        return {'source': item['source'], 'status': 'archived'}

    monkeypatch.setattr(archive, 'encode', encode)
    monkeypatch.setattr(archive, 'no_writer', lambda *_: None)
    monkeypatch.setattr(archive, 'verify_output', lambda *_: {})
    # 模拟系统Trash，验证实际cleanup及其记录；不触碰用户废纸篓。
    monkeypatch.setattr(archive, 'command', lambda args: __import__('pathlib').Path(args[1]).unlink())
    reports = tmp_path / 'reports'
    result = daily.run([root, other, root], execute=True, report_dir=reports, trash_originals=True)
    assert result['complete'] and result['counts'] == {'trashed': 2}
    assert len(seen) == 2 and not source.exists() and not source2.exists()
    assert json.loads((reports / 'latest.json').read_text()) == result
    result = daily.run([root, other], execute=True, report_dir=reports, trash_originals=True)
    assert result['planned'] == 0 and result['done'] == 0


def test_per_file_failure_preserves_original_and_other_files_continue(tmp_path, monkeypatch):
    root, source, _ = fixture(tmp_path / 'a')
    other, source2, row2 = fixture(tmp_path / 'b')

    def encode(item, locks):
        if item['source'] == str(source):
            raise ValueError('unsupported')
        accepted(source2, row2)
        return {'source': str(source2), 'status': 'archived'}

    monkeypatch.setattr(archive, 'encode', encode)
    result = daily.run([root, other], execute=True, report_dir=tmp_path / 'reports')
    assert result['complete'] and result['counts'] == {'failed': 1, 'archived': 1}
    assert source.exists() and source2.exists()


def test_batch_keeps_preceding_original_until_dependent_worker_finishes(tmp_path, monkeypatch):
    root, first, first_row = fixture(tmp_path / 'a')
    other, later, later_row = fixture(tmp_path / 'b')
    first_done = threading.Event()
    process = daily.process

    def encode(item, locks):
        if item['source'] == str(first):
            accepted(first, first_row)
        else:
            assert first_done.wait(timeout=5)
            first.read_bytes()  # A later segment may still open a preceding original.
            accepted(later, later_row)
        return {'source': item['source'], 'status': 'archived'}

    def track_process(item, locks, *, trash_originals):
        outcome = process(item, locks, trash_originals=trash_originals)
        if item['source'] == str(first):
            first_done.set()
        return outcome

    monkeypatch.setattr(daily, 'process', track_process)
    monkeypatch.setattr(archive, 'encode', encode)
    monkeypatch.setattr(archive, 'no_writer', lambda *_: None)
    monkeypatch.setattr(archive, 'verify_output', lambda *_: {})
    monkeypatch.setattr(archive, 'command', lambda args: __import__('pathlib').Path(args[1]).unlink())
    result = daily.run([root, other], execute=True, workers=2, trash_originals=True,
                       report_dir=tmp_path / 'reports')
    assert result['complete'] and result['counts'] == {'trashed': 2}
    assert not first.exists() and not later.exists()


def test_corrupt_archive_never_trashed(tmp_path, monkeypatch):
    root, source, row = fixture(tmp_path)
    accepted(source, row)
    monkeypatch.setattr(archive, 'no_writer', lambda *_: None)
    monkeypatch.setattr(archive, 'verify_output', lambda *_: (_ for _ in ()).throw(ValueError('broken')))
    monkeypatch.setattr(archive, 'command', lambda *_: pytest.fail('trashed corrupt archive'))
    result = daily.run([root], execute=True, report_dir=tmp_path / 'reports', trash_originals=True)
    assert result['counts'] == {'failed': 1} and source.exists()


def test_changed_shared_workflow_checked_before_cleanup(tmp_path, monkeypatch):
    root, source, row = fixture(tmp_path)
    accepted(source, row)
    item = daily.plan([root])[0]
    (root / 'one/workflow.json').write_text('{"stage":"live"}')
    monkeypatch.setattr(archive, 'command', lambda *_: pytest.fail('trashed live session'))
    result = daily.process(item, (), trash_originals=True)
    assert result['status'] == 'failed' and source.exists()


def test_overlap_does_not_launch_work(tmp_path, monkeypatch):
    root, _, _ = fixture(tmp_path)
    monkeypatch.setattr(archive, 'encode', lambda *_: pytest.fail('overlap encoded'))
    with archive.writer_lock(root), ThreadPoolExecutor() as pool:
        task = pool.submit(daily.run, [root], execute=True, report_dir=tmp_path / 'reports')
        with pytest.raises(BlockingIOError):
            task.result()
    assert not (tmp_path / 'reports').exists()


def test_five_workers_really_overlap_and_bound_concurrency(tmp_path, monkeypatch):
    root, _, _ = fixture(tmp_path)
    items = [{'source': str(index), 'action': 'encode', 'source_stat': {'size': 1}} for index in range(10)]
    monkeypatch.setattr(daily, 'plan', lambda _: items)
    barrier = threading.Barrier(5)
    mutex = threading.Lock()
    active = peak = 0

    def process(item, locks, *, trash_originals):
        nonlocal active, peak
        with mutex:
            active += 1
            peak = max(peak, active)
        barrier.wait(timeout=5)
        with mutex:
            active -= 1
        return {'source': item['source'], 'status': 'archived'}

    monkeypatch.setattr(daily, 'process', process)
    result = daily.run([root], execute=True, workers=5, report_dir=tmp_path / 'reports')
    assert peak == 5 and active == 0
    assert result['counts'] == {'archived': 10} and result['workers'] == 5


@pytest.mark.parametrize('workers', [0, 6, -1])
def test_reject_workers_outside_capacity(tmp_path, workers):
    with pytest.raises(ValueError, match='1至5'):
        daily.run([tmp_path], workers=workers)


def test_hourly_cli_skips_lock_contention_without_starting_work(tmp_path, monkeypatch, capsys):
    root, source, _ = fixture(tmp_path)
    monkeypatch.setattr(sys, 'argv', ['archive_daily', '--sessions-root', str(root), '--workers', '5',
                                    '--execute', '--report-dir', str(tmp_path / 'reports')])
    with archive.writer_lock(root):
        assert daily.main() == 0
    assert json.loads(capsys.readouterr().out) == {'skipped': True, 'reason': 'archive_writer_busy'}
    assert source.exists() and not (tmp_path / 'reports').exists()


def test_cli_does_not_hide_non_lock_io_failures(tmp_path, monkeypatch):
    monkeypatch.setattr(sys, 'argv', ['archive_daily', '--sessions-root', str(tmp_path)])
    monkeypatch.setattr(daily, 'run', lambda *_a, **_k: (_ for _ in ()).throw(BlockingIOError('report IO')))
    with pytest.raises(BlockingIOError, match='report IO'):
        daily.main()

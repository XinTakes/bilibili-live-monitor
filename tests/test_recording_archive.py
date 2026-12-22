import argparse
import hashlib
import json
import os
import subprocess
import time
from types import SimpleNamespace

import pytest

from bilibili_live_monitor import archive_daily, offline_asr, session_backfill, session_offline
from bilibili_live_monitor import archive_media as media
from bilibili_live_monitor import recording_archive as archive
from bilibili_live_monitor.live_share import epoch


def fixture(tmp_path, *, stage='completed'):
    root = tmp_path / 'sessions'
    scene = root / 'one'
    scene.mkdir(parents=True)
    source = tmp_path / 'recordings' / '123456' / 'abcdef-20260101T000000Z-abcd-00000.mkv'
    source.parent.mkdir(parents=True)
    source.write_bytes(b'original video')
    os.utime(source, (time.time() - 60, time.time() - 60))
    row = {'path': str(source), **media.file_stat(source), 'sha256': hashlib.sha256(source.read_bytes()).hexdigest(),
           'duration_sec': 3, 'sealed': 'sealed_readable', 'room_id': '123456', 'name': source.name}
    (scene / 'config.json').write_text(json.dumps({'recording_root': str(source.parent)}))
    (scene / 'workflow.json').write_text(json.dumps({'stage': stage}))
    (scene / 'offline').mkdir()
    (scene / 'offline/manifest.json').write_text(json.dumps({'rows': [row]}))
    return root, source, row


def accepted(source, row):
    target = media.archive_path(source)
    target.parent.mkdir()
    target.write_bytes(b'hevc')
    saved = {'status': 'archived', 'source': str(source), 'source_stat': media.file_stat(source),
             'output': str(target), 'output_stat': media.file_stat(target), 'legacy_row': row,
             'source_info': {'timestamp_max_adjustment_us': 0}}
    media.receipt_path(source).write_text(json.dumps(saved))
    return target


def args(root, action='plan', **kwargs):
    return argparse.Namespace(action=action, sessions_root=root, session=[], max_files=1,
                              execute=False, permanent=False, **kwargs)


@pytest.mark.parametrize('message', [b'Input buffer exhausted before END element found', b'invalid band type', b'Number of bands (15) exceeds limit (14).'])
def test_frame_probe_retains_aac_decode_corruption(monkeypatch, tmp_path, message):
    monkeypatch.setattr(archive, 'command', lambda *_: SimpleNamespace(
        stderr=b'[aac @ 0x01] ' + message + b'\n', stdout=b'{}'))
    with pytest.raises(archive.ArchiveSkip) as skipped:
        archive.probe(tmp_path / 'input.mkv', frames=True)
    assert skipped.value.reason == 'source_decode_error'
    assert skipped.value.warning


@pytest.mark.parametrize('returncode,stderr,expected', [
    (183, b'[vist#0:0/h264] [dec:h264 @ 0x01] corrupt decoded frame', 'skipped'),
    (183, b'[dec:h264] corrupt decoded frame\nNo space left on device', 'failed'),
    (183, b'[out#0/mp4] Invalid data found when processing input', 'failed'),
    (1, b'[hevc_videotoolbox] Error while opening encoder', 'failed'),
    (-9, b'[dec:h264] corrupt decoded frame', 'failed'),
])
def test_daily_retention_requires_input_damage(tmp_path, monkeypatch, returncode, stderr, expected):
    root, source, _ = fixture(tmp_path)
    item = archive.inventory(root)[0]

    def failing_command(*_args, **_kwargs):
        raise subprocess.CalledProcessError(returncode, 'ffmpeg', stderr=stderr)

    monkeypatch.setattr(archive, 'command', failing_command)
    monkeypatch.setattr(archive, '_encode', lambda *_args, **_kwargs: archive.transcode(['ffmpeg']))
    result = archive_daily.process(item, (), trash_originals=True)
    assert result['status'] == expected
    assert source.read_bytes() == b'original video'
    assert not media.receipt_path(source).exists()
    assert archive.skip_path(source).exists() == (expected == 'skipped')
    if expected == 'skipped':
        assert result['warning']
        assert archive.inventory(root)[0]['reason'] == 'source_decode_error'


def snapshot(root):
    return {str(p.relative_to(root)): p.read_bytes() for p in root.rglob('*') if p.is_file()}


@pytest.mark.parametrize('action', ['inspect', 'plan', 'run', 'cleanup'])
def test_preview_is_read_only(tmp_path, monkeypatch, action):
    root, _, _ = fixture(tmp_path)
    before = snapshot(tmp_path)
    monkeypatch.setattr(archive, 'command', lambda *_a, **_k: pytest.fail('preview started process'))
    assert archive.main(args(root, action)) == 0
    assert snapshot(tmp_path) == before


def test_completed_source_can_be_replaced_and_archived(tmp_path):
    root, source, _ = fixture(tmp_path, stage='live')
    assert archive.inventory(root) == []
    (root / 'one/workflow.json').write_text('{"stage":"completed"}')
    source.write_bytes(b'changed')
    item = archive_daily.plan([root])[0]
    assert item['action'] == 'encode'
    assert item['source_stat'] == media.file_stat(source)
    assert item['legacy_row']['size'] != item['source_stat']['size']
    target = accepted(source, item['legacy_row'])
    assert media.archived_input(item['legacy_row']) == target
    assert archive.inventory(root)[0]['action'] == 'archived'
    receipt_path = media.receipt_path(source)
    saved = json.loads(receipt_path.read_text())
    saved['input_sha256'] = archive.source_digest(source)
    receipt_path.write_text(json.dumps(saved))
    source.unlink()
    offline_asr._verify_identity({**item['legacy_row'], **saved['source_stat'], 'sha256': saved['input_sha256']})
    offline_asr._verify_identity(item['legacy_row'])
    assert archive.inventory(root)[0]['action'] == 'archived'
    assert archive.inventory(root)[0]['source_stat']['size'] == item['legacy_row']['size']


def test_replacement_invalidates_skip_even_with_preserved_mtime(tmp_path, monkeypatch):
    root, source, _ = fixture(tmp_path)
    monkeypatch.setattr(archive, 'no_writer', lambda _: None)
    item = archive.inventory(root)[0]
    archive.retain_original(item, archive.ArchiveSkip('source_decode_error', 'bad AAC', warning=True))
    assert archive.inventory(root)[0]['action'] == 'skip'
    replacement = source.with_suffix('.repaired')
    replacement.write_bytes(b'repaired video')
    stamp = source.stat().st_mtime_ns
    os.utime(replacement, ns=(stamp, stamp))
    replacement.replace(source)
    assert archive.inventory(root)[0]['action'] == 'encode'
    with pytest.raises(ValueError, match='原片改变'):
        archive.check_source(item)


def test_archive_does_not_follow_symlink_to_another_recording(tmp_path):
    root, source, _ = fixture(tmp_path)
    other = source.with_name('other.mkv')
    source.rename(other)
    source.symlink_to(other)
    item = archive_daily.plan([root])[0]
    assert (item['action'], item['reason']) == ('skip', 'symlink_source')


def test_archive_fallback_preserves_original_identity_and_scan(tmp_path, monkeypatch):
    root, source, row = fixture(tmp_path)
    target = accepted(source, row)
    source.unlink()
    monkeypatch.setattr(offline_asr, '_sha256', lambda _: pytest.fail('archive computed hash'))
    offline_asr._verify_identity(row)
    assert media.resolve_media(source) == target
    assert offline_asr.probe(source.parent, source)['sha256'] == row['sha256']
    assert media.source_paths(source.parent, {'.mkv'}) == [source]
    assert archive.inventory(root)[0]['action'] == 'archived'


def test_existing_changed_original_does_not_hide_behind_archive(tmp_path):
    _, source, row = fixture(tmp_path)
    accepted(source, row)
    source.write_bytes(b'changed original')
    with pytest.raises(ValueError, match='素材已变化'):
        offline_asr._verify_identity(row)


def test_changed_output_refuses_fallback(tmp_path):
    _, source, _ = fixture(tmp_path)
    target = accepted(source, {})
    source.unlink()
    target.write_bytes(b'tampered output')
    with pytest.raises(ValueError, match='归档副本'):
        media.resolve_media(source)


def test_cleanup_rechecks_before_deleting(tmp_path, monkeypatch):
    root, source, row = fixture(tmp_path)
    accepted(source, row)
    item = archive.inventory(root)[0]
    monkeypatch.setattr(archive, 'no_writer', lambda _: None)
    monkeypatch.setattr(archive, 'verify_output', lambda *_: (_ for _ in ()).throw(ValueError('broken')))
    with pytest.raises(ValueError, match='broken'):
        archive.cleanup(item, permanent=True)
    assert source.exists()
    monkeypatch.setattr(archive, 'verify_output', lambda *_: {})
    result = archive.cleanup(item, permanent=True)
    assert result['status'] == 'deleted'
    assert not source.exists()
    assert media.resolve_media(source).is_file()


def test_cleanup_does_not_trash_replacement_during_validation(tmp_path, monkeypatch):
    root, source, row = fixture(tmp_path)
    accepted(source, row)
    item = archive.inventory(root)[0]
    monkeypatch.setattr(archive, 'no_writer', lambda _: None)

    def replace_during_verify(*_):
        replacement = source.with_suffix('.repaired')
        replacement.write_bytes(b'repaired video')
        stamp = source.stat().st_mtime_ns
        os.utime(replacement, ns=(stamp, stamp))
        replacement.replace(source)

    monkeypatch.setattr(archive, 'verify_output', replace_during_verify)
    monkeypatch.setattr(archive, 'command', lambda *_: pytest.fail('trashed a replacement'))
    with pytest.raises(ValueError, match='原片改变'):
        archive.cleanup(item)
    assert source.read_bytes() == b'repaired video'


def test_cleanup_restores_replacement_if_it_lands_at_retirement(tmp_path, monkeypatch):
    root, source, row = fixture(tmp_path)
    accepted(source, row)
    item = archive.inventory(root)[0]
    monkeypatch.setattr(archive, 'no_writer', lambda _: None)
    monkeypatch.setattr(archive, 'verify_output', lambda *_: {})
    rename = type(source).rename
    replacement = source.with_suffix('.repaired')
    replacement.write_bytes(b'repaired video')
    stamp = source.stat().st_mtime_ns
    os.utime(replacement, ns=(stamp, stamp))

    def replace_just_before_rename(path, target):
        if path == source:
            replacement.replace(source)
        return rename(path, target)

    monkeypatch.setattr(type(source), 'rename', replace_just_before_rename)
    monkeypatch.setattr(archive, 'command', lambda *_: pytest.fail('trashed a replacement'))
    with pytest.raises(ValueError, match='回收时改变'):
        archive.cleanup(item)
    assert source.read_bytes() == b'repaired video'


def test_cleanup_rejects_in_place_rewrite_with_preserved_mtime(tmp_path, monkeypatch):
    root, source, row = fixture(tmp_path)
    accepted(source, row)
    item = archive.inventory(root)[0]
    receipt = media.receipt_path(source)
    saved = json.loads(receipt.read_text())
    saved.update(source_inode=item['source_inode'], input_sha256=row['sha256'])
    receipt.write_text(json.dumps(saved))
    monkeypatch.setattr(archive, 'no_writer', lambda _: None)
    monkeypatch.setattr(archive, 'verify_output', lambda *_: {})
    monkeypatch.setattr(archive, 'command', lambda *_: pytest.fail('trashed a rewritten source'))
    source.write_bytes(b'repaired video')
    os.utime(source, ns=(row['mtime_ns'], row['mtime_ns']))
    with pytest.raises(ValueError, match='原片指纹'):
        archive.cleanup(item)
    assert source.read_bytes() == b'repaired video'


def test_lock_survives_another_open_handle(tmp_path):
    with archive.writer_lock(tmp_path):
        with pytest.raises(BlockingIOError):
            with archive.writer_lock(tmp_path):
                pass


def test_decoding_archive_records_physical_input(tmp_path, monkeypatch):
    _, source, row = fixture(tmp_path)
    target = accepted(source, row)
    source.unlink()
    called = []
    monkeypatch.setattr(offline_asr, 'decode_pcm', lambda p: called.append(p) or b'\x00' * 6400)
    class Session:
        model = 'synthetic'
        def request(self, *_):
            return {'text': 'test', 'infer_ms': 1}
    result = offline_asr.transcribe_file(Session(), tmp_path, row, 30)
    assert called == [target]
    assert result['media_is_archived']
    assert result['sha256'] == row['sha256']
    assert result['media_input'] == str(target)


def test_profile_refuses_unapproved_media():
    with pytest.raises(ValueError):
        archive.check_profile({'streams': []})


@pytest.mark.parametrize('width,height,rate', [(1920, 1440, '60/1'), (1920, 1080, '30/1'),
    (1600, 1280, '30/1'), (1280, 720, '30/1'), (1600, 1280, '60/1'),
    (960, 720, '30/1'), (900, 720, '30/1'), (1600, 1280, '30000/1001'),
    (1920, 1080, '30000/1001')])
def test_historical_profiles_keep_original_size_and_rate(width, height, rate):
    archive.check_profile({'streams': [{'codec_type': 'video', 'codec_name': 'h264',
        'width': width, 'height': height, 'pix_fmt': 'yuv420p', 'avg_frame_rate': rate,
        'color_space': 'bt709', 'color_transfer': 'bt709', 'color_primaries': 'bt709'},
        {'codec_type': 'audio', 'codec_name': 'aac'}]})


@pytest.mark.parametrize('override', [{'width': 3840}, {'height': 2160}, {'width': 901},
    {'avg_frame_rate': '120/1'}, {'pix_fmt': 'yuv420p10le'}, {'color_transfer': 'smpte2084'}])
def test_unvalidated_profile_is_rejected(override):
    video = {'codec_type': 'video', 'codec_name': 'h264', 'width': 1920, 'height': 1080,
             'pix_fmt': 'yuv420p', 'avg_frame_rate': '30/1', 'color_space': 'bt709',
             'color_transfer': 'bt709', 'color_primaries': 'bt709'}
    with pytest.raises(ValueError):
        archive.check_profile({'streams': [{**video, **override}, {'codec_type': 'audio', 'codec_name': 'aac'}]})


def test_verify_accepts_container_rate_estimates_and_rejects_dropped_frames(monkeypatch, tmp_path):
    video = {'codec_type': 'video', 'codec_name': 'h264', 'width': 1920, 'height': 1080,
             'pix_fmt': 'yuv420p', 'avg_frame_rate': '30/1', 'r_frame_rate': '30/1',
             'nb_read_frames': '182', 'color_space': 'bt709', 'color_transfer': 'bt709',
             'color_primaries': 'bt709'}
    audio = {'codec_type': 'audio', 'codec_name': 'aac', 'channels': 2, 'sample_rate': '48000'}
    source = {'streams': [video, audio], 'format': {'duration': '10.193'}, 'timestamp_max_adjustment_us': 0}
    output_video = {**video, 'codec_name': 'hevc', 'avg_frame_rate': '1092/61', 'r_frame_rate': '60/1'}
    output = {'streams': [output_video, audio], 'format': {'duration': '10.2'}}
    monkeypatch.setattr(archive, 'probe', lambda *_a, **_k: output)
    monkeypatch.setattr(archive, 'command', lambda *_a, **_k: None)
    archive.verify_output(source, tmp_path / 'output.mp4')
    output_video['nb_read_frames'] = '181'
    with pytest.raises(ValueError, match='帧数改变'):
        archive.verify_output(source, tmp_path / 'output.mp4')
    video.pop('nb_read_frames')
    with pytest.raises(ValueError, match='无法验证原片解码帧数'):
        archive.verify_output(source, tmp_path / 'output.mp4')


def test_timestamp_adjustment_bounds_duplicates_and_backwards_jump(monkeypatch, tmp_path):
    assert archive.timestamp_adjustment(['0', '0', '0.01']) == 1
    assert archive.timestamp_adjustment(['0', '2', '1', '3']) == 1_000_001
    assert archive.timestamp_adjustment(['0'] * 1002) == 1001
    monkeypatch.setattr(archive, 'probe', lambda *_a, **_k: pytest.fail('invalid source reached output probe'))
    for correction in (1001, 1_000_001):
        with pytest.raises(ValueError, match='超过1毫秒'):
            archive.verify_output({'timestamp_max_adjustment_us': correction}, tmp_path / 'output.mp4')


def test_only_own_manifest_recovered_source_is_eligible(tmp_path):
    root, source, row = fixture(tmp_path)
    recovered = root / 'one/offline/recovered' / source.name
    recovered.parent.mkdir()
    source.rename(recovered)
    row['path'] = str(recovered)
    manifest = root / 'one/offline/manifest.json'
    manifest.write_text(json.dumps({'rows': [row]}))
    assert archive.inventory(root)[0]['action'] == 'encode'
    foreign = root / 'other/offline/recovered' / source.name
    foreign.parent.mkdir(parents=True)
    recovered.rename(foreign)
    row['path'] = str(foreign)
    manifest.write_text(json.dumps({'rows': [row]}))
    assert archive.inventory(root)[0]['reason'] == 'external_media'


def test_bad_old_receipt_does_not_break_new_scene_listing(tmp_path):
    _, source, row = fixture(tmp_path)
    target = accepted(source, row)
    source.unlink()
    target.write_bytes(b'bad archive changed')
    cfg = {'recording_root': str(source.parent), 'start_utc': '2026-11-05T00:00:00Z'}
    assert session_offline.recording_files(cfg, epoch('2026-11-05T01:00:00Z')) == {}
    cfg['start_utc'] = '2026-01-01T00:00:00Z'
    paths = session_offline.recording_files(cfg, epoch('2026-01-01T01:00:00Z'))
    assert paths
    with pytest.raises(ValueError, match='归档副本'):
        offline_asr.probe(source.parent, source)
    media.receipt_path(source).write_text('broken json')
    cfg['start_utc'] = '2026-11-05T00:00:00Z'
    assert session_offline.recording_files(cfg, epoch('2026-11-05T01:00:00Z')) == {}


def test_archived_backfill_uses_original_time(tmp_path):
    _, source, row = fixture(tmp_path)
    cutoff = epoch('2026-01-01T01:00:00Z')
    os.utime(source, (cutoff - 60, cutoff - 60))
    row.update(media.file_stat(source))
    accepted(source, row)
    source.unlink()
    plan = session_backfill.prepare({'recording_root': str(source.parent), 'room_id': '123456',
        'start_utc': '2026-01-01T00:00:00Z', 'recording_segment_seconds': 300}, cutoff)
    assert not plan['skipped']
    assert plan['rows'][0]['sha256'] == row['sha256']
    assert plan['rows'][0]['wall_start'] == epoch('2026-01-01T00:00:00Z')


def test_archive_rejects_wrong_old_source_identity(tmp_path):
    _, source, row = fixture(tmp_path)
    accepted(source, row)
    source.unlink()
    assert media.resolve_media(source, expected_sha=row['sha256']).is_file()
    with pytest.raises(ValueError, match='旧来源不一致'):
        media.resolve_media(source, expected_sha='0' * 64)
    with pytest.raises(ValueError, match='旧来源不一致'):
        offline_asr._verify_identity({**row, 'sha256': '0' * 64})


def media_info(*, bitrate=6_000_000, colors=True, rate='228/7'):
    video = {'codec_type': 'video', 'codec_name': 'h264', 'width': 1920, 'height': 1080,
             'pix_fmt': 'yuv420p', 'avg_frame_rate': rate, 'nb_read_frames': '1800'}
    if colors:
        video.update(color_space='bt709', color_transfer='bt709', color_primaries='bt709')
    return {'streams': [video, {'codec_type': 'audio', 'codec_name': 'aac',
                               'channels': 2, 'sample_rate': '48000', 'bit_rate': '128000'}],
            'format': {'duration': '60', 'bit_rate': str(bitrate)}, 'timestamp_max_adjustment_us': 0}


@pytest.mark.parametrize('colors', [True, False])
def test_variable_rate_and_missing_color_are_accepted_without_assuming_hdr(colors):
    archive.check_profile(media_info(colors=colors))


def test_low_bitrate_skips_before_frame_scan_or_transcode(tmp_path, monkeypatch):
    root, source, _ = fixture(tmp_path)
    item = archive.inventory(root)[0]
    probes = []
    monkeypatch.setattr(archive, 'no_writer', lambda _: None)
    def probe(_source, *, frames=False):
        probes.append(frames)
        assert not frames
        return media_info()
    monkeypatch.setattr(archive, 'probe', probe)
    monkeypatch.setattr(archive, 'command', lambda *_a, **_k: pytest.fail('low bitrate encoded'))
    result = archive_daily.process(item, (), trash_originals=True)
    assert result['status'] == 'skipped'
    assert result['reason'] == 'low_bitrate'
    assert probes == [False]
    assert source.exists() and not media.receipt_path(source).exists()
    assert not media.archive_path(source).exists()
    assert archive.inventory(root)[0]['reason'] == 'low_bitrate'


def test_skip_cache_is_bound_to_policy_and_source(tmp_path, monkeypatch):
    root, source, row = fixture(tmp_path)
    item = archive.inventory(root)[0]
    monkeypatch.setattr(archive, 'no_writer', lambda _: None)
    archive.retain_original(item, archive.ArchiveSkip('source_decode_error', 'bad frame', warning=True))
    assert archive.inventory(root)[0]['warning'] is True
    monkeypatch.setattr(archive.archive_policy, 'ARCHIVE_POLICY', 'new-policy')
    assert archive.inventory(root)[0]['action'] == 'encode'
    monkeypatch.setattr(archive.archive_policy, 'ARCHIVE_POLICY', 'hevc-2800k-v2')
    source.write_bytes(b'changed and rematerialized original')
    row.update(media.file_stat(source))
    (root / 'one/offline/manifest.json').write_text(json.dumps({'rows': [row]}))
    assert archive.inventory(root)[0]['action'] == 'encode'


def test_corrupt_skip_warns_once_and_is_not_requeued(tmp_path, monkeypatch, capsys):
    root, source, _ = fixture(tmp_path)
    monkeypatch.setattr(archive, 'no_writer', lambda _: None)
    calls = []
    def encode(*_args):
        calls.append(True)
        raise archive.ArchiveSkip('source_decode_error', 'corrupt decoded frame', warning=True)
    monkeypatch.setattr(archive, 'encode', encode)
    first = archive_daily.run([root], execute=True, trash_originals=True, report_dir=tmp_path / 'reports')
    assert first['counts'] == {'skipped': 1} and first['new_warnings'] == 1
    assert 'WARNING ' in capsys.readouterr().out
    second = archive_daily.run([root], execute=True, trash_originals=True, report_dir=tmp_path / 'reports')
    assert second['planned'] == 0 and second['retained_warnings'] == 1
    assert len(calls) == 1 and source.exists()


@pytest.mark.parametrize('reason', ['unsupported_video_layout', 'unsupported_history_video_layout'])
def test_incompatible_layout_retains_source_and_is_not_requeued(tmp_path, monkeypatch, reason):
    root, source, row = fixture(tmp_path)
    current = source.with_name('01234567-20260101T000000Z-89abcdef-00001.mkv')
    source.rename(current)
    row.update(path=str(current), name=current.name)
    manifest = root / 'one/offline/manifest.json'
    manifest.write_text(json.dumps({'rows': [row]}))
    previous = current.with_name(current.name.replace('00001', '00000'))
    previous.write_bytes(b'old parameter source')
    monkeypatch.setattr(archive, 'no_writer', lambda _: None)

    def reject(*_args, **_kwargs):
        raise archive.CodecParametersError('unsupported track layout', reason=reason)

    monkeypatch.setattr(archive, 'prepare_video', reject)
    item = archive.inventory(root)[0]
    assert archive.dry_run(item, tmp_path)['reason'] == f'codec_{reason}'
    assert not archive.skip_path(current).exists()
    result = archive_daily.process(item, (), trash_originals=True)
    assert result['status'] == 'skipped' and result['warning']
    assert result['reason'] == f'codec_{reason}'
    assert current.exists() and not media.receipt_path(current).exists()
    assert archive.inventory(root)[0]['action'] == 'skip'
    if reason == 'unsupported_history_video_layout':
        previous.write_bytes(b'changed parameter source')
    else:
        current.write_bytes(b'changed original')
        row.update(media.file_stat(current))
        manifest.write_text(json.dumps({'rows': [row]}))
    assert archive.inventory(root)[0]['action'] == 'encode'


@pytest.mark.parametrize('stderr,expected', [(b'corrupt decoded frame', 'skipped'),
                                          (b'corrupt decoded frame\nNo space left on device', 'failed'),
                                          (b'VideoToolbox encoder unavailable', 'failed')])
def test_decode_damage_is_warning_but_encoder_failure_stays_failed(tmp_path, monkeypatch, stderr, expected):
    root, source, _ = fixture(tmp_path)
    item = archive.inventory(root)[0]
    monkeypatch.setattr(archive, 'no_writer', lambda _: None)
    def probe(*_a, **_k):
        raise subprocess.CalledProcessError(183, ['ffprobe'], stderr=stderr)
    monkeypatch.setattr(archive, 'probe', probe)
    result = archive_daily.process(item, (), trash_originals=True)
    assert result['status'] == expected and source.exists()
    assert archive.skip_path(source).exists() == (expected == 'skipped')


def test_no_savings_after_real_encoding_retains_original(tmp_path, monkeypatch):
    from test_archive_validation import command_packets, frame, packet

    root, source, _ = fixture(tmp_path)
    item = archive.inventory(root)[0]
    monkeypatch.setattr(archive, 'no_writer', lambda _: None)
    monkeypatch.setattr(archive, 'preflight', lambda *_: None)
    info = media_info(colors=False)
    frames = [{k: v for k, v in frame('0').items() if not k.startswith('color_')}]
    info['video_evidence'] = archive.validation.video_evidence(frames)
    monkeypatch.setattr(archive, 'probe', lambda *_a, **_k: info)
    audio = archive.validation.audio_evidence('synthetic', command_packets([packet('0')]))
    monkeypatch.setattr(archive.validation, 'audio_evidence', lambda *_: audio)
    monkeypatch.setattr(archive, 'verify_output', lambda *_: {})
    def command(argv, **_kwargs):
        assert argv[argv.index('-colorspace') + 1] == 'unknown'
        assert argv[argv.index('-color_trc') + 1] == 'unknown'
        Path = type(source)
        Path(argv[-1]).write_bytes(b'x' * 100)
    monkeypatch.setattr(archive, 'command', command)
    result = archive_daily.process(item, (), trash_originals=True)
    assert result['reason'] == 'no_size_saving'
    assert source.exists() and not media.archive_path(source).exists()
    assert list(media.archive_path(source).parent.glob('*.partial.mp4')) == []


def test_unknown_source_color_does_not_require_invented_output_tags(tmp_path, monkeypatch):
    source = media_info(colors=False)
    output = media_info(colors=True)
    output['streams'][0]['codec_name'] = 'hevc'
    monkeypatch.setattr(archive, 'probe', lambda *_a, **_k: output)
    monkeypatch.setattr(archive, 'command', lambda *_a, **_k: None)
    archive.verify_output(source, tmp_path / 'hevc.mp4')


def test_shared_source_with_live_reference_is_not_transcoded(tmp_path):
    root, source, row = fixture(tmp_path)
    other = root / 'two'
    (other / 'offline').mkdir(parents=True)
    (other / 'config.json').write_text(json.dumps({'recording_root': str(source.parent)}))
    (other / 'workflow.json').write_text('{"stage":"live"}')
    (other / 'offline/manifest.json').write_text(json.dumps({'rows': [row]}))
    item = archive_daily.plan([root])[0]
    assert item['reason'] == 'referenced_by_unfinished_session'
    assert archive.inventory(root, ['one'])[0]['reason'] == 'referenced_by_unfinished_session'


@pytest.mark.parametrize('failure', ['decode', 'streams'])
def test_corrupt_output_is_failure_not_a_persistent_source_skip(tmp_path, monkeypatch, failure):
    from test_archive_validation import command_packets, frame, packet

    root, source, _ = fixture(tmp_path)
    monkeypatch.setattr(archive, 'no_writer', lambda _: None)
    monkeypatch.setattr(archive, 'preflight', lambda *_: None)
    def probe(path, **_kwargs):
        if path == source:
            info = media_info()
            info['video_evidence'] = archive.validation.video_evidence([frame('0')])
            return info
        if failure == 'decode':
            raise subprocess.CalledProcessError(183, ['ffprobe'], stderr=b'corrupt decoded frame')
        return {'streams': []}
    monkeypatch.setattr(archive, 'probe', probe)
    audio = archive.validation.audio_evidence('synthetic', command_packets([packet('0')]))
    monkeypatch.setattr(archive.validation, 'audio_evidence', lambda *_: audio)
    monkeypatch.setattr(archive, 'command', lambda *_a, **_k: None)
    result = archive_daily.process(archive.inventory(root)[0], (), trash_originals=True)
    assert result['status'] == 'failed'
    assert source.exists() and not archive.skip_path(source).exists()


def wav_fixture(tmp_path, *, seconds=5.0, stage='completed'):
    import math
    import struct
    import wave

    root = tmp_path / 'sessions'
    scene = root / 'one'
    scene.mkdir(parents=True)
    source = tmp_path / 'recordings' / '123456' / 'abcdef-20260101T000000Z-abcd-00000.wav'
    source.parent.mkdir(parents=True)
    sr = 16000
    n = int(sr * seconds)
    with wave.open(str(source), 'wb') as wf:
        wf.setparams((1, 2, sr, 0, 'NONE', 'not compressed'))
        frames = b''.join(struct.pack('<h', int(12000 * math.sin(2 * math.pi * 440 * i / sr))) for i in range(n))
        wf.writeframes(frames)
    os.utime(source, (time.time() - 60, time.time() - 60))
    row = {'path': str(source), **media.file_stat(source), 'sha256': hashlib.sha256(source.read_bytes()).hexdigest(),
           'duration_sec': seconds, 'sealed': 'sealed_readable', 'room_id': '123456', 'name': source.name,
           'suffix': '.wav', 'audio_codec': 'pcm_s16le'}
    (scene / 'config.json').write_text(json.dumps({'recording_root': str(source.parent)}))
    (scene / 'workflow.json').write_text(json.dumps({'stage': stage}))
    (scene / 'offline').mkdir()
    (scene / 'offline/manifest.json').write_text(json.dumps({'rows': [row]}))
    return root, source, row


def test_wav_end_to_end_opus_archive_cleanup_and_dedup_source_paths(tmp_path, monkeypatch):
    root, source, row = wav_fixture(tmp_path, seconds=5.0)
    manifest_before = (root / 'one/offline/manifest.json').read_bytes()
    real_command = archive.command

    def command_no_trash(argv, **kwargs):
        if argv and argv[0] == 'trash':
            os.unlink(argv[1])
            return SimpleNamespace(returncode=0, stdout=b'', stderr=b'')
        return real_command(argv, **kwargs)

    monkeypatch.setattr(archive, 'command', command_no_trash)
    monkeypatch.setattr(archive, 'no_writer', lambda _: None)

    items = archive.inventory(root)
    assert len(items) == 1
    assert items[0]['action'] == 'encode'
    assert items[0]['output'].endswith('/archive/' + source.name + '.opus')

    result = archive_daily.process(items[0], (), trash_originals=True)
    assert result['status'] == 'trashed'
    assert not source.exists()
    target = media.archive_path(source)
    assert target.is_file() and target.suffix == '.opus'
    assert target.stat().st_size < row['size'] // 4
    assert (root / 'one/offline/manifest.json').read_bytes() == manifest_before

    # Transparent resolution via legacy WAV manifest row + recursive source_paths dedup
    assert media.resolve_media(source) == target
    assert media.archived_input(row) == target
    offline_asr._verify_identity(row)
    assert media.source_paths(source.parent, {'.wav', '.opus', '.mkv'}, recursive=True) == [source]
    assert media.source_paths(source.parent, {'.wav', '.opus', '.mkv'}, recursive=False) == [source]
    assert archive.inventory(root)[0]['action'] == 'archived'
    assert archive.main(args(root, 'verify')) == 0


def test_wav_corrupt_input_retains_original_and_skips(tmp_path, monkeypatch):
    root, source, _ = wav_fixture(tmp_path, seconds=1.0)
    source.write_bytes(b'not a valid wav file at all')
    os.utime(source, (time.time() - 60, time.time() - 60))
    monkeypatch.setattr(archive, 'no_writer', lambda _: None)
    item = archive.inventory(root)[0]
    result = archive_daily.process(item, (), trash_originals=True)
    assert result['status'] == 'skipped'
    assert result['reason'] == 'source_decode_error'
    assert result['warning']
    assert source.exists() and not media.archive_path(source).exists()
    assert archive.inventory(root)[0]['reason'] == 'source_decode_error'


def test_opus_files_remain_audio_only_skipped(tmp_path):
    root, source, row = wav_fixture(tmp_path, seconds=1.0)
    opus_src = source.with_suffix('.opus')
    source.rename(opus_src)
    row = {**row, 'path': str(opus_src), 'name': opus_src.name, 'suffix': '.opus', **media.file_stat(opus_src)}
    (root / 'one/offline/manifest.json').write_text(json.dumps({'rows': [row]}))
    items = archive.inventory(root)
    assert items[0]['action'] == 'skip'
    assert items[0]['reason'] == 'audio_only_or_unsupported'


def test_wav_truncated_odd_byte_and_zero_byte_skip_cleanly(tmp_path, monkeypatch):
    # 1. Valid header but odd-byte truncated PCM payload -> source_decode_error (not failed)
    root, source, _ = wav_fixture(tmp_path / 'odd', seconds=1.0)
    raw = source.read_bytes()
    source.write_bytes(raw[:-3])  # odd payload length -> invalid 16-bit PCM tail
    os.utime(source, (time.time() - 60, time.time() - 60))
    monkeypatch.setattr(archive, 'no_writer', lambda _: None)
    result = archive_daily.process(archive.inventory(root)[0], (), trash_originals=True)
    assert result['status'] == 'skipped'
    assert result['reason'] == 'source_decode_error'
    assert source.exists()

    # 2. Zero-byte WAV -> source_decode_error
    root0, src0, _ = wav_fixture(tmp_path / 'zero', seconds=1.0)
    src0.write_bytes(b'')
    os.utime(src0, (time.time() - 60, time.time() - 60))
    res0 = archive_daily.process(archive.inventory(root0)[0], (), trash_originals=True)
    assert res0['status'] == 'skipped'
    assert res0['reason'] == 'source_decode_error'
    assert src0.exists()


def test_wav_multichannel_skips_as_unsupported_profile(tmp_path, monkeypatch):
    import struct
    import wave

    root, source, _ = wav_fixture(tmp_path, seconds=1.0)
    with wave.open(str(source), 'wb') as wf:
        wf.setparams((3, 2, 16000, 0, 'NONE', 'not compressed'))
        wf.writeframes(struct.pack('<hhh', 0, 0, 0) * 1600)
    os.utime(source, (time.time() - 60, time.time() - 60))
    monkeypatch.setattr(archive, 'no_writer', lambda _: None)
    result = archive_daily.process(archive.inventory(root)[0], (), trash_originals=True)
    assert result['status'] == 'skipped'
    assert result['reason'] == 'unsupported_profile'
    assert source.exists()


def test_wav_dry_run_retain_marker_no_size_saving_and_uppercase_receipt(tmp_path, monkeypatch):
    # 1. Tiny WAV where Opus container header is larger than PCM payload -> no_size_saving
    root_tiny, src_tiny, _ = wav_fixture(tmp_path / 'tiny', seconds=0.002)
    monkeypatch.setattr(archive, 'no_writer', lambda _: None)
    real_command = archive.command
    monkeypatch.setattr(
        archive, 'command',
        lambda argv, **kw: (os.unlink(argv[1]), SimpleNamespace(returncode=0, stdout=b'', stderr=b''))[1]
        if argv and argv[0] == 'trash' else real_command(argv, **kw),
    )
    res_tiny = archive_daily.process(archive.inventory(root_tiny)[0], (), trash_originals=True)
    assert res_tiny['status'] == 'skipped'
    assert res_tiny['reason'] == 'no_size_saving'
    assert src_tiny.exists() and not list(media.archive_path(src_tiny).parent.glob('*.partial.opus'))

    # 2. dry_run only writes scratch, leaves source dir untouched; retain marker keeps original
    root, source, row = wav_fixture(tmp_path / 'retain', seconds=3.0)
    scratch = tmp_path / 'scratch'
    scratch.mkdir()
    dry = archive.dry_run(archive.inventory(root)[0], scratch)
    assert dry['status'] == 'validated' and dry['saved_bytes'] > 0
    assert not media.archive_path(source).exists()
    (source.parent / (source.name + '.archive-retain')).write_text('')
    res = archive_daily.process(archive.inventory(root)[0], (), trash_originals=True)
    assert res['status'] == 'archived' and res['original_retained'] is True
    assert source.exists() and media.archive_path(source).is_file()

    # 3. Uppercase .WAV receipt is discovered by source_paths
    upper_dir = tmp_path / 'upper'
    (upper_dir / 'archive').mkdir(parents=True)
    upper_src = upper_dir / 'abcdef-20260101T000000Z-abcd-00000.WAV'
    media.receipt_path(upper_src).write_text('{}')
    assert media.source_paths(upper_dir, {'.wav', '.opus'}, recursive=True) == [upper_src]

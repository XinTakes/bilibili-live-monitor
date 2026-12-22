"""已完成直播录像的分段HEVC归档；默认只读，不改变分析和发布状态。"""
import fcntl
import hashlib
import json
import math
import os
import shutil
import subprocess
import tempfile
import time
from contextlib import contextmanager
from datetime import datetime, timezone
from fractions import Fraction
from pathlib import Path

from . import archive_policy
from . import archive_validation as validation
from .archive_media import archive_path, archive_receipt, file_stat, manifest_identity, receipt_path
from .live_share import atomic_json
from .media_codec import POLICY, CodecParametersError, prepare_video

ArchiveSkip = archive_policy.ArchiveSkip
skip_path = archive_policy.skip_path
SUPPORTED_SUFFIXES = ('.mkv', '.wav')
WAV_AUDIO_BITRATE = 32_000


def retain_original(item, skip):
    check_source(item)
    saved = {'source': item['source'], 'source_stat': item['source_stat'],
             'policy': archive_policy.ARCHIVE_POLICY, 'codec_policy': validation.POLICY,
             'parameter_policy': POLICY, 'status': 'skipped', 'reason': skip.reason,
             'message': str(skip), 'warning': skip.warning,
             'checked_at': datetime.now(timezone.utc).isoformat()}
    if 'source_inode' in item:
        saved['source_inode'] = item['source_inode']
    if hasattr(skip, 'dependencies') or archive_policy.parameter_dependent(skip.reason):
        current = archive_policy.dependency_fingerprint(item['source'])
        if getattr(skip, 'dependencies', current) != current:
            raise ValueError('检查期间参数依赖改变，不能记忆旧阻塞')
        saved['dependencies'] = current
    if skip.reason == 'source_video_parameters':
        saved['input_video_policy'] = validation.INPUT_VIDEO_POLICY
        saved['input_video_evidence'] = skip.input_video_evidence
    atomic_json(skip_path(item['source']), saved)
    return {**saved, 'original_present': True}


def preflight(info, source_size):
    check_profile(info)
    _, audio = streams(info)
    archive_policy.check_saving(info, source_size, audio)


def command(args, **kwargs):
    return subprocess.run(args, check=True, capture_output=True, timeout=3600, **kwargs)


def transcode(args, **kwargs):
    try:
        return command(args, **kwargs)
    except subprocess.CalledProcessError as error:
        if archive_policy.transcode_input_decode_error(error):
            raise ArchiveSkip('source_decode_error', '转码时原片解码损坏，保留原片：' + str(error.stderr)[-1500:],
                              warning=True) from error
        raise


def probe(path, *, frames=False):
    args = ['ffprobe', '-v', 'error', '-show_format', '-show_streams', '-of', 'json']
    if frames:
        args += ['-count_frames', '-show_frames', '-show_entries',
                 'frame=media_type,best_effort_timestamp_time,width,height,pix_fmt,sample_aspect_ratio,color_space,color_transfer,color_primaries,color_range']
    result = command([*args, str(path)])
    if frames and result.stderr:
        error = subprocess.CalledProcessError(0, args, stderr=result.stderr)
        if archive_policy.decode_error(error):
            raise ArchiveSkip('source_decode_error', '视频帧解码报错，保留原片：' + result.stderr.decode(errors='replace')[-1000:], warning=True)
        raise ValueError('帧探测故障：' + result.stderr.decode(errors='replace')[-1000:])
    info = json.loads(result.stdout)
    if frames:
        # Retain only the bound, not thousands of frame records in the receipt.
        decoded = info.pop('frames', [])
        times = [f['best_effort_timestamp_time'] for f in decoded if f['media_type'] == 'video']
        info['timestamp_max_adjustment_us'] = timestamp_adjustment(times)
        info['video_evidence'] = validation.video_evidence(decoded)
    return info


def timestamp_adjustment(times):
    previous, maximum = None, 0
    if not times:
        raise ValueError('没有可验证的视频帧时间戳')
    for value in times:
        timestamp = round(Fraction(value) * 1_000_000)
        adjusted = timestamp if previous is None else max(timestamp, previous + 1)
        maximum = max(maximum, adjusted - timestamp)
        previous = adjusted
    return maximum


def streams(info):
    video = [s for s in info['streams'] if s['codec_type'] == 'video']
    audio = [s for s in info['streams'] if s['codec_type'] == 'audio']
    if len(video) != 1 or len(audio) != 1 or len(info['streams']) != 2:
        raise ArchiveSkip('unsupported_streams', '仅支持一条视频和一条音轨，保留原片', warning=True)
    return video[0], audio[0]


def audio_streams(info):
    audio = [s for s in info.get('streams', []) if s.get('codec_type') == 'audio']
    if len(audio) != 1 or len(info.get('streams', [])) != 1:
        raise ArchiveSkip('unsupported_streams', '仅支持单条音轨，保留原片', warning=True)
    return audio[0]


def verify_wav_output(source_info, target):
    try:
        info = probe(target)
    except ArchiveSkip as error:
        raise ValueError('音频归档输出解码失败：' + str(error)) from error
    before_a = audio_streams(source_info)
    try:
        audio = audio_streams(info)
    except ArchiveSkip as error:
        raise ValueError('音频归档输出轨道结构无效：' + str(error)) from error
    duration = float(info.get('format', {}).get('duration') or audio.get('duration') or 0)
    original_duration = float(source_info.get('format', {}).get('duration') or before_a.get('duration') or 0)
    if not math.isfinite(duration) or duration <= 0 or abs(duration - original_duration) > .25:
        raise ValueError('音频归档时长不匹配')
    if audio.get('codec_name') != 'opus' or audio.get('channels') != before_a.get('channels'):
        raise ValueError('音频归档编码或声道不匹配')
    command(['ffmpeg', '-nostdin', '-v', 'error', '-xerror', '-threads', '2', '-i', str(target),
             '-map', '0:a:0', '-f', 'null', '-'])
    return info


def check_profile(info):
    video, audio = streams(info)
    try:
        rate = float(Fraction(video.get('avg_frame_rate') or video.get('r_frame_rate') or '0/1'))
    except (ValueError, ZeroDivisionError):
        rate = 0
    if (not (0 < video['width'] <= 1920 and 0 < video['height'] <= 1440)
            or video['width'] % 2 or video['height'] % 2 or video.get('pix_fmt') != 'yuv420p'
            or not 0 < rate <= 60.02
            or video.get('codec_name') != 'h264'
            or audio.get('codec_name') != 'aac'
            or any(video.get(key) not in (None, 'unknown', 'unspecified', 'bt709')
                   for key in ('color_space', 'color_transfer', 'color_primaries'))):
        raise ArchiveSkip('unsupported_profile', '未支持的编码规格：要求H264 8-bit SDR、最大1920x1440、0–60fps + AAC', warning=True)


def verify_output(source_info, target):
    if source_info.get('timestamp_max_adjustment_us', 1001) > 1000:
        raise ValueError('原片时间戳需要超过1毫秒修正或未经验证，保留原片')
    try:
        info = probe(target, frames=True)
    except ArchiveSkip as error:
        raise ValueError('归档输出解码失败：' + str(error)) from error
    before_v, before_a = streams(source_info)
    try:
        video, audio = streams(info)
    except ArchiveSkip as error:
        raise ValueError('归档输出轨道结构无效：' + str(error)) from error
    duration = float(info['format']['duration'])
    original_duration = float(source_info['format']['duration'])
    if not math.isfinite(duration) or duration <= 0 or abs(duration - original_duration) > .25:
        raise ValueError('归档时长不匹配')
    if (video.get('codec_name') != 'hevc'
            or any(video.get(key) != before_v.get(key) for key in ('width', 'height', 'pix_fmt'))
            or any(video.get(key) != before_v[key] for key in ('color_space', 'color_transfer', 'color_primaries')
                   if before_v.get(key) not in (None, 'unknown', 'unspecified'))
            or any(audio.get(key) != before_a.get(key) for key in ('codec_name', 'channels', 'sample_rate'))):
        raise ValueError('归档画面或音轨规格不匹配')
    # MKV/MP4 infer different avg/r_frame_rate for jitter or missing starts.
    # Keep frame timestamps (disambiguating duplicates by 1us), actual count and duration.
    original_frames = before_v.get('nb_read_frames')
    if original_frames in (None, 'N/A', '0'):
        raise ValueError('无法验证原片解码帧数，保留原片')
    if video.get('nb_read_frames') != original_frames:
        raise ValueError('归档帧数改变')
    if source_info.get('validation_policy') in validation.POLICIES:
        validation.verify_evidence(source_info, info, target, command)
    command(['ffmpeg', '-nostdin', '-v', 'error', '-xerror', '-threads', '2', '-i', str(target),
             '-map', '0:v:0', '-map', '0:a:0', '-f', 'null', '-'])
    return info


def no_writer(source):
    result = subprocess.run(['lsof', '-F', 'fa', str(source)], capture_output=True, text=True, timeout=20)
    if result.returncode not in (0, 1):
        raise ValueError('无法检查原片写入者：' + result.stderr)
    if any(line in ('aw', 'au') for line in result.stdout.splitlines()):
        raise ValueError('原片仍有写入者')


def source_snapshot(source):
    stat = source.lstat()
    return {'source_stat': {'size': stat.st_size, 'mtime_ns': stat.st_mtime_ns},
            'source_inode': [stat.st_dev, stat.st_ino]}


def source_digest(source):
    with source.open('rb') as stream:
        return hashlib.file_digest(stream, 'sha256').hexdigest()


def inventory(root, session_ids=()):
    """仅读已有清单及stat；不创建目录、锁、缓存，不探测媒体。"""
    root = Path(root).resolve(strict=True)
    wanted = set(session_ids)
    found, items = set(), {}
    references = {}
    # 即使指定单场，也先收集同root的全部引用；未完成场次不能被清理入口忽略。
    for directory in sorted(root.iterdir()):
        workflow, manifest = directory / 'workflow.json', directory / 'offline/manifest.json'
        if workflow.is_file() and manifest.is_file():
            stage = json.loads(workflow.read_text()).get('stage')
            for row in json.loads(manifest.read_text()).get('rows', []):
                references.setdefault(str(Path(row['path']).resolve()), []).append((str(workflow), stage, row))
    for directory in sorted(root.iterdir()):
        if not directory.is_dir() or wanted and directory.name not in wanted:
            continue
        config_path, state_path = directory / 'config.json', directory / 'workflow.json'
        if not config_path.is_file() or not state_path.is_file():
            continue
        found.add(directory.name)
        config, state = json.loads(config_path.read_text()), json.loads(state_path.read_text())
        manifest = directory / 'offline/manifest.json'
        if state.get('stage') != 'completed' or not manifest.is_file():
            continue
        recording_root = Path(config['recording_root']).resolve()
        for row in json.loads(manifest.read_text()).get('rows', []):
            source = Path(os.path.abspath(row['path']))
            canonical = source.resolve()
            if source in items:
                items[source]['sessions'].append(directory.name)
                continue
            item = {'source': str(source), 'output': str(archive_path(source)), 'sessions': [directory.name],
                    'source_stat': {key: row[key] for key in ('size', 'mtime_ns')}, 'duration': row.get('duration_sec'),
                    'action': 'encode', 'config': str(config_path), 'workflow': str(state_path), 'legacy_row': row}
            refs = references[str(canonical)]
            item['workflows'] = sorted({ref[0] for ref in refs})
            if source != canonical:
                item.update(action='skip', reason='symlink_source')
            elif any(stage != 'completed' for _, stage, _ in refs):
                item.update(action='skip', reason='referenced_by_unfinished_session')
            elif any(manifest_identity(ref_row) != manifest_identity(row) for _, _, ref_row in refs):
                item.update(action='skip', reason='conflicting_source_identity')
            elif source.suffix.lower() not in SUPPORTED_SUFFIXES:
                item.update(action='skip', reason='audio_only_or_unsupported')
            elif not (source.is_relative_to(recording_root)
                      or source.is_relative_to((directory / 'offline/recovered').resolve())):
                item.update(action='skip', reason='external_media')
            elif receipt_path(source).exists():
                try:
                    saved = archive_receipt(source)
                    if manifest_identity(saved['legacy_row']) != manifest_identity(row):
                        raise ValueError('旧来源不匹配')
                    if source.is_file():
                        item.update(source_snapshot(source))
                        if (saved['source_stat'] != item['source_stat']
                                or saved.get('source_inode', item['source_inode']) != item['source_inode']):
                            raise ValueError('已有归档，但当前原片与已验收版本不同')
                    item.update(action='archived', cleanup=saved.get('cleanup'))
                except (ValueError, OSError, KeyError) as error:
                    item.update(action='skip', reason=str(error))
            elif not source.is_file():
                item.update(action='skip', reason='missing_original')
            elif archive_path(source).exists():
                item.update(action='skip', reason='unverified_output_exists')
            else:
                try:
                    item.update(source_snapshot(source))
                except FileNotFoundError:
                    item.update(action='skip', reason='missing_original')
                if item['action'] == 'encode' and skip_path(source).is_file():
                    try:
                        saved = json.loads(skip_path(source).read_text())
                    except (OSError, ValueError, KeyError):
                        saved = {}
                    if archive_policy.reusable_skip(saved, item):
                        item.update(action='skip', reason=saved['reason'], warning=saved.get('warning', False))
            items[source] = item
    if wanted - found:
        raise ValueError('找不到场次：' + ','.join(sorted(wanted - found)))
    return list(items.values())


@contextmanager
def writer_lock(root):
    # 子ffmpeg继承同一个锁FD，父进程意外退出也不会同时启动第二个编码器。
    with (Path(root) / '.archive.lock').open('a') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        yield lock.fileno()


def check_source(item):
    source = Path(item['source'])
    for workflow in item.get('workflows', [item['workflow']]):
        if json.loads(Path(workflow).read_text()).get('stage') != 'completed':
            raise ValueError('场次不再是completed')
    no_writer(source)
    current = source_snapshot(source)
    if (any(current[key] != item[key] for key in current if key in item)
            or time.time() - current['source_stat']['mtime_ns'] / 1e9 < 10):
        raise ValueError('原片改变或刚刚写入')


def dry_run(item, scratch_root):
    """对单片执行完整归档验证，只写私有临时目录。"""
    scratch_root = Path(scratch_root).resolve(strict=True)
    if scratch_root.is_relative_to(Path(item['source']).resolve().parent):
        raise ValueError('验证暂存目录必须位于原片目录之外')
    with tempfile.TemporaryDirectory(prefix='archive-check-', dir=scratch_root) as name:
        try:
            return encode(item, (), scratch_dir=Path(name))
        except ArchiveSkip as skip:
            return {'source': item['source'], 'status': 'skipped', 'reason': skip.reason, 'message': str(skip)}


def encode(item, lock_fd, *, scratch_dir=None):
    dependencies = archive_policy.dependency_fingerprint(item['source'])
    try:
        return _encode(item, lock_fd, scratch_dir=scratch_dir)
    except CodecParametersError as error:
        if error.reason not in archive_policy.PARAMETER_BLOCKS:
            raise
        skip = ArchiveSkip('codec_' + error.reason, str(error), warning=True)
        skip.dependencies = dependencies
        raise skip from error
    except ArchiveSkip as skip:
        skip.dependencies = dependencies
        raise


def _encode_wav(item, lock_fd, *, scratch_dir=None):
    check_source(item)
    source, target = Path(item['source']), Path(item['output'])
    input_sha = source_digest(source)
    check_source(item)
    if scratch_dir is not None:
        target = scratch_dir / 'archive.opus'
    try:
        source_info = probe(source)
    except subprocess.CalledProcessError as error:
        if archive_policy.decode_error(error):
            raise ArchiveSkip('source_decode_error', '音频原片解码损坏，保留原片：' + str(error.stderr)[-1500:], warning=True) from error
        raise
    before_a = audio_streams(source_info)
    channels = before_a.get('channels')
    if not isinstance(channels, int) or channels not in (1, 2):
        raise ArchiveSkip('unsupported_profile', '未支持的音频声道数：仅支持单声道或立体声，保留原片', warning=True)
    raw_duration = source_info.get('format', {}).get('duration') or before_a.get('duration')
    try:
        duration = float(raw_duration)
    except (TypeError, ValueError):
        duration = 0.0
    if not math.isfinite(duration) or duration <= 0:
        raise ArchiveSkip('invalid_duration', '音频原片时长无效，保留原片', warning=True)
    try:
        command(['ffmpeg', '-nostdin', '-v', 'error', '-xerror', '-threads', '2',
                 '-i', str(source), '-map', '0:a:0', '-f', 'null', '-'])
    except subprocess.CalledProcessError as error:
        if archive_policy.decode_error(error):
            raise ArchiveSkip('source_decode_error', '音频原片解码损坏，保留原片：' + str(error.stderr)[-1500:], warning=True) from error
        raise
    needed = max(source.stat().st_size, int(duration * (WAV_AUDIO_BITRATE // 8) * 2))
    if shutil.disk_usage(scratch_dir or source.parent).free < 5 * 1024**3 + needed:
        raise ValueError('不足以保留5GiB余量并写入归档')
    target.parent.mkdir(exist_ok=True)
    temporary = target.with_name(f'.{target.stem}.{os.getpid()}.partial.opus')
    if target.exists() or scratch_dir is None and receipt_path(source).exists():
        raise ValueError('归档目标已存在，先inspect，不覆盖')
    try:
        transcode(['nice', '-n', '10', 'ffmpeg', '-hide_banner', '-nostdin', '-v', 'error', '-xerror', '-n',
                   '-i', str(source), '-vn', '-map', '0:a:0',
                   '-c:a', 'libopus', '-b:a', f'{WAV_AUDIO_BITRATE // 1000}k', '-ac', str(channels), '-vbr', 'on',
                   str(temporary)],
                  pass_fds=(lock_fd,) if isinstance(lock_fd, int) else tuple(lock_fd))
        output_info = verify_wav_output(source_info, temporary)
        if source_digest(source) != input_sha:
            raise ValueError('转码期间原片内容改变，保留原片')
        check_source(item)
        if temporary.stat().st_size >= source.stat().st_size:
            raise ArchiveSkip('no_size_saving', '成品没有变小，保留原片')
        if scratch_dir is not None:
            return {'source': str(source), 'status': 'validated',
                    'saved_bytes': source.stat().st_size - temporary.stat().st_size}
        os.link(temporary, target)
        saved = {'status': 'archived', 'source': str(source), 'source_stat': item['source_stat'],
                 'input_sha256': input_sha, 'output': str(target), 'output_stat': file_stat(target),
                 'source_info': source_info, 'legacy_row': item['legacy_row'],
                 'output_duration': float(output_info['format']['duration']),
                 'audio_bitrate': WAV_AUDIO_BITRATE, 'audio_codec': 'opus',
                 'verified_at': datetime.now(timezone.utc).isoformat()}
        if 'source_inode' in item:
            saved['source_inode'] = item['source_inode']
        atomic_json(receipt_path(source), saved)
        return {'source': str(source), 'status': 'archived', 'saved_bytes': source.stat().st_size - target.stat().st_size}
    finally:
        temporary.unlink(missing_ok=True)


def _encode(item, lock_fd, *, scratch_dir=None):
    if Path(item['source']).suffix.lower() == '.wav':
        return _encode_wav(item, lock_fd, scratch_dir=scratch_dir)
    check_source(item)
    source, target = Path(item['source']), Path(item['output'])
    input_sha = source_digest(source)
    check_source(item)
    prepare_options = {'allow_mixed': True, 'allow_empty_tracks': True}
    if scratch_dir is not None:
        target = scratch_dir / 'archive.mp4'
        prepare_options['scratch_dir'] = scratch_dir
    media_source, codec_parameters = prepare_video(source, **prepare_options)
    mixed = codec_parameters['status'] == 'mixed_parameters'
    try:
        preflight(probe(media_source), item['source_stat']['size'])
        decoded_input = probe(media_source, frames=True)
        decoded_input['audio_evidence'] = validation.audio_evidence(media_source, command)
    except subprocess.CalledProcessError as error:
        if archive_policy.decode_error(error):
            raise ArchiveSkip('source_decode_error', '原片解码损坏，保留原片：' + str(error.stderr)[-1500:], warning=True) from error
        raise
    try:
        source_info = validation.normalize_reference(decoded_input, mixed=mixed)
    except validation.InputVideoParametersError as error:
        skip = ArchiveSkip('source_video_parameters', str(error), warning=True)
        skip.input_video_evidence = error.evidence
        raise skip from error
    if source_info['timestamp_max_adjustment_us'] > 1000:
        raise ArchiveSkip('source_timestamps', '原片时间戳需要超过1毫秒修正，保留原片', warning=True)
    # 留出录制余量；Trash并不释放空间，不能计入可用空间。
    needed = max(source.stat().st_size, int(float(source_info['format']['duration']) * 500_000))
    if shutil.disk_usage(scratch_dir or source.parent).free < 5 * 1024**3 + needed:
        raise ValueError('不足以保留5GiB余量并写入归档')
    target.parent.mkdir(exist_ok=True)
    temporary = target.with_name(f'.{target.stem}.{os.getpid()}.partial.mp4')
    if target.exists() or scratch_dir is None and receipt_path(source).exists():
        raise ValueError('归档目标已存在，先inspect，不覆盖')
    try:
        transcode(['nice', '-n', '10', 'ffmpeg', '-hide_banner', '-nostdin', '-v', 'error', '-xerror', '-n',
                 '-threads', '2', '-filter_threads', '2', '-copyts',
                 '-reinit_filter', '0',
                 '-i', str(media_source), '-map', '0:v:0', '-map', '0:a:0',
                  '-noautoscale', '-vf', validation.video_filter(source_info, mixed=mixed),
                 '-c:v', 'hevc_videotoolbox', '-allow_sw', '0', '-require_sw', '0',
                 '-profile:v', 'main', '-pix_fmt', 'yuv420p', '-b:v', '2800k',
                  *validation.video_tags(source_info),
                  '-fps_mode', 'passthrough', '-enc_time_base:v', 'filter', '-video_track_timescale', '1000000',
                    '-c:a', 'copy', '-copyinkf:a', *validation.audio_tail_filter(source_info['audio_evidence']),
                     '-avoid_negative_ts', 'disabled', *validation.audio_mux_options(source_info['audio_evidence']),
                     '-tag:v', 'hvc1', str(temporary)],
                pass_fds=(lock_fd,) if isinstance(lock_fd, int) else tuple(lock_fd))
        output_info = verify_output(source_info, temporary)
        if source_digest(source) != input_sha:
            raise ValueError('转码期间原片内容改变，保留原片')
        check_source(item)
        if temporary.stat().st_size >= source.stat().st_size:
            raise ArchiveSkip('no_size_saving', '成品没有变小，保留原片')
        if scratch_dir is not None:
            return {'source': str(source), 'status': 'validated', 'codec_parameters': codec_parameters,
                    'saved_bytes': source.stat().st_size - temporary.stat().st_size}
        # 硬链接创建不会覆盖其他文件；半途退出的无回执输出不会用于回退。
        os.link(temporary, target)
        saved = {'status': 'archived', 'source': str(source), 'source_stat': item['source_stat'],
                 'input_sha256': input_sha,
                 'output': str(target), 'output_stat': file_stat(target), 'source_info': source_info,
                  'legacy_row': item['legacy_row'],
                   'media_input': str(media_source), 'codec_parameters': codec_parameters,
                    'pre_normalization_source_info': decoded_input,
                    'audio_mux_options': validation.audio_mux_options(source_info['audio_evidence']),
                   'normalization': 'aspect-preserving-1920x1440' if mixed else 'native',
                   'source_info_scope': 'decoded reference after documented normalization',
                  'output_duration': float(output_info['format']['duration']), 'video_bitrate': 2_800_000,
                  'timestamp_policy': 'source_timestamps_monotonic_1us',
                 'verified_at': datetime.now(timezone.utc).isoformat()}
        if 'source_inode' in item:
            saved['source_inode'] = item['source_inode']
        atomic_json(receipt_path(source), saved)
        return {'source': str(source), 'status': 'archived', 'saved_bytes': source.stat().st_size - target.stat().st_size}
    finally:
        temporary.unlink(missing_ok=True)


def original_retained(source):
    """保留标记只按存在判断；损坏内容、目录或悬空链接也禁止清理。"""
    marker = Path(str(Path(source).resolve()) + '.archive-retain')
    try:
        marker.lstat()
    except FileNotFoundError:
        return False
    return True


def cleanup(item, *, permanent=False):
    if original_retained(item['source']):
        raise ValueError('原片有显式保留标记，禁止删除或Trash')
    check_source(item)
    source = Path(item['source'])
    saved = archive_receipt(source)
    if manifest_identity(saved['legacy_row']) != manifest_identity(item['legacy_row']):
        raise ValueError('归档记录与会话清单不匹配，不能清理')
    if any(value != saved[key] for key, value in source_snapshot(source).items() if key in saved):
        raise ValueError('原片已变化，不能清理')
    if source.suffix.lower() == '.wav':
        verify_wav_output(saved['source_info'], archive_path(source))
    else:
        source_info = saved['source_info']
        if 'timestamp_max_adjustment_us' not in source_info:
            source_info = probe(source, frames=True)
        verify_output(source_info, archive_path(source))
    check_source(item)
    if original_retained(source):
        raise ValueError('原片有显式保留标记，禁止删除或Trash')
    # Move aside and verify the exact file before retiring it. If a concurrent
    # replacement reaches the path first, put it back without overwriting anything.
    staging = Path(tempfile.mkdtemp(prefix='.archive-retire-', dir=source.parent))
    held = staging / source.name
    try:
        source.rename(held)
        current = source_snapshot(held)
        if (any(current[key] != item[key] for key in current if key in item)
                or any(current[key] != saved[key] for key in current if key in saved)):
            raise ValueError('原片在回收时改变，保留原片')
        expected = saved.get('input_sha256') or saved['legacy_row'].get('sha256')
        if not expected or source_digest(held) != expected:
            raise ValueError('原片指纹与归档回执不符，保留原片')
        if original_retained(source):
            raise ValueError('原片有显式保留标记，禁止删除或Trash')
        if permanent:
            held.unlink()
        else:
            command(['trash', str(held)])
            if held.exists():
                raise ValueError('Trash返回成功但原片仍存在')
    except Exception:
        if held.exists():
            try:
                os.link(held, source)
            except FileExistsError as error:
                raise ValueError(f'原路径已有文件，待回收文件保留在 {held}') from error
            held.unlink()
        raise
    finally:
        if not held.exists():
            staging.rmdir()
    saved['cleanup'] = {'mode': 'deleted' if permanent else 'trashed', 'at': datetime.now(timezone.utc).isoformat()}
    atomic_json(receipt_path(source), saved)
    return {'source': str(source), 'status': saved['cleanup']['mode'],
            'released_bytes': saved['source_stat']['size'] if permanent else 0}


def configure_parser(commands):
    parser = commands.add_parser('archive', help='已完成直播录像归档，默认只读')
    parser.add_argument('action', choices=('inspect', 'plan', 'run', 'verify', 'cleanup'))
    parser.add_argument('--sessions-root', required=True, type=Path)
    parser.add_argument('--session', action='append', default=[])
    parser.add_argument('--max-files', type=int, default=1)
    parser.add_argument('--execute', action='store_true')
    parser.add_argument('--permanent', action='store_true', help='cleanup时永久删除已验收原片；否则移入Trash')


def main(args):
    if args.max_files < 1 or args.permanent and args.action != 'cleanup':
        raise ValueError('max-files须为正数；permanent仅用于cleanup')
    items = inventory(args.sessions_root, args.session)
    if args.action in ('inspect', 'plan') or args.action in ('run', 'cleanup') and not args.execute:
        print(json.dumps({'read_only': True, 'items': items}, ensure_ascii=False))
        return 0
    results = []
    with writer_lock(args.sessions_root) as lock_fd:
        for item in items:
            if len(results) >= args.max_files:
                break
            eligible = item['action'] == ('encode' if args.action == 'run' else 'archived')
            if not eligible or args.action == 'cleanup' and not Path(item['source']).exists():
                continue
            try:
                if args.action == 'run':
                    result = encode(item, lock_fd)
                elif args.action == 'cleanup':
                    result = cleanup(item, permanent=args.permanent)
                else:
                    saved = archive_receipt(item['source'])
                    if Path(item['source']).suffix.lower() == '.wav':
                        verify_wav_output(saved['source_info'], Path(item['output']))
                    else:
                        verify_output(saved['source_info'], Path(item['output']))
                    result = {'source': item['source'], 'status': 'verified'}
                results.append(result)
            except ArchiveSkip as skip:
                results.append(retain_original(item, skip))
            except (ValueError, OSError, subprocess.SubprocessError) as error:
                results.append({'source': item['source'], 'status': 'failed', 'error': str(error)})
    print(json.dumps({'results': results}, ensure_ascii=False))
    return 1 if any(r['status'] == 'failed' for r in results) else 0

"""Explicit offload and restore of completed recordings. No cold writes in the hourly job."""

import argparse
import hashlib
import json
import os
import plistlib
import re
import shutil
import subprocess
import tempfile
import time
from contextlib import ExitStack
from datetime import datetime, timezone
from pathlib import Path

from . import recording_archive as archive
from .archive_media import archive_path, archived_input, file_stat
from .live_share import atomic_json

NAMESPACE = 'recording-cold-v1'
SHA = re.compile(r'[a-f0-9]{64}')


def digest(path):
    with path.open('rb') as stream:
        return hashlib.file_digest(stream, 'sha256').hexdigest()


def object_path(volume, source, kind):
    key = hashlib.sha256(source.encode()).hexdigest()
    filename = Path(source).name + ('.mp4' if kind == 'archive' else '')
    return volume / NAMESPACE / key[:2] / key / filename


def load(path):
    data = json.loads(path.read_text())
    if data.get('version') != 1 or not data.get('volume_uuid') or not isinstance(data.get('files'), dict):
        raise ValueError('invalid cold storage ledger')
    return data


def volume_device(volume, uuid):
    if volume != volume.resolve() or not volume.is_mount():
        raise ValueError('cold storage volume is not mounted')
    metadata = plistlib.loads(subprocess.check_output(['diskutil', 'info', '-plist', str(volume)]))
    if str(metadata.get('VolumeUUID', '')).upper() != uuid.upper():
        raise ValueError('cold storage volume UUID mismatch')
    return volume.stat().st_dev


def cold_status(item, ledger, volume=None, device=None):
    """Recognize a receipt only for the same source identity and compatible inventory."""
    if item.get('reason') in {'referenced_by_unfinished_session', 'conflicting_source_identity', 'symlink_source'}:
        return
    source = item['source']
    entry = ledger['files'].get(source)
    if not entry:
        return
    kind = entry['kind']
    original = Path(source)
    local = archive_path(source) if kind == 'archive' else original
    if kind not in {'archive', 'original'} or not SHA.fullmatch(entry['sha256']):
        raise ValueError('invalid cold storage entry')
    if (item['source_stat'] != entry['source_stat']
            or item['legacy_row'].get('sha256') != entry['source_sha256']):
        return
    if local.exists() or original.exists() or local.is_symlink() or original.is_symlink():
        return
    state = 'offline'
    if volume is not None and device is not None:
        target = object_path(volume, source, kind)
        try:
            st = target.stat()
            state = ('present' if target.is_file() and target == target.resolve()
                     and st.st_dev == device and st.st_size == entry['media_stat']['size'] else 'mismatch')
        except FileNotFoundError:
            state = 'missing'
    return state


def copy_verified(source, target, *, expected, device, mtime_ns=None):
    """Read back the copy and publish without replacing existing data."""
    ancestor = next(parent for parent in target.parents if parent.exists())
    if ancestor != ancestor.resolve() or ancestor.stat().st_dev != device:
        raise ValueError('destination mount or path changed')
    target.parent.mkdir(parents=True, exist_ok=True)
    if target != target.resolve() or target.parent.stat().st_dev != device:
        raise ValueError('destination mount or path changed')
    if target.exists():
        if not target.is_file() or digest(target) != expected:
            raise ValueError('existing destination has different content')
        if mtime_ns is not None and target.stat().st_mtime_ns != mtime_ns:
            raise ValueError('existing destination has different timestamp')
        return
    with tempfile.NamedTemporaryFile(dir=target.parent, prefix='.cold-', delete=False) as stream:
        temporary = Path(stream.name)
        try:
            with source.open('rb') as media:
                shutil.copyfileobj(media, stream, length=1024 * 1024)
            stream.flush()
            os.fsync(stream.fileno())
            if digest(temporary) != expected or target.parent.stat().st_dev != device:
                raise ValueError('destination verification failed')
            if mtime_ns is not None:
                os.utime(temporary, ns=(mtime_ns, mtime_ns))
                if temporary.stat().st_mtime_ns != mtime_ns:
                    raise ValueError('destination cannot preserve original timestamp')
            # The shared archive locks serialize writes to these managed paths.
            if target.exists() or target.is_symlink():
                raise ValueError('destination appeared during copy')
            temporary.rename(target)
        finally:
            temporary.unlink(missing_ok=True)


def candidate(item, cutoff):
    source = Path(item['source'])
    if (source.suffix != '.mkv' or item['source_stat']['mtime_ns'] >= cutoff * 1e9
            or archive.original_retained(source)):
        return
    # Use the capture timestamp as well; legacy names require separate dating evidence.
    match = re.search(r'\d{8}T\d{6}Z', source.name)
    if not match or datetime.strptime(match[0], '%Y%m%dT%H%M%SZ').replace(tzinfo=timezone.utc).timestamp() >= cutoff:
        return
    if item['action'] == 'archived' and not source.exists():
        return 'archive', archived_input(item['legacy_row'])
    if (item['action'] == 'skip' and source.is_file() and not archive_path(source).exists()
            and item.get('reason') not in {'referenced_by_unfinished_session', 'conflicting_source_identity',
                                           'external_media', 'symlink_source', 'unverified_output_exists'}
             and file_stat(source) == {key: item['legacy_row'][key] for key in ('size', 'mtime_ns')}):
        return 'original', source


def offload(item, selected, ledger_path, ledger, volume, device):
    kind, local = selected
    source = item['source']
    if local != local.resolve() or not local.is_file():
        raise ValueError('local recording is not a regular canonical file')
    archive.no_writer(local)
    before = file_stat(local)
    checksum = digest(local)
    source_sha = item['legacy_row'].get('sha256')
    if kind == 'original' and source_sha and checksum != source_sha:
        raise ValueError('original no longer matches its session manifest')
    target = object_path(volume, source, kind)
    copy_verified(local, target, expected=checksum, device=device)
    entry = {'kind': kind, 'sha256': checksum, 'source_sha256': source_sha, 'source_stat': item['source_stat'],
             'media_stat': before, 'workflows': item['workflows'], 'verified_at': datetime.now(timezone.utc).isoformat()}
    old_entry = ledger['files'].get(source)
    if old_entry and any(old_entry[k] != entry[k] for k in ('kind', 'sha256', 'source_stat', 'media_stat')):
        raise ValueError('refusing to replace a different cold receipt')
    if (file_stat(local) != before or any(json.loads(Path(w).read_text()).get('stage') != 'completed'
                                         for w in item['workflows']) or archive.original_retained(source)):
        raise ValueError('source or workflow changed during copy')
    archive.no_writer(local)
    if volume_device(volume, ledger['volume_uuid']) != device or target.stat().st_size != before['size']:
        raise ValueError('verified destination became unavailable')
    ledger['files'][source] = entry
    atomic_json(ledger_path, ledger)
    subprocess.run(['trash', str(local)], check=True)
    if local.exists():
        raise ValueError('Trash did not remove the original local path')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('action', choices=('offload', 'restore'))
    parser.add_argument('--sessions-root', type=Path, action='append', required=True)
    parser.add_argument('--session', required=True, help='exact workflow directory name')
    parser.add_argument('--ledger', type=Path, required=True)
    parser.add_argument('--volume', type=Path, required=True)
    parser.add_argument('--volume-uuid', required=True)
    parser.add_argument('--execute', action='store_true')
    args = parser.parse_args()
    from .archive_daily import plan
    from .deployment import require_running

    roots = sorted({root.resolve(strict=True) for root in args.sessions_root})
    device = volume_device(args.volume, args.volume_uuid) if args.execute else None
    with ExitStack() as stack:
        if args.execute:
            require_running('archive', new_work=True)
            for root in roots:
                stack.enter_context(archive.writer_lock(root))
        ledger = (load(args.ledger) if args.ledger.exists() else
                  {'version': 1, 'volume_uuid': args.volume_uuid, 'files': {}})
        if ledger['volume_uuid'].upper() != args.volume_uuid.upper():
            raise ValueError('ledger is bound to a different volume')
        count, byte_count = 0, 0
        cutoff = time.time() - 7 * 86400
        for item in plan(roots):
            if (item.get('reason') == 'symlink_source'
                    or not any(Path(w).parent.name == args.session for w in item['workflows'])):
                continue
            source = item['source']
            if args.action == 'offload':
                selected = candidate(item, cutoff)
                if selected is None:
                    continue
                _, local = selected
                byte_count += local.stat().st_size
                if args.execute:
                    offload(item, selected, args.ledger, ledger, args.volume, device)
            else:
                if Path(source).resolve() != Path(source):
                    raise ValueError('refusing to restore through a symlink')
                entry = ledger['files'].get(source)
                if (not entry or entry['source_stat'] != item['source_stat']
                        or entry['source_sha256'] != item['legacy_row'].get('sha256')):
                    continue
                kind = entry['kind']
                if kind not in {'archive', 'original'} or not SHA.fullmatch(entry['sha256']):
                    raise ValueError('invalid cold storage entry')
                local = archive_path(source) if kind == 'archive' else Path(source)
                byte_count += entry['media_stat']['size']
                if args.execute:
                    remote = object_path(args.volume, source, kind)
                    if remote != remote.resolve() or remote.stat().st_dev != device:
                        raise ValueError('cold recording is outside the expected volume')
                    copy_verified(remote, local, expected=entry['sha256'], device=local.parent.stat().st_dev,
                                  mtime_ns=entry['media_stat']['mtime_ns'])
                    if kind == 'archive':
                        archived_input(item['legacy_row'])
            count += 1
        print(json.dumps({'action': args.action, 'executed': args.execute, 'count': count, 'bytes': byte_count}))


if __name__ == '__main__':
    main()

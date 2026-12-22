"""本地归档文件定位。旧来源身份保留，压缩副本不冒充原片。"""
import json
from pathlib import Path

ARCHIVE_SUFFIXES = {'.mkv': '.mp4', '.wav': '.opus'}


def archive_path(source):
    source = Path(source).resolve()
    ext = ARCHIVE_SUFFIXES.get(source.suffix.lower(), '.mp4')
    return source.parent / 'archive' / (source.name + ext)


def receipt_path(source):
    return archive_path(source).with_suffix('.json')


def file_stat(path):
    stat = Path(path).stat()
    return {'size': stat.st_size, 'mtime_ns': stat.st_mtime_ns}


def manifest_identity(row):
    return {key: row.get(key) for key in ('size', 'mtime_ns', 'sha256')}


def receipt_identities(saved):
    yield manifest_identity(saved['legacy_row'])
    if 'input_sha256' in saved:
        yield {**saved['source_stat'], 'sha256': saved['input_sha256']}


def archive_receipt(source):
    source = Path(source).resolve()
    target = archive_path(source)
    saved = json.loads(receipt_path(source).read_text())
    if (saved.get('status') != 'archived' or saved.get('source') != str(source)
            or saved.get('output') != str(target) or not target.is_file()
            or saved.get('output_stat') != file_stat(target)):
        raise ValueError('归档副本或完成记录不匹配：' + str(source))
    return saved


def resolve_media(source, *, expected_sha=None, video=False):
    """原片优先；原片缺失时，只使用已验收的固定位置副本。"""
    source = Path(source).resolve()
    if source.is_file():
        if video:
            from .media_codec import prepare_video
            return prepare_video(source, expected_sha=expected_sha)[0]
        return source
    saved = archive_receipt(source)
    if expected_sha is not None and not any(row['sha256'] == expected_sha for row in receipt_identities(saved)):
        raise ValueError('归档记录与请求的旧来源不一致')
    return archive_path(source)


def archived_input(row):
    """核对旧来源的大小/时间身份；不将旧SHA用于验证压缩副本。"""
    saved = archive_receipt(row['path'])
    if manifest_identity(row) not in receipt_identities(saved):
        raise ValueError('归档记录与请求的旧来源不一致')
    return archive_path(row['path'])


def source_paths(root, suffixes, *, recursive=False):
    """扫描时把已迁移原片作为逻辑输入列一次，不重复列压缩副本。"""
    root = Path(root).resolve()
    wanted = {suffix.lower() for suffix in suffixes}
    files = root.rglob('*') if recursive else root.iterdir()
    paths = {p for p in files if p.is_file() and p.suffix.lower() in wanted
             and not any(part in {'.codec-media', 'archive'} or part.startswith('.archive-retire-')
                         for part in p.relative_to(root).parts)}
    receipt_suffixes = ARCHIVE_SUFFIXES.keys() & wanted
    if receipt_suffixes:
        pattern = '**/archive/*.json' if recursive else 'archive/*.json'
        for receipt in root.glob(pattern):
            if (not receipt.is_file()
                    or any(part == '.codec-media' or part.startswith('.archive-retire-')
                           for part in receipt.relative_to(root).parts)):
                continue
            name = receipt.name.removesuffix('.json')
            if Path(name).suffix.lower() not in receipt_suffixes:
                continue
            # 只按固定文件名枚举，留给本场筛选后的读取去验收。
            # 不能让另一旧场的坏回执阻断当前直播的离线处理。
            source = receipt.parent.parent / name
            if not source.exists():
                paths.add(source)
    return sorted(paths)

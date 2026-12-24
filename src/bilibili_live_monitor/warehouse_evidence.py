"""有界、可丢弃的回填线索缓存。命中前必须核对现有完整输入指纹。"""

import hmac
import json
import os
import stat
import tempfile
import zlib

from .warehouse_freshness import digest, encoded

# 单槽最多 24 MiB，64 个槽；撞槽或失效只会重建，不改变候选。
_SLOTS = 64
_MAX_PACKED = 24 * 2**20
_MAX_BODY = 192 * 2**20
_VERSION = 2


class EvidenceCache:
    def __init__(self, freshness):
        self.freshness = freshness
        self.dir = freshness.directory / 'evidence-v1'

    def enabled(self):
        try:
            mode = self.dir.lstat().st_mode
        except OSError:
            return False
        return stat.S_ISDIR(mode) and mode & 0o077 == 0

    def _slot(self, workspace):
        identity = digest([self.freshness.namespace, str(workspace)])
        return self.dir / f'{int(identity[:8], 16) % _SLOTS:02x}.cache'

    def _header(self, workspace, fingerprint, start, cutoff):
        return encoded([_VERSION, os.environ.get('BILI_RELEASE_ID'), self.freshness.namespace,
                        str(workspace), fingerprint, start, cutoff])

    def read(self, workspace, fingerprint, start, cutoff):
        if not self.freshness.has_key or not self.enabled():
            return None
        try:
            fd = os.open(self._slot(workspace), os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
            with os.fdopen(fd, 'rb') as handle:
                st = os.fstat(handle.fileno())
                if not stat.S_ISREG(st.st_mode) or st.st_size > _MAX_PACKED + 32:
                    return None
                seal, packed = handle.read(32), handle.read(_MAX_PACKED + 1)
            key = self.freshness.key
            mac = hmac.new(key, self._header(workspace, fingerprint, start, cutoff), 'sha256')
            mac.update(packed)
            if not hmac.compare_digest(seal, mac.digest()):
                return None
            decoder = zlib.decompressobj()
            body = decoder.decompress(packed, _MAX_BODY + 1)
            if not decoder.eof or len(body) > _MAX_BODY:
                return None
            return json.loads(body)
        except (OSError, ValueError, zlib.error, RecursionError):
            return None

    def write(self, workspace, fingerprint, start, cutoff, evidence):
        if not self.enabled():
            return
        path = self._slot(workspace)
        temp = None
        try:
            body = json.dumps(evidence, ensure_ascii=True, separators=(',', ':')).encode()
            if len(body) > _MAX_BODY:
                return
            packed = zlib.compress(body, 1)
            if len(packed) > _MAX_PACKED:
                return
            self.freshness.ensure_key()
            mac = hmac.new(self.freshness.key, self._header(workspace, fingerprint, start, cutoff), 'sha256')
            mac.update(packed)
            with tempfile.NamedTemporaryFile(dir=self.dir, prefix='.evidence-', delete=False) as handle:
                temp = handle.name
                handle.write(mac.digest())
                handle.write(packed)
            os.replace(temp, path)
        except (OSError, ValueError, TypeError, RecursionError):
            pass  # 缓存是可丢弃的加速层。
        finally:
            if temp is not None:
                try:
                    os.unlink(temp)
                except OSError:
                    pass

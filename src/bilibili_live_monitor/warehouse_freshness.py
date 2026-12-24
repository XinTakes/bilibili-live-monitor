"""私有回填收据：只保存作用域、内容与实际身份查询的指纹。"""
from __future__ import annotations

import hashlib
import hmac
import json
import os
import re
import tempfile
from pathlib import Path

# 改动来源投影、身份叠加、汇总、渲染或验证规则时递增。
POLICY_VERSION = 3
ACCOUNTING_MISMATCH = 'skipped_accounting_mismatch'
_HEX = re.compile(r'[0-9a-f]{64}')


def encoded(value):
    return json.dumps(value, ensure_ascii=True, sort_keys=True, separators=(',', ':')).encode()


def digest(value):
    return hashlib.sha256(encoded(value)).hexdigest()


def write_private_json(path: Path, value):
    fd, temp = tempfile.mkstemp(prefix='.' + path.name + '.', dir=path.parent)
    try:
        with os.fdopen(fd, 'wb') as handle:
            handle.write(encoded(value))
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temp, path)
    finally:
        Path(temp).unlink(missing_ok=True)


class _Lookups:
    def __init__(self, mapping, accessed):
        self.mapping = mapping
        self.accessed = accessed

    def get(self, key, default=None):
        self.accessed.add(key)
        return self.mapping.get(key, default)


class Freshness:
    def __init__(self, directory: Path, warehouse: Path):
        self.directory = directory
        self.namespace = str(warehouse.resolve())
        self.secret_path = directory / 'key.json'
        self.secret = self._read(self.secret_path)
        self.has_key = isinstance(self.secret, str) and _HEX.fullmatch(self.secret) is not None
        if not self.has_key:
            self.secret = os.urandom(32).hex()
        self.key = bytes.fromhex(self.secret)
        self.indexes = {}

    @staticmethod
    def _read(path):
        # 私有状态不可读、缺失或损坏时只会多做回填。
        try:
            if not path.is_symlink() and path.is_file():
                return json.loads(path.read_bytes())
        except (OSError, ValueError, RecursionError):
            pass
        return None

    def _path(self, session):
        return self.directory / (digest([self.namespace, str(session.resolve())]) + '.json')

    def receipt_path(self, session):
        return self._path(session)

    def ensure_key(self):
        # 并行启动前由父进程调用，避免多个 worker 竞争写 key.json。
        if not self.has_key:
            write_private_json(self.secret_path, self.secret)
            self.has_key = True

    def _token(self, key):
        return hmac.digest(self.key, encoded(key), 'sha256').hex()

    def outcome(self, session, basis, maps):
        record = self._read(self._path(session)) if self.has_key else None
        if not isinstance(record, dict) or record.get('policy') != POLICY_VERSION:
            return None
        outcome = record.get('outcome', 'fresh')
        if outcome not in ('fresh', ACCOUNTING_MISMATCH):
            return None
        basis_tag = self._basis_tag(basis, outcome)
        if record.get('basis') != basis_tag:
            return None
        deps = record.get('deps')
        if not isinstance(deps, list) or len(deps) != len(maps):
            return None
        selected = []
        for tokens, mapping in zip(deps, maps, strict=True):
            if not isinstance(tokens, list) or any(not isinstance(t, str) or not _HEX.fullmatch(t) for t in tokens):
                return None
            if not tokens:
                selected.append([])
                continue
            ident = id(mapping)
            if ident not in self.indexes:
                self.indexes[ident] = (mapping, {self._token(k): v for k, v in mapping.items()})
            index = self.indexes[ident][1]
            selected.append([index.get(token) for token in tokens])
        seal = record.get('seal')
        if (isinstance(seal, str) and _HEX.fullmatch(seal) is not None
                and hmac.compare_digest(self._token([POLICY_VERSION, basis_tag, deps, selected]), seal)):
            return outcome
        return None

    def matches(self, session, basis, maps):
        return self.outcome(session, basis, maps) == 'fresh'

    def _basis_tag(self, basis, outcome):
        # 保持旧成功收据可用；保守跳过的原因进入独立的指纹输入。
        return self._token(basis if outcome == 'fresh' else [outcome, basis])

    def remember(self, session, basis, maps, accesses, *, outcome='fresh'):
        if outcome not in ('fresh', ACCOUNTING_MISMATCH):
            raise ValueError('无效的回填缓存结果')
        pairs = [sorted((self._token(key), mapping.get(key)) for key in keys)
                 for mapping, keys in zip(maps, accesses, strict=True)]
        deps = [[token for token, _ in group] for group in pairs]
        values = [[value for _, value in group] for group in pairs]
        basis_tag = self._basis_tag(basis, outcome)
        if not self.has_key:
            write_private_json(self.secret_path, self.secret)
            self.has_key = True
        write_private_json(self._path(session), {
            'policy': POLICY_VERSION, 'basis': basis_tag, 'deps': deps,
            'seal': self._token([POLICY_VERSION, basis_tag, deps, values]),
            **({'outcome': outcome} if outcome != 'fresh' else {}),
        })


def trace(maps):
    accesses = [set() for _ in maps]
    return tuple(_Lookups(mapping, keys) for mapping, keys in zip(maps, accesses, strict=True)), accesses

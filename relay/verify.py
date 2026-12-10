import hashlib
import secrets
from threading import Lock
from time import monotonic_ns

from .errors import RelayError
from .medium import identity, open_seal

ROUND_LIMIT = 512 * 1024


class VerifySession:
    """一次可暂停的分段核验，状态只在本会话锁内变化。"""

    def __init__(self, seal):
        self.token = secrets.token_hex(8)
        self.key = seal.key
        self.size = seal.size
        self.expected = seal.sha256
        self.offset = 0
        self.digest = hashlib.sha256()
        self.fingerprint = None
        self.state = 'active'
        self.result = None
        self.observed = None
        self.rounds = 0
        self.lock = Lock()
        self.created_ns = monotonic_ns()
        self.updated_ns = self.created_ns

    def snapshot(self):
        return {'session': self.token, 'key': self.key, 'state': self.state,
                'confirmed': self.offset, 'total': self.size, 'rounds': self.rounds,
                'expected': self.expected, 'observed': self.observed, 'result': self.result,
                'created_ns': self.created_ns, 'updated_ns': self.updated_ns}


class VerifyLedger:
    """进程内分段核验会话簿。会话绑定封存标识与介质指纹，介质变化作废旧进度。"""

    def __init__(self, catalog):
        self.catalog = catalog
        self.lock = Lock()
        self.sessions = {}

    def _find(self, seal, token):
        if not isinstance(token, str) or not token.isascii() or not token.isalnum():
            raise RelayError(404, 'unknown_session', '没有该核验会话')
        with self.lock:
            session = self.sessions.get(token)
        if session is None or session.key != seal.key:
            raise RelayError(404, 'unknown_session', '没有该核验会话')
        return session

    def snapshot(self, seal, token):
        session = self._find(seal, token)
        with session.lock:
            return session.snapshot()

    def advance(self, seal, token, limit):
        session = self._find(seal, token) if token is not None else VerifySession(seal)
        with session.lock:
            if session.state == 'stale':
                raise RelayError(409, 'medium_changed', '核验期间归档介质已变化，旧进度已作废')
            if session.state == 'complete':
                raise RelayError(409, 'session_closed', '该核验会话已完结')
            amount = min(limit, ROUND_LIMIT, session.size - session.offset)
            with open_seal(self.catalog, seal) as handle:
                fingerprint = identity(handle)
                if session.fingerprint is None:
                    session.fingerprint = fingerprint
                elif fingerprint != session.fingerprint:
                    session.state = 'stale'
                    session.updated_ns = monotonic_ns()
                    raise RelayError(409, 'medium_changed', '核验期间归档介质已变化，旧进度已作废')
                handle.seek(session.offset)
                try:
                    block = handle.read(amount)
                except OSError as error:
                    raise RelayError(409, 'medium_read', '介质核验读取失败') from error
                if len(block) != amount:
                    session.state = 'stale'
                    session.updated_ns = monotonic_ns()
                    raise RelayError(409, 'medium_changed', '核验期间归档介质已变化，旧进度已作废')
                session.digest.update(block)
                session.offset += amount
                if session.offset == session.size:
                    session.observed = session.digest.hexdigest()
                    if fingerprint != identity(handle):
                        session.state = 'stale'
                        session.updated_ns = monotonic_ns()
                        raise RelayError(409, 'medium_changed', '核验期间归档介质已变化，旧进度已作废')
                    session.result = 'match' if session.observed == seal.sha256 else 'mismatch'
                    session.state = 'complete'
            session.rounds += 1
            session.updated_ns = monotonic_ns()
            if token is None:
                with self.lock:
                    self.sessions[session.token] = session
            return {**session.snapshot(), 'round_bytes': amount, 'limit': limit}

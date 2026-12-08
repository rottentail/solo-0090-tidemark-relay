import hashlib

from .errors import RelayError
from .medium import identity, open_seal


def inspect(catalog, seal):
    digest = hashlib.sha256()
    with open_seal(catalog, seal) as handle:
        before = identity(handle)
        consumed = 0
        while consumed < seal.size:
            try:
                chunk = handle.read(min(256 * 1024, seal.size - consumed))
            except OSError as error:
                raise RelayError(409, 'medium_read', '介质核验读取失败') from error
            if not chunk:
                break
            digest.update(chunk)
            consumed += len(chunk)
        changed = before != identity(handle) or consumed != seal.size
    observed = digest.hexdigest()
    status = 'changed_during_read' if changed else 'match' if observed == seal.sha256 else 'mismatch'
    return {'key': seal.key, 'status': status, 'bytes': consumed, 'expected': seal.sha256, 'observed': observed}

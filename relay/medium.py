import os
import stat
from contextlib import contextmanager

from .errors import RelayError


def identity(file):
    info = os.fstat(file.fileno())
    return info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns, info.st_ctime_ns


@contextmanager
def open_seal(catalog, seal):
    try:
        fd = os.open(catalog.path(seal), os.O_RDONLY | os.O_NONBLOCK | os.O_NOFOLLOW)
    except OSError as error:
        raise RelayError(409, 'medium_unavailable', '归档介质不可打开') from error
    try:
        with os.fdopen(fd, 'rb', buffering=0, closefd=False) as handle:
            info = os.fstat(handle.fileno())
            if not stat.S_ISREG(info.st_mode) or info.st_size != seal.size:
                raise RelayError(409, 'seal_length', '归档介质与封存长度不符')
            yield handle
    finally:
        os.close(fd)

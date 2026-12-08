from dataclasses import dataclass

from .errors import RelayError


@dataclass(frozen=True)
class Window:
    start: int
    end: int
    total: int
    partial: bool

    def headers(self):
        headers = {'Content-Length': str(self.end - self.start)}
        if self.partial:
            headers['Content-Range'] = f'bytes {self.start}-{self.end - 1}/{self.total}'
        return headers


def select_window(query, total):
    if 'start' not in query and 'end' not in query:
        return Window(0, total, total, False)
    try:
        start_text, end_text = query['start'], query['end']
        if not all(value.isascii() and value.isdecimal() and len(value) <= 19
                   for value in (start_text, end_text)):
            raise ValueError('invalid offset')
        start, end = int(start_text), int(end_text)
        if 0 <= start < end <= total:
            return Window(start, end, total, True)
    except (KeyError, ValueError):
        pass
    raise RelayError(416, 'unsatisfiable_window', '读窗口超出封存范围或为空')

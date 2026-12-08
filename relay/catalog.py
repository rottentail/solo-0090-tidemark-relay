import json
from dataclasses import dataclass

from .errors import RelayError


@dataclass(frozen=True)
class Seal:
    key: str
    cruise: str
    label: str
    size: int
    sha256: str


class Catalog:
    def __init__(self, directory):
        self.directory = directory
        rows = json.loads((directory / 'seals.json').read_text(encoding='utf-8'))
        self.seals = {}
        for row in rows:
            seal = Seal(**row)
            if not seal.key.isascii() or not seal.key.replace('-', '').isalnum():
                raise ValueError('归档标识非法')
            if seal.key in self.seals or seal.size <= 0 or len(bytes.fromhex(seal.sha256)) != 32:
                raise ValueError('封存目录非法')
            self.seals[seal.key] = seal

    def get(self, key):
        seal = self.seals.get(key)
        if seal is None:
            raise RelayError(404, 'unknown_seal', '没有该封存片段')
        return seal

    def path(self, seal):
        return self.directory / (seal.key + '.capture')

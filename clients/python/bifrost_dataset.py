"""Legacy DS18 marker format for protected keys and cold image validation."""
from dataclasses import dataclass
import secrets
import struct
import zlib


class Isolated(Exception):
    """The image or its dataset marker is inconsistent."""


@dataclass(frozen=True)
class Stamp:
    dataset: bytes
    generation: int
    revision: int
    nonce: bytes

    @classmethod
    def fresh(cls):
        return cls(secrets.token_bytes(16), 1, 0, secrets.token_bytes(16))

    def advance(self, *, rotate=False):
        return Stamp(self.dataset, self.generation+int(rotate), self.revision+1,
                     secrets.token_bytes(16))

    def encode(self):
        if (not isinstance(self.dataset, bytes) or len(self.dataset) != 16
                or not isinstance(self.nonce, bytes) or len(self.nonce) != 16
                or type(self.generation) is not int or type(self.revision) is not int
                or not 1 <= self.generation <= self.revision+1 < 2**64):
            raise Isolated("invalid marker")
        raw = struct.pack(">4s16sQQ16s", b"DS18", self.dataset, self.generation,
                          self.revision, self.nonce)
        return raw+zlib.crc32(raw).to_bytes(4, "big")

    @classmethod
    def parse(cls, raw):
        if type(raw) is not bytes or len(raw) != 56:
            raise Isolated("missing or truncated marker")
        stamp = cls(*struct.unpack(">16sQQ16s", raw[4:-4]))
        if stamp.encode() != raw:
            raise Isolated("damaged marker")
        return stamp

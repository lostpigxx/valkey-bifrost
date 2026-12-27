"""A shared control log in its own TiKV cluster via Bifrost conditional writes."""
from contextlib import contextmanager
from hashlib import sha256
import json
import secrets
import struct

from bifrost import Client, Ticket
from bifrost_control import digest, pack
from bifrost_dataset import InFlight, Isolated
from bifrost_inbox import name, scan

PAGE = 900_000
# Format, PD + restore IDs, stream, ordinal, digest, append nonce, page count.
HEADER = struct.Struct(">4s16s32sQ32s16sB")


def _identity(key, pair):
    value, token = pair
    Client._versions(Ticket(b"", key, b"", b""), 1, [token], 1)
    raw = bytes.fromhex(token.decode("ascii"))
    if any(raw[42:50]) or raw[50] != int(value is not None):
        raise Isolated("control keys must be persistent strings")
    return raw[2:18]


def prefix(stream):
    return b"{bfc19:"+name(stream)+b"}:"


def probe(client, stream):
    """For initial operator provisioning only. Never called to rebind a worker."""
    key = prefix(stream)+b"head"
    where = _identity(key, client.read("BR.GETV", key))
    if not any(where[:8]):
        raise Isolated("control authority requires TiKV")
    return where.hex()


class Authority:
    def __init__(self, client, stream, location):
        self.client = client
        self.files = (client.path,)
        self.prefix = prefix(stream)
        self.head = self.prefix+b"head"
        self.route = sha256(self.prefix).digest()
        self.location = bytes.fromhex(location)
        if len(self.location) != 16 or not any(self.location[:8]) or self.location.hex() != location:
            raise ValueError("pin the independent TiKV allocation")

    def validate_site(self, location):
        if location[:16] == self.location[:8].hex():
            raise Isolated("business and control require independent PD clusters")

    def _read(self, *keys):
        pairs = self.client.read("BR.MGETV", *keys)
        for key, pair in zip(keys, pairs, strict=True):
            if _identity(key, pair) != self.location:
                raise Isolated("control cluster or restore identity changed")
        return pairs

    def _header(self, raw):
        if not isinstance(raw, bytes) or len(raw) != HEADER.size:
            raise Isolated("bad control header")
        fmt, at, route, n, link, nonce, pages = HEADER.unpack(raw)
        if (fmt, at, route) != (b"BC19", self.location, self.route) or not 1 <= pages <= 3:
            raise Isolated("foreign control header")
        return n, link, nonce, pages

    def _key(self, n, page=0):
        return self.prefix+struct.pack(">QB", n, page)

    def exists(self):
        return self._read(self.head)[0][0] is not None

    def _entry(self, n, first=None):
        if first is None:
            first = self._read(self._key(n))[0][0]
        if not first or len(first) < HEADER.size+32:
            raise Isolated("missing control history")
        header = first[:HEADER.size]
        index, link, _, count = self._header(header)
        pieces = [first]
        if count > 1:
            pieces.extend(row[0] for row in self._read(*(self._key(n, i) for i in range(1, count))))
        if (index != n or any(not piece for piece in pieces)
                or any(len(piece) != PAGE for piece in pieces[:-1]) or len(pieces[-1]) > PAGE):
            raise Isolated("invalid control pages")
        frame = b"".join(pieces)[HEADER.size:]
        if sha256(header+frame[:-32]).digest() != frame[-32:]:
            raise Isolated("damaged control frame")
        parent, data = frame[:32], frame[32:-32]
        if digest(n, parent, data) != link:
            raise Isolated("damaged control entry")
        state = json.loads(data)
        if pack(state) != data or not isinstance(state, dict):
            raise Isolated("noncanonical control entry")
        return header, parent, state

    def _snapshot(self):
        head, token = self._read(self.head)[0]
        n, link, _, _ = self._header(head)
        header, _, state = self._entry(n)
        if header != head:
            raise Isolated("head does not match immutable history")
        return state, n, link, token

    def snapshot(self):
        state, _, link, _ = self._snapshot()
        return state, link.hex()

    def history(self):
        head = self._read(self.head)[0][0]
        end = self._header(head)[0]
        parent = bytes(32)
        for n in range(end+1):
            header, prev, state = self._entry(n)
            if prev != parent or (n == end and header != head):
                raise Isolated("control chain diverged")
            parent = self._header(header)[1]
            yield state

    def _append(self, token, n, parent, state):
        data = pack(state)
        link = digest(n, parent, data)
        count = (HEADER.size+64+len(data)+PAGE-1)//PAGE
        if count > 3:
            raise ValueError("control entry too large")
        header = HEADER.pack(b"BC19", self.location, self.route, n, link, secrets.token_bytes(16), count)
        frame = header+parent+data
        frame += sha256(frame).digest()
        keys = [self._key(n, page) for page in range(count)]
        terms = [(self.head, token, "SET", header)]
        for i, (key, (raw, version)) in enumerate(zip(keys, self._read(*keys), strict=True)):
            if raw is not None:
                raise InFlight("occupied control ordinal")
            terms.append((key, version, "SET", frame[i*PAGE:(i+1)*PAGE]))
        answer = self.client.applyv(*terms, label=header)
        if not answer.applied:
            raise InFlight("another control transition won")
        for term, version in zip(terms, answer.versions, strict=True):
            if _identity(term[0], (term[3], version)) != self.location:
                raise Isolated("unexpected control grant")

    def create(self, state):
        value, token = self._read(self.head)[0]
        if value is not None or next(scan(self.client, self.prefix, 8), None) is not None:
            raise Isolated("occupied authority")
        self._append(token, 0, bytes(32), state)

    @contextmanager
    def edit(self):
        state, n, parent, token = self._snapshot()
        before = pack(state)
        yield state
        if pack(state) != before:
            self._append(token, n+1, parent, state)

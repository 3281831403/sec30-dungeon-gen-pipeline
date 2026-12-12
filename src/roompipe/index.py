"""A few counters per family and value.

Contract
--------
``KINDS``
    The families this index counts.
``key_of(kind, record) -> str``
    The value one canonical record contributes to one family.
``TOP``
    Number of leading identifiers a key keeps.
``Index.add(record, meter=None) -> None``
    Folds the record into the counters.
``Index.examine(kind, value, meter=None) -> {"n": int, "top": [str, ...]}``
    Hit count and leading identifiers for that key.
``Index.entries() -> int`` / ``Index.keys() -> list``
    Number of stored keys and the key list.
``Index.dump() -> bytes`` / ``Index.load(data) -> Index``
    Encoding of the whole stored state.

The encoding carries the counters only: the leading identifiers of every key
and the number of records behind it.  Raw records are not kept, so the state
does not grow with the batch and its bytes do not depend on the arrival order.

Cost model
----------
Folding one record costs one ``index_ops`` unit per family.
Reading one key costs one ``index_reads`` unit.
"""

from __future__ import annotations

import zlib

from .ingest import FACETS, ID_FIELD, bump

KINDS = FACETS
TOP = 6
HEADER = b"RMP2"

BANDS = {
    'widb': ('width', (8, 14, 22), ('w0', 'w1', 'w2', 'w3')),
    'hgtb': ('height', (7, 15, 23), ('h0', 'h1', 'h2', 'h3')),
}
CMP_EDGES = (50, 150, 350)
CMP_CODES = ('a0', 'a1', 'a2', 'a3')
CMP_KIND = 'areab'


def _band(value, edges, codes):
    for edge, code in zip(edges, codes):
        if value < edge:
            return code
    return codes[-1]


def key_of(kind, record):
    """Value a canonical record contributes to ``kind``."""
    rule = BANDS.get(kind)
    if rule is not None:
        source, edges, codes = rule
        return _band(int(record[source]), edges, codes)
    if kind == CMP_KIND:
        return _band(int(record['width']) * int(record['height']), CMP_EDGES, CMP_CODES)
    return record[kind]


def _offer(top, rid):
    """Keep the leading identifiers, ascending, at most :data:`TOP`."""
    if rid in top:
        return
    top.append(rid)
    top.sort()
    if len(top) > TOP:
        del top[TOP:]


class Index:
    """Counters keyed by ``(family, value)``."""

    def __init__(self):
        self._stats = {}
        self._version = 0

    @property
    def version(self):
        """Bumped whenever a record is folded in, so stale copies can be told."""
        return self._version

    def add(self, record, meter=None):
        self._version += 1
        for kind in KINDS:
            bump(meter, "index_ops")
            value = key_of(kind, record)
            cell = self._stats.get((kind, value))
            if cell is None:
                cell = [0, []]
                self._stats[(kind, value)] = cell
            cell[0] += 1
            _offer(cell[1], record[ID_FIELD])

    def examine(self, kind, value, meter=None):
        bump(meter, "index_reads")
        cell = self._stats.get((kind, value))
        if cell is None:
            return {"n": 0, "top": []}
        return {"n": cell[0], "top": list(cell[1])}

    def entries(self):
        return len(self._stats)

    def keys(self):
        return list(self._stats)

    # -- deterministic encoding -------------------------------------------------
    def dump(self, meter=None):
        """Encode the counters, independent of the order records arrived in."""
        cells = sorted(self._stats.items(),
                       key=lambda item: (KINDS.index(item[0][0]), item[0][1]))
        identifiers = sorted({rid for _key, cell in cells for rid in cell[1]})
        slot = {rid: position for position, rid in enumerate(identifiers)}

        body = bytearray()
        body += _varint(len(identifiers))
        for rid in identifiers:
            _put_bytes(body, rid.encode("utf-8"))
        body += _varint(len(cells))
        for (kind, value), (count, top) in cells:
            body.append(KINDS.index(kind))
            _put_bytes(body, value.encode("utf-8"))
            body += _varint(count)
            body += _varint(len(top))
            for rid in top:
                body += _varint(slot[rid])
        return HEADER + zlib.compress(bytes(body), 9)

    @classmethod
    def load(cls, data):
        if not data.startswith(HEADER):
            raise ValueError("bad index header")
        body = zlib.decompress(data[len(HEADER):])
        cursor = _Cursor(body)

        identifiers = [cursor.read_bytes().decode("utf-8")
                       for _ in range(cursor.read_varint())]
        instance = cls()
        for _ in range(cursor.read_varint()):
            kind = KINDS[cursor.read_byte()]
            value = cursor.read_bytes().decode("utf-8")
            count = cursor.read_varint()
            positions = [cursor.read_varint() for _ in range(cursor.read_varint())]
            instance._stats[(kind, value)] = [count, [identifiers[p] for p in positions]]
        instance._version = instance.entries()
        return instance


def _varint(value):
    out = bytearray()
    while True:
        chunk = value & 0x7F
        value >>= 7
        if value:
            out.append(chunk | 0x80)
        else:
            out.append(chunk)
            return bytes(out)


def _put_bytes(out, blob):
    out += _varint(len(blob))
    out += blob


class _Cursor:
    def __init__(self, data):
        self._data = data
        self._at = 0

    def read_byte(self):
        value = self._data[self._at]
        self._at += 1
        return value

    def read_varint(self):
        shift = 0
        value = 0
        while True:
            chunk = self.read_byte()
            value |= (chunk & 0x7F) << shift
            if not chunk & 0x80:
                return value
            shift += 7

    def read_bytes(self):
        size = self.read_varint()
        blob = self._data[self._at:self._at + size]
        self._at += size
        return blob

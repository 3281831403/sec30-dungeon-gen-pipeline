"""Intake for the 地牢房间生成 pipeline.

Contract
--------
``SCHEMA``
    Record fields, in order: (`room`, `biome`, `corridor`, `width`, `height`, `depth`).
``FACETS``
    The queryable families: (`biome`, `corridor`, `widb`, `hgtb`, `areab`).
``normalize_record(raw, meter=None) -> dict``
    Copied record with the keys in :data:`SCHEMA`, in canonical form.
``normalize_request(raw, meter=None) -> dict``
    Copied and checked probe with ``rid``, ``facet``, ``key`` and ``want``.
``ingest_batch(rows, meter=None, seen=None)`` / ``request_batch(...)``
    Split one batch into the entries that are well formed and the ones that are
    not, keeping the position and the reason of every refusal.

Cost model
----------
A field costs one ``ingest_ops`` unit.
"""

from __future__ import annotations

import re

SCHEMA = ('room', 'biome', 'corridor', 'width', 'height', 'depth')
FACETS = ('biome', 'corridor', 'widb', 'hgtb', 'areab')
MAX_HEAD = 6
MAX_ID = 18
ID_FIELD = 'room'

# Fields a record must carry and the accepted numeric window of each.
RANGES = {'width': (3, 30), 'height': (3, 30), 'depth': (1, 20)}
# Keywords one corridor may use.  A corridor written any other way is a typo.
CORRIDORS = ('arc', 'grid', 'spiral', 'cave')
# Leading identifiers and band codes a probe may name for each rule-based facet.
BAND_KEYS = {
    'widb': ('w0', 'w1', 'w2', 'w3'),
    'hgtb': ('h0', 'h1', 'h2', 'h3'),
    'areab': ('a0', 'a1', 'a2', 'a3'),
}
CODE_KEYS = {'corridor': CORRIDORS}
CODE_KEYS.update(BAND_KEYS)

_ID_RE = re.compile(r'[A-Za-z0-9][A-Za-z0-9_-]*\Z')
_TOKEN_RE = re.compile(r'[a-z][a-z0-9_-]*\Z')


class Rejected(ValueError):
    """Raised when a raw 房间 or probe cannot be read."""


def bump(meter, key, n=1):
    """Add ``n`` to ``meter[key]`` when a meter is supplied."""
    if meter is not None:
        meter[key] = meter.get(key, 0) + n


def _read_int(raw, name, meter):
    bump(meter, "ingest_ops")
    if name not in raw:
        raise Rejected("missing:" + name)
    value = raw[name]
    if isinstance(value, bool) or not isinstance(value, int):
        raise Rejected("type:" + name)
    low, high = RANGES[name]
    if value < low or value > high:
        raise Rejected("range:" + name)
    return value


def normalize_record(raw, meter=None):
    """Validate and copy one raw record field by field.

    Text that differs only in case or surrounding space is canonicalised; a
    record that is missing a field, carries a wrong type, names a corridor
    outside the known set, writes a biome with punctuation or space, or puts a
    number outside its window is refused.
    """
    if not isinstance(raw, dict):
        bump(meter, "ingest_ops", len(SCHEMA))
        raise Rejected("not-a-mapping")
    out = {}

    bump(meter, "ingest_ops")
    if ID_FIELD not in raw:
        raise Rejected("missing:" + ID_FIELD)
    room = raw[ID_FIELD]
    if not isinstance(room, str):
        raise Rejected("type:" + ID_FIELD)
    room = room.strip()
    if not room or len(room) > MAX_ID or _ID_RE.fullmatch(room) is None:
        raise Rejected("bad:" + ID_FIELD)
    out[ID_FIELD] = room

    bump(meter, "ingest_ops")
    if 'biome' not in raw:
        raise Rejected("missing:biome")
    biome = raw['biome']
    if not isinstance(biome, str):
        raise Rejected("type:biome")
    biome = biome.strip().lower()
    if not biome or len(biome) > 24 or _TOKEN_RE.fullmatch(biome) is None:
        raise Rejected("bad:biome")
    out['biome'] = biome

    bump(meter, "ingest_ops")
    if 'corridor' not in raw:
        raise Rejected("missing:corridor")
    corridor = raw['corridor']
    if not isinstance(corridor, str):
        raise Rejected("type:corridor")
    corridor = corridor.strip().lower()
    if corridor not in CORRIDORS:
        raise Rejected("bad:corridor")
    out['corridor'] = corridor

    for name in ('width', 'height', 'depth'):
        out[name] = _read_int(raw, name, meter)
    return out


def _check_rid(value):
    if not isinstance(value, str):
        raise Rejected("type:rid")
    rid = value.strip()
    if not rid or len(rid) > MAX_ID or _ID_RE.fullmatch(rid) is None:
        raise Rejected("bad:rid")
    return rid


def normalize_request(raw, meter=None):
    """Validate and copy one raw probe.

    ``facet`` must name a queryable family; ``key`` must be a keyword that
    family can carry (a band code, a known corridor, or a biome token);
    ``want`` must be a whole number in ``1..MAX_HEAD``.
    """
    if not isinstance(raw, dict):
        raise Rejected("not-a-mapping")

    rid = _check_rid(raw.get('rid'))

    facet = raw.get('facet')
    if not isinstance(facet, str):
        raise Rejected("type:facet")
    facet = facet.strip().lower()
    if facet not in FACETS:
        raise Rejected("bad:facet")

    key = raw.get('key')
    if isinstance(key, bool) or not isinstance(key, str):
        raise Rejected("type:key")
    key = key.strip().lower()
    if not key:
        raise Rejected("bad:key")
    allowed = CODE_KEYS.get(facet)
    if allowed is not None:
        if key not in allowed:
            raise Rejected("bad:key")
    elif len(key) > 24 or _TOKEN_RE.fullmatch(key) is None:
        raise Rejected("bad:key")

    want = raw.get('want')
    if isinstance(want, bool) or not isinstance(want, int):
        raise Rejected("type:want")
    if want < 1 or want > MAX_HEAD:
        raise Rejected("range:want")

    return {"rid": rid, "facet": facet, "key": key, "want": want}


def ingest_batch(rows, meter=None, seen=None):
    """Read a batch of records, keeping the ones that are well formed.

    When ``seen`` (a set of identifiers already in the model) is supplied, a
    room that repeats an identifier is refused as well.
    """
    accepted = []
    rejected = []
    for position, raw in enumerate(rows):
        try:
            record = normalize_record(raw, meter)
            if seen is not None:
                if record[ID_FIELD] in seen:
                    raise Rejected("duplicate:" + ID_FIELD)
                seen.add(record[ID_FIELD])
            accepted.append(record)
        except Rejected as exc:
            rejected.append({"index": position, "reason": str(exc)})
    return {"accepted": accepted, "rejected": rejected}


def request_batch(requests, meter=None):
    """Read a batch of probes, keeping the ones that are well formed."""
    accepted = []
    rejected = []
    for position, raw in enumerate(requests):
        try:
            accepted.append(normalize_request(raw, meter))
        except Rejected as exc:
            rejected.append({"index": position, "reason": str(exc)})
    return {"accepted": accepted, "rejected": rejected}

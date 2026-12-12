"""Reporting: fold answers and counters into one summary mapping.

Contract
--------
``FIELDS``
    The names a summary normally carries.
``build(answers, truth=None, metrics=None) -> dict``
    Build the full summary for ``answers``.
"""

from __future__ import annotations

import hashlib

FIELDS = ('placed', 'kept', 'dropped', 'dropped_by_reason', 'lookups', 'answered', 'refused', 'matched', 'match_share', 'intake_cost', 'index_cost', 'probe_cost', 'reads', 'warm', 'cold', 'cells', 'digest', 'bytes')

SEEN = FIELDS[0]
KEPT = FIELDS[1]
DISCARDED = FIELDS[2]
REASONS = FIELDS[3]
PROBES = FIELDS[4]
ANSWERED = FIELDS[5]
REFUSED = FIELDS[6]
MATCHED = FIELDS[7]
SHARE = FIELDS[8]
INTAKE = FIELDS[9]
INDEX_COST = FIELDS[10]
PROBE_COST = FIELDS[11]
READS = FIELDS[12]
WARM = FIELDS[13]
COLD = FIELDS[14]
KEYS_FIELD = FIELDS[15]
DIGEST = FIELDS[16]
BYTES = FIELDS[17]


def _digest(answers):
    """Stable digest of the answers, independent of their order."""
    lines = sorted("%s\t%d\t%s" % (hit.get("rid"), int(hit.get("total", 0)),
                                   ",".join(hit.get("head", [])))
                   for hit in answers)
    return hashlib.sha256("\n".join(lines).encode("utf-8")).hexdigest()


def build(answers, truth=None, metrics=None, state=None):
    """Build the operational summary for ``answers``.

    ``state`` (a mapping) supplies the counters that the probe pass cannot see
    by itself: ``seen``, ``kept``, ``dropped``, ``dropped_by_reason``,
    ``cells``, ``bytes`` and ``snapshot``.
    """
    metrics = metrics or {}
    state = state or {}

    matched = 0
    seen = 0
    if truth is not None:
        for hit in answers:
            wanted = truth.get(hit.get("rid"))
            if wanted is None:
                continue
            seen += 1
            if (int(hit.get("total", 0)) == int(wanted[0])
                    and list(hit.get("head", [])) == list(wanted[1])):
                matched += 1

    snapshot = state.get("snapshot") or b""
    summary = {
        SEEN: int(state.get("seen", 0)),
        KEPT: int(state.get("kept", 0)),
        DISCARDED: int(state.get("dropped", 0)),
        REASONS: dict(state.get("dropped_by_reason", {})),
        PROBES: int(metrics.get("requests_seen", len(answers))),
        ANSWERED: len(answers),
        REFUSED: int(metrics.get("rejected_requests",
                                 metrics.get("requests_seen", len(answers))) - len(answers)),
        MATCHED: matched,
        SHARE: (float(matched) / seen) if seen else 0.0,
        INTAKE: int(metrics.get("ingest_ops", 0)),
        INDEX_COST: int(metrics.get("index_ops", 0)),
        PROBE_COST: int(metrics.get("query_ops", 0)),
        READS: int(metrics.get("index_reads", 0)),
        WARM: int(metrics.get("cache_hits", 0)),
        COLD: int(metrics.get("cache_misses", 0)),
        KEYS_FIELD: int(state.get("cells", 0)),
        DIGEST: _digest(answers),
        BYTES: len(snapshot),
    }
    return summary

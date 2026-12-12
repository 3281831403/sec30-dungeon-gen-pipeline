"""Probe answering: turn probes into counted answers.

Contract
--------
``answer(index, cache, request, meter=None) -> {"rid": str, "total": int,
"head": [str, ...]}``
    One answer for one probe.
``answer_all(index, cache, requests, meter=None) -> [answer, ...]``
    One answer per probe, in input order.

Every probe first looks in the store.  A stored counter is used as is; a miss
reads the one cell the probe names and stores a copy for the next probe.
Probes never walk the records, so the work depends on how many distinct keys
are asked, not on how many rooms were ingested.

Cost model
----------
A store read costs one ``query_ops`` unit, and the one counter read behind a
miss costs another.  A replayed batch therefore costs less than the first pass.
"""

from __future__ import annotations

from .ingest import bump


def answer(index, cache, request, meter=None):
    """Answer one probe from the counters, through the store."""
    kind = request.get("facet")
    value = request.get("key")
    want = int(request.get("want", 0))

    stat = cache.lookup(kind, value, meter)
    if stat is None:
        stat = index.examine(kind, value, meter)
        bump(meter, "query_ops")
        cache.store(kind, value, stat, meter)

    return {"rid": request.get("rid"), "total": int(stat["n"]),
            "head": list(stat["top"])[:want]}


def answer_all(index, cache, requests, meter=None):
    """Answer every probe in input order."""
    return [answer(index, cache, request, meter) for request in requests]

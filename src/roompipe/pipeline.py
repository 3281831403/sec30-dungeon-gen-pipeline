"""Pipeline: the entry point wiring intake, counters, store, answering, summary.

Contract
--------
``Pipeline()``
    Empty model.
``Pipeline.ingest(rows) -> {"accepted": int, "rejected": int}``
    Folds one batch into the model.
``Pipeline.query(requests) -> [answer, ...]``
    Returns one answer per well-formed probe, in input order.
``Pipeline.snapshot() -> bytes``
    One byte string for the whole model state.
``Pipeline.metrics() -> dict``
    Counter mapping.
``Pipeline.report(truth=None) -> dict``
    Summary over the last answers.
``run(rows, requests, truth=None)``
    One-shot helper used by the checks and by ``tools/bench.py``.
"""

from __future__ import annotations

from . import cache as cache_module
from . import index as index_module
from . import ingest, query as query_module, report as report_module


class Pipeline:
    """Model state for one batch."""

    def __init__(self, capacity=cache_module.DEFAULT_CAPACITY):
        self._index = index_module.Index()
        self._cache = cache_module.Cache(self._index, capacity)
        self._meter = {}
        self._answers = []
        self._reasons = {}
        self._seen = 0
        self._dropped = 0
        self._known = set()

    @property
    def index(self):
        return self._index

    @property
    def cache(self):
        return self._cache

    def ingest(self, rows):
        rows = list(rows)
        batch = ingest.ingest_batch(rows, self._meter, seen=self._known)
        if batch["accepted"]:
            self._cache.clear()
        for record in batch["accepted"]:
            self._index.add(record, self._meter)
        refused = batch["rejected"]
        ingest.bump(self._meter, "rows_seen", len(rows))
        ingest.bump(self._meter, "accepted_ops", len(batch["accepted"]))
        ingest.bump(self._meter, "rejected", len(refused))
        self._seen += len(rows)
        self._dropped += len(refused)
        for entry in refused:
            reason = entry["reason"]
            self._reasons[reason] = self._reasons.get(reason, 0) + 1
        return {"accepted": len(batch["accepted"]), "rejected": len(refused)}

    def query(self, requests):
        requests = list(requests)
        batch = ingest.request_batch(requests, self._meter)
        self._answers = query_module.answer_all(
            self._index, self._cache, batch["accepted"], self._meter)
        ingest.bump(self._meter, "requests_seen", len(requests))
        ingest.bump(self._meter, "rejected_requests", len(batch["rejected"]))
        ingest.bump(self._meter, "answered", len(self._answers))
        return self._answers

    def metrics(self):
        return dict(self._meter)

    def snapshot(self):
        return self._index.dump(self._meter)

    def _state(self):
        return {
            "seen": self._seen,
            "kept": self._seen - self._dropped,
            "dropped": self._dropped,
            "dropped_by_reason": dict(self._reasons),
            "cells": self._index.entries(),
            "snapshot": self.snapshot(),
        }

    def report(self, truth=None):
        return report_module.build(self._answers, truth, self.metrics(), self._state())


def run(rows, requests, truth=None):
    """Ingest, answer and summarise one batch."""
    pipe = Pipeline()
    pipe.ingest(rows)
    answers = pipe.query(requests)
    snapshot = pipe.snapshot()
    state = pipe._state()
    state["snapshot"] = snapshot
    summary = report_module.build(answers, truth, pipe.metrics(), state)
    return {"answers": answers, "report": summary, "snapshot": snapshot, "bytes": len(snapshot)}

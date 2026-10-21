"""A ``StreamingQueryListener`` that writes query metrics to Delta via Zerobus.

One listener instance handles every streaming query in the Spark session, so
multiple streams all log to the same target table (see the example pipeline).
It covers every callback Spark exposes: started, progress, idle, and terminated.

The rows it produces match the hybrid schema in ``schema.py``: common KPIs are
top-level typed columns, while the open-ended parts of a progress event
(``durationMs``, ``sources``, ``sink``, and any custom ``df.observe`` metrics)
are serialized to JSON strings and land in ``variant`` columns.
"""

from __future__ import annotations

import datetime
import decimal
import json
import logging
import math
import threading
import time
from collections.abc import Iterable
from dataclasses import dataclass
from typing import Any, Protocol

from pyspark.sql import Row
from pyspark.sql.streaming.listener import (
    QueryIdleEvent,
    QueryProgressEvent,
    QueryStartedEvent,
    QueryTerminatedEvent,
    StreamingQueryListener,
)

from streaming_listener.config import ZerobusConfig
from streaming_listener.sink import ZerobusSink

logger = logging.getLogger(__name__)


class Sink(Protocol):
    """What the listener needs from a sink (``ZerobusSink``, or a fake in tests)."""

    def ingest(self, record: dict[str, Any]) -> bool: ...

    def close(self) -> None: ...


class _HasRunId(Protocol):
    @property
    def runId(self) -> Any: ...


def _finite_or_none(x: Any) -> Any:
    """Coerce non-finite floats to None for JSON safety.

    Spark reports rps as Infinity/NaN for zero-duration batches. json.dumps then
    emits literal Infinity/NaN -- invalid JSON that Zerobus rejects (error 4044),
    dropping the whole progress record.
    """
    if isinstance(x, float) and not math.isfinite(x):
        return None
    return x


def _to_jsonable(obj: Any) -> Any:
    """Best-effort convert an SDK event object into JSON-serializable data."""
    if obj is None or isinstance(obj, (str, int, bool)):
        return obj
    # Non-finite floats also appear nested, e.g. sources[*].inputRowsPerSecond
    # or an observed avg over an empty batch, so scrub them at every level.
    if isinstance(obj, float):
        return _finite_or_none(obj)
    if isinstance(obj, decimal.Decimal):
        return _finite_or_none(float(obj))
    if isinstance(obj, (datetime.datetime, datetime.date)):
        return obj.isoformat()
    # pyspark Row is a tuple subclass; convert via asDict BEFORE the tuple branch
    # or df.observe() aliases collapse into a positional array and names are lost.
    if isinstance(obj, Row):
        return {str(k): _to_jsonable(v) for k, v in obj.asDict().items()}
    # Spark 4 progress objects (SourceProgress, SinkProgress, ...) are dicts.
    if isinstance(obj, dict):
        return {str(k): _to_jsonable(v) for k, v in obj.items()}
    if isinstance(obj, (list, tuple, set, frozenset)):
        return [_to_jsonable(v) for v in obj]
    # Spark 3.5 progress objects aren't dicts; their public .json comes from the
    # JVM, which already omits non-finite doubles.
    as_json = getattr(obj, "json", None)
    if isinstance(as_json, str):
        return _to_jsonable(json.loads(as_json))
    if hasattr(obj, "__dict__"):
        return {k: _to_jsonable(v) for k, v in vars(obj).items() if not k.startswith("_")}
    return str(obj)


def _json_or_none(obj: Any) -> str | None:
    """Serialize to a JSON string for a ``variant`` column, or None if empty."""
    data = _to_jsonable(obj)
    if data is None or data == {} or data == []:
        return None
    return json.dumps(data, allow_nan=False)


@dataclass
class _RunState:
    """Per-query context remembered across events, keyed by runId.

    ``QueryTerminatedEvent`` exposes only ids and error fields, so we carry the
    query name and the most recent event timestamp forward from the started /
    progress events to enrich the terminated log row.
    """

    name: str | None = None
    last_timestamp: str | None = None


class ZerobusStreamingQueryListener(StreamingQueryListener):
    """Streams query lifecycle + progress metrics to a Delta table via Zerobus.

    Args:
        config: Zerobus connection + target-table configuration.
        sink: Optional pre-built sink (used in tests); one is created from
            ``config`` otherwise.
    """

    def __init__(self, config: ZerobusConfig | None = None, sink: Sink | None = None):
        super().__init__()
        if sink is None:
            if config is None:
                raise ValueError("Pass either a ZerobusConfig or a sink")
            sink = ZerobusSink(config)
        self._sink: Sink = sink
        # One listener serves every query in the session, so per-query state is
        # keyed by runId. QueryTerminatedEvent carries neither the query name nor
        # a timestamp, so we remember them from the started/progress events and
        # look them up when the query terminates.
        self._runs: dict[str, _RunState] = {}
        # runIds whose terminated event has been handled; the driver waits on
        # these before closing, since the listener bus is async (see
        # wait_until_drained). The condition shares the lock guarding _runs.
        self._terminated: set[str] = set()
        self._cond = threading.Condition(threading.Lock())

    # --- lifecycle events -------------------------------------------------

    def onQueryStarted(self, event: QueryStartedEvent) -> None:
        with self._cond:
            self._runs[str(event.runId)] = _RunState(
                name=event.name, last_timestamp=event.timestamp
            )

        self._ingest(
            {
                "event_type": "started",
                "query_id": str(event.id),
                "run_id": str(event.runId),
                "query_name": event.name,
                "event_timestamp": event.timestamp,
            }
        )

    def onQueryProgress(self, event: QueryProgressEvent) -> None:
        p = event.progress
        with self._cond:
            state = self._runs.setdefault(str(p.runId), _RunState(name=p.name))
            state.name = p.name
            state.last_timestamp = p.timestamp

        try:
            record = {
                "event_type": "progress",
                "query_id": str(p.id),
                "run_id": str(p.runId),
                "query_name": p.name,
                "event_timestamp": p.timestamp,
                "batch_id": p.batchId,
                "batch_duration_ms": p.batchDuration,
                "num_input_rows": p.numInputRows,
                "input_rows_per_second": _finite_or_none(p.inputRowsPerSecond),
                "processed_rows_per_second": _finite_or_none(p.processedRowsPerSecond),
                # variant columns (JSON strings):
                "duration_ms": _json_or_none(p.durationMs),
                "event_time": _json_or_none(getattr(p, "eventTime", None)),
                "state_operators": _json_or_none(getattr(p, "stateOperators", None)),
                "sources": _json_or_none(p.sources),
                "sink": _json_or_none(p.sink),
                # Custom df.observe(...) metrics show up here as observedMetrics.
                "observed_metrics": _json_or_none(getattr(p, "observedMetrics", None)),
            }
        except Exception:  # noqa: BLE001 - listener must not raise
            logger.exception(
                "Could not build progress record (query=%s, run=%s, batch=%s); record dropped",
                p.name,
                p.runId,
                p.batchId,
            )
            return
        self._ingest(record)

    def onQueryIdle(self, event: QueryIdleEvent) -> None:
        # Since Spark 3.5 a query with no new data posts an idle event (at most
        # every spark.sql.streaming.noDataProgressEventInterval, default 10s)
        # instead of a progress event. Without this, an idle stream writes no
        # rows and looks the same as a dead one.
        run_id = str(event.runId)
        with self._cond:
            state = self._runs.setdefault(run_id, _RunState())
            state.last_timestamp = event.timestamp
            name = state.name

        self._ingest(
            {
                "event_type": "idle",
                "query_id": str(event.id),
                "run_id": run_id,
                # The event has no name; recover it from the tracked run.
                "query_name": name,
                "event_timestamp": event.timestamp,
            }
        )

    def onQueryTerminated(self, event: QueryTerminatedEvent) -> None:
        # The event has no name/timestamp; recover them from the tracked run.
        run_id = str(event.runId)
        with self._cond:
            state = self._runs.pop(run_id, None)

        try:
            self._ingest(
                {
                    "event_type": "terminated",
                    "query_id": str(event.id),
                    "run_id": run_id,
                    "query_name": state.name if state else None,
                    "event_timestamp": state.last_timestamp if state else None,
                    "error_message": event.exception,
                    "error_class": event.errorClassOnException,
                }
            )
        finally:
            # Mark drained only after the record is queued, so close() can't
            # race ahead of it.
            with self._cond:
                self._terminated.add(run_id)
                self._cond.notify_all()

    # --- helpers ----------------------------------------------------------

    def _ingest(self, record: dict[str, Any]) -> None:
        """Ingest one event; log and drop on failure, never raise.

        The listener bus already swallows NonFatal callback exceptions, so a raise
        here wouldn't crash the query -- but we catch anyway to log the specific
        failing record rather than a generic bus error.
        """
        try:
            self._sink.ingest(record)
        except Exception:  # noqa: BLE001 - listener must not raise
            logger.exception(
                "Zerobus ingest failed for %s event (query=%s, run=%s); record dropped",
                record.get("event_type"),
                record.get("query_name"),
                record.get("run_id"),
            )

    def wait_until_drained(self, queries: Iterable[_HasRunId], timeout: float = 60.0) -> bool:
        """Block until each query's terminated event has been delivered.

        Listener callbacks are async, so after awaitTermination() returns on the
        driver the last events may still be in flight; closing now would drop
        them. Events are ordered, so once a query's terminated event arrives, all
        of its earlier progress events have too. Waiting on specific runIds
        (rather than a count) stays correct when other queries in the session
        start or stop concurrently. Returns True if drained within timeout.
        """
        pending = {str(q.runId) for q in queries}
        deadline = time.monotonic() + timeout
        with self._cond:
            while not pending <= self._terminated:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    logger.warning(
                        "Timed out waiting for listener bus to drain; still waiting on runs %s",
                        sorted(pending - self._terminated),
                    )
                    return False
                self._cond.wait(remaining)
        return True

    def close(self) -> None:
        """Flush and close the underlying sink. Never raises."""
        try:
            self._sink.close()
        except Exception:  # noqa: BLE001 - closing the metrics sink must not raise
            logger.exception("Failed to close the metrics sink")

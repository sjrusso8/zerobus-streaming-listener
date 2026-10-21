"""Unit tests for the listener's record building, using a fake sink (no JVM)."""

from __future__ import annotations

import json
import threading
import uuid
from dataclasses import dataclass
from types import SimpleNamespace
from typing import Any

from pyspark.sql import Row
from pyspark.sql.streaming.listener import (
    QueryIdleEvent,
    QueryProgressEvent,
    QueryTerminatedEvent,
    SinkProgress,
    SourceProgress,
    StreamingQueryProgress,
)

from streaming_listener import ZerobusStreamingQueryListener
from streaming_listener.sink import encode_record

QUERY_ID = uuid.uuid4()
RUN_ID = uuid.uuid4()


class FakeSink:
    def __init__(self, fail: bool = False) -> None:
        self.records: list[dict[str, Any]] = []
        self.fail = fail
        self.closed = False

    def ingest(self, record: dict[str, Any]) -> bool:
        if self.fail:
            raise RuntimeError("boom")
        # Encode exactly like the real sink so invalid JSON fails the test.
        encode_record(record)
        self.records.append(record)
        return True

    def close(self) -> None:
        self.closed = True


@dataclass
class FakeQuery:
    """The part of a StreamingQuery that wait_until_drained reads."""

    runId: uuid.UUID


def _started(name: str = "agg_fleet_a") -> Any:
    # QueryStartedEvent's constructor differs across pyspark versions (jobTags),
    # and the listener only reads these attributes.
    return SimpleNamespace(id=QUERY_ID, runId=RUN_ID, name=name, timestamp="2026-10-21T00:00:00Z")


def _progress(
    rps: float = 10.0, observed: dict[str, Row] | None = None, batch_id: int = 0
) -> QueryProgressEvent:
    source = SourceProgress(
        description="DeltaSource[...]",
        startOffset="null",
        endOffset="{}",
        latestOffset="{}",
        numInputRows=100,
        inputRowsPerSecond=rps,
        processedRowsPerSecond=rps,
        metrics={},
    )
    sink = SinkProgress(description="DeltaSink[...]", numOutputRows=100, metrics={})
    progress = StreamingQueryProgress(
        id=QUERY_ID,
        runId=RUN_ID,
        name="agg_fleet_a",
        timestamp="2026-10-21T00:00:01Z",
        batchId=batch_id,
        batchDuration=0,
        durationMs={"triggerExecution": 0},
        eventTime={"watermark": "1970-01-01T00:00:00.000Z"},
        stateOperators=[],
        sources=[source],
        sink=sink,
        numInputRows=100,
        inputRowsPerSecond=rps,
        processedRowsPerSecond=rps,
        observedMetrics=observed or {},
    )
    return QueryProgressEvent(progress)


def _terminated(error: str | None = None) -> QueryTerminatedEvent:
    return QueryTerminatedEvent(
        id=QUERY_ID, runId=RUN_ID, exception=error, errorClassOnException=None
    )


def test_non_finite_rates_become_null_including_nested_sources() -> None:
    sink = FakeSink()
    listener = ZerobusStreamingQueryListener(sink=sink)

    for rps in (float("inf"), float("nan")):
        listener.onQueryProgress(_progress(rps=rps))

    assert len(sink.records) == 2
    for record in sink.records:
        assert record["input_rows_per_second"] is None
        assert record["processed_rows_per_second"] is None
        assert record["sources"] is not None
        sources = json.loads(record["sources"])
        assert sources[0]["inputRowsPerSecond"] is None
        assert sources[0]["processedRowsPerSecond"] is None


def test_observed_metrics_keep_aliases() -> None:
    sink = FakeSink()
    listener = ZerobusStreamingQueryListener(sink=sink)
    row = Row(row_count=150000, null_temp_count=2964, avg_temp_c=float("nan"))

    listener.onQueryProgress(_progress(observed={"iot_metrics": row}))

    observed = json.loads(sink.records[0]["observed_metrics"])
    assert observed == {
        "iot_metrics": {"row_count": 150000, "null_temp_count": 2964, "avg_temp_c": None}
    }


def test_terminated_carries_name_timestamp_and_error() -> None:
    sink = FakeSink()
    listener = ZerobusStreamingQueryListener(sink=sink)

    listener.onQueryStarted(_started())
    listener.onQueryProgress(_progress())
    listener.onQueryTerminated(_terminated(error="kaboom"))

    assert [r["event_type"] for r in sink.records] == ["started", "progress", "terminated"]
    terminated = sink.records[-1]
    assert terminated["query_name"] == "agg_fleet_a"
    assert terminated["event_timestamp"] == "2026-10-21T00:00:01Z"
    assert terminated["error_message"] == "kaboom"


def test_idle_event_is_recorded_with_name_and_advances_timestamp() -> None:
    sink = FakeSink()
    listener = ZerobusStreamingQueryListener(sink=sink)

    listener.onQueryStarted(_started())
    listener.onQueryIdle(
        QueryIdleEvent(id=QUERY_ID, runId=RUN_ID, timestamp="2026-10-21T00:05:00Z")
    )
    listener.onQueryTerminated(_terminated())

    assert [r["event_type"] for r in sink.records] == ["started", "idle", "terminated"]
    idle = sink.records[1]
    assert idle["query_name"] == "agg_fleet_a"
    assert idle["run_id"] == str(RUN_ID)
    assert idle["event_timestamp"] == "2026-10-21T00:05:00Z"
    # Terminated rows report the last time the query was seen, idle included.
    assert sink.records[-1]["event_timestamp"] == "2026-10-21T00:05:00Z"


def test_sink_failure_never_raises_and_still_drains() -> None:
    listener = ZerobusStreamingQueryListener(sink=FakeSink(fail=True))

    listener.onQueryStarted(_started())
    listener.onQueryProgress(_progress())
    listener.onQueryIdle(QueryIdleEvent(id=QUERY_ID, runId=RUN_ID, timestamp="t"))
    listener.onQueryTerminated(_terminated())

    assert listener.wait_until_drained([FakeQuery(RUN_ID)], timeout=0.1)


def test_wait_until_drained_waits_for_specific_runs() -> None:
    listener = ZerobusStreamingQueryListener(sink=FakeSink())
    query = FakeQuery(RUN_ID)

    # Another query terminating must not satisfy the wait for ours.
    other = QueryTerminatedEvent(
        id=uuid.uuid4(), runId=uuid.uuid4(), exception=None, errorClassOnException=None
    )
    listener.onQueryTerminated(other)
    assert not listener.wait_until_drained([query], timeout=0.05)

    # Delivered from another thread, as the listener bus does.
    timer = threading.Timer(0.05, listener.onQueryTerminated, args=[_terminated()])
    timer.start()
    assert listener.wait_until_drained([query], timeout=5)
    timer.join()


def test_close_never_raises() -> None:
    class BadSink(FakeSink):
        def close(self) -> None:
            raise RuntimeError("close failed")

    ZerobusStreamingQueryListener(sink=BadSink()).close()

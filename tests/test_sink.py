"""Unit tests for ZerobusSink's lifecycle, with the Zerobus SDK faked out."""

from __future__ import annotations

import json
import sys
import types
from typing import Any

import pytest

from streaming_listener import ZerobusConfig, ZerobusSink


class FakeStream:
    def __init__(self, fail_ingest: bool = False) -> None:
        self.payloads: list[Any] = []
        self.fail_ingest = fail_ingest
        self.flushed = False
        self.closed = False

    def ingest_record_offset(self, payload: Any) -> int:
        if self.fail_ingest:
            raise RuntimeError("stream broken")
        self.payloads.append(payload)
        return len(self.payloads)

    def flush(self) -> None:
        self.flushed = True

    def close(self) -> None:
        self.closed = True


class FakeSdk:
    """Stands in for zerobus.sdk.sync.ZerobusSdk; behavior set per test."""

    instances: list[FakeSdk] = []
    fail_create = False
    first_stream_fails = False

    def __init__(self, host: str, unity_catalog_url: str) -> None:
        self.streams: list[FakeStream] = []
        FakeSdk.instances.append(self)

    def create_stream(self, *args: Any) -> FakeStream:
        if FakeSdk.fail_create:
            raise RuntimeError("auth failed")
        stream = FakeStream(fail_ingest=FakeSdk.first_stream_fails and not self.streams)
        self.streams.append(stream)
        return stream

    def recreate_stream(self, old: FakeStream) -> FakeStream:
        stream = FakeStream()
        self.streams.append(stream)
        return stream


@pytest.fixture(autouse=True)
def fake_sdk(monkeypatch: pytest.MonkeyPatch) -> None:
    FakeSdk.instances = []
    FakeSdk.fail_create = False
    FakeSdk.first_stream_fails = False

    shared = types.ModuleType("zerobus.sdk.shared")
    shared.RecordType = types.SimpleNamespace(JSON="json")  # type: ignore[attr-defined]
    shared.StreamConfigurationOptions = lambda **kw: kw  # type: ignore[attr-defined]
    shared.TableProperties = lambda name: name  # type: ignore[attr-defined]
    sync = types.ModuleType("zerobus.sdk.sync")
    sync.ZerobusSdk = FakeSdk  # type: ignore[attr-defined]
    for name, module in {
        "zerobus": types.ModuleType("zerobus"),
        "zerobus.sdk": types.ModuleType("zerobus.sdk"),
        "zerobus.sdk.shared": shared,
        "zerobus.sdk.sync": sync,
    }.items():
        monkeypatch.setitem(sys.modules, name, module)


def _config(**overrides: Any) -> ZerobusConfig:
    values: dict[str, Any] = dict(
        server_endpoint="https://1.zerobus.us-east-1.cloud.databricks.com",
        workspace_url="https://example.cloud.databricks.com",
        table_name="main.streaming_monitor.query_metrics",
        client_id="client",
        client_secret="secret",
    )
    values.update(overrides)
    return ZerobusConfig(**values)


def test_sends_json_string_payload() -> None:
    sink = ZerobusSink(_config())

    assert sink.ingest({"event_type": "started", "batch_id": 1})

    stream = FakeSdk.instances[0].streams[0]
    assert stream.payloads == [json.dumps({"event_type": "started", "batch_id": 1})]


def test_rejects_non_finite_floats_before_sending() -> None:
    sink = ZerobusSink(_config())

    with pytest.raises(ValueError):
        sink.ingest({"input_rows_per_second": float("inf")})


def test_open_failure_backs_off_instead_of_retrying_every_event() -> None:
    FakeSdk.fail_create = True
    sink = ZerobusSink(_config(reconnect_backoff_s=60))

    with pytest.raises(RuntimeError):
        sink.ingest({"event_type": "started"})
    # Within the backoff window: dropped without another connection attempt.
    assert sink.ingest({"event_type": "progress"}) is False
    assert sink.dropped == 1


def test_open_retried_after_backoff() -> None:
    FakeSdk.fail_create = True
    sink = ZerobusSink(_config(reconnect_backoff_s=0))
    with pytest.raises(RuntimeError):
        sink.ingest({"event_type": "started"})

    FakeSdk.fail_create = False
    assert sink.ingest({"event_type": "progress"})


def test_broken_stream_is_recreated_and_record_retried() -> None:
    FakeSdk.first_stream_fails = True
    sink = ZerobusSink(_config())

    assert sink.ingest({"event_type": "progress"})

    first, second = FakeSdk.instances[0].streams
    assert first.payloads == []
    assert len(second.payloads) == 1


def test_close_flushes_is_idempotent_and_drops_later_records() -> None:
    sink = ZerobusSink(_config())
    sink.ingest({"event_type": "started"})
    stream = FakeSdk.instances[0].streams[0]

    sink.close()
    sink.close()

    assert stream.flushed and stream.closed
    assert sink.ingest({"event_type": "terminated"}) is False


def test_close_never_raises_on_flush_failure() -> None:
    sink = ZerobusSink(_config())
    sink.ingest({"event_type": "started"})
    stream = FakeSdk.instances[0].streams[0]

    def bad_flush() -> None:
        raise RuntimeError("flush timed out")

    stream.flush = bad_flush  # type: ignore[method-assign]
    sink.close()
    assert stream.closed


def test_config_validation() -> None:
    with pytest.raises(ValueError, match="client_secret"):
        _config(client_secret="")
    with pytest.raises(ValueError, match="fully qualified"):
        _config(table_name="query_metrics")
    assert "secret" not in repr(_config())

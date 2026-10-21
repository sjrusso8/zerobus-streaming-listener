"""Thin wrapper around the Zerobus ingest SDK.

The listener does not talk to the SDK directly; it talks to this sink. That
keeps the SDK's connection lifecycle (lazy open, recovery, flush, close) in one
place and makes the listener trivial to unit-test with a fake sink.

We use ``RecordType.JSON`` deliberately:

* No proto-compile step, so the pattern stays "simple to configure".
* Delta ``VARIANT`` columns map to a protobuf/JSON string of JSON, so we can
  send nested dicts (sink, sources, durationMs, observed metrics) as JSON and
  they land in the ``variant`` columns unchanged.
"""

from __future__ import annotations

import json
import logging
import threading
import time
from typing import Any

from streaming_listener.config import ZerobusConfig

logger = logging.getLogger(__name__)


def encode_record(record: dict[str, Any]) -> str:
    """Serialize a record to the JSON string Zerobus expects.

    ``allow_nan=False`` makes a stray NaN/Infinity fail here, with a clear
    error, instead of producing invalid JSON that the server rejects later
    (asynchronously, error 4044) after the record has already left the listener.
    """
    return json.dumps(record, allow_nan=False)


class ZerobusSink:
    """Opens a Zerobus stream on first use and ingests dict records as JSON.

    Failure handling, in order:

    1. The SDK's own stream recovery (on by default) rides out transient
       connection blips.
    2. If an ingest still fails, the stream is recreated once via
       ``recreate_stream`` (which carries over unacknowledged records) and the
       record is retried.
    3. If that fails too, or the stream can't be opened at all (bad
       credentials, missing grants, wrong endpoint), the sink backs off for
       ``config.reconnect_backoff_s`` and drops records until then. Each open
       attempt can take seconds, and the listener bus is single-threaded, so
       retrying on every event would stall all later events.
    """

    def __init__(self, config: ZerobusConfig):
        self._config = config
        self._stream: Any = None
        self._sdk: Any = None
        self._lock = threading.Lock()
        self._closed = False
        self._retry_at = 0.0  # time.monotonic() before which we don't try to (re)open
        self._dropped = 0

    @property
    def dropped(self) -> int:
        """Records dropped because the sink was unavailable or closed."""
        return self._dropped

    def _open_stream(self) -> Any:
        """Create the SDK + stream. Caller must hold ``self._lock``.

        Done lazily (not in ``__init__``) so the listener can be constructed on
        the driver before the SDK/network is touched, and so a construction-time
        import error doesn't take down query registration.
        """
        # Imported here so the module can be imported (and unit-tested with a
        # fake sink) on machines without the SDK installed.
        from zerobus.sdk.shared import (
            RecordType,
            StreamConfigurationOptions,
            TableProperties,
        )
        from zerobus.sdk.sync import ZerobusSdk

        if self._sdk is None:
            self._sdk = ZerobusSdk(self._config.server_endpoint, self._config.workspace_url)
        table_properties = TableProperties(self._config.table_name)
        options = StreamConfigurationOptions(record_type=RecordType.JSON)
        stream = self._sdk.create_stream(
            self._config.client_id,
            self._config.client_secret,
            table_properties,
            options,
        )
        logger.info("Opened Zerobus stream to %s", self._config.table_name)
        return stream

    def _back_off(self, reason: str) -> None:
        """Tear down the stream and stop retrying for a while. Caller holds the lock."""
        if self._stream is not None:
            try:
                self._stream.close()
            except Exception:  # noqa: BLE001 - already failing; best-effort cleanup
                pass
            self._stream = None
        self._retry_at = time.monotonic() + self._config.reconnect_backoff_s
        # No traceback here: the caller re-raises and the listener logs it.
        logger.error(
            "%s; dropping metrics records for the next %.0fs",
            reason,
            self._config.reconnect_backoff_s,
        )

    def ingest(self, record: dict[str, Any]) -> bool:
        """Queue a record for ingestion (async, non-blocking).

        Never blocks waiting for an ack: this runs on the single-threaded
        listener bus, so waiting here would stall later events. Durability comes
        from flush() in close().

        Returns True if the record was queued, False if it was dropped because
        the sink is closed or backing off. Raises if the record can't be
        serialized or the stream fails even after a recreate.
        """
        payload = encode_record(record)

        with self._lock:
            if self._closed:
                self._dropped += 1
                logger.warning(
                    "Zerobus sink is closed; dropping %s event", record.get("event_type")
                )
                return False

            if self._stream is None:
                if time.monotonic() < self._retry_at:
                    self._dropped += 1
                    return False
                try:
                    self._stream = self._open_stream()
                except Exception:
                    self._back_off(f"Could not open Zerobus stream to {self._config.table_name}")
                    raise

            try:
                self._stream.ingest_record_offset(payload)
                return True
            except Exception:
                logger.warning(
                    "Zerobus ingest failed; recreating the stream and retrying once",
                    exc_info=True,
                )

            try:
                self._stream = self._sdk.recreate_stream(self._stream)
                self._stream.ingest_record_offset(payload)
                return True
            except Exception:
                self._back_off(f"Zerobus stream to {self._config.table_name} failed")
                raise

    def flush(self) -> None:
        """Block until all queued records are durably committed."""
        with self._lock:
            if self._stream is not None:
                self._stream.flush()

    def close(self) -> None:
        """Flush and close the stream. Idempotent; never raises.

        A flush/close failure is logged, not raised: closing the metrics sink
        must not take down the caller. After close, further records are dropped.
        """
        with self._lock:
            self._closed = True
            if self._stream is None:
                return
            try:
                self._stream.flush()
            except Exception:  # noqa: BLE001 - closing the metrics sink must not raise
                logger.exception("Zerobus flush failed on close; some records may be lost")
            try:
                self._stream.close()
            except Exception:  # noqa: BLE001 - closing the metrics sink must not raise
                logger.exception("Zerobus stream close failed")
            finally:
                self._stream = None
                logger.info(
                    "Closed Zerobus stream to %s (%d records dropped)",
                    self._config.table_name,
                    self._dropped,
                )

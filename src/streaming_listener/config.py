"""Configuration for the Zerobus streaming-query listener.

Keeping this in one small dataclass is what makes the pattern "simple to
configure": construct one ``ZerobusConfig`` and hand it to the listener.
"""

from __future__ import annotations

import os
from dataclasses import dataclass, field


def _require_env(name: str) -> str:
    value = os.environ.get(name)
    if not value:
        raise ValueError(f"Required environment variable {name!r} is not set")
    return value


@dataclass(frozen=True)
class ZerobusConfig:
    """Everything the listener needs to open a Zerobus ingest stream.

    Attributes:
        server_endpoint: Zerobus gRPC endpoint, e.g.
            ``https://<workspace-id>.zerobus.<region>.cloud.databricks.com``.
        workspace_url: Unity Catalog / workspace URL, e.g.
            ``https://<deployment>.cloud.databricks.com``.
        table_name: Fully-qualified target table, e.g.
            ``main.streaming_monitor.query_metrics``.
        client_id: Service-principal OAuth client id.
        client_secret: Service-principal OAuth client secret.
        reconnect_backoff_s: After the sink fails to open (or loses) its
            stream, wait this long before trying again. Records arriving in the
            meantime are dropped instead of blocking the listener bus on a
            connection attempt per event.
    """

    server_endpoint: str
    workspace_url: str
    table_name: str
    client_id: str
    # repr=False so the secret never shows up in logs / notebook output.
    client_secret: str = field(repr=False)
    reconnect_backoff_s: float = 30.0

    def __post_init__(self) -> None:
        missing = [
            name
            for name in ("server_endpoint", "workspace_url", "table_name", "client_id")
            if not getattr(self, name)
        ]
        if not self.client_secret:
            missing.append("client_secret")
        if missing:
            raise ValueError(f"ZerobusConfig is missing required values: {', '.join(missing)}")
        if self.table_name.count(".") != 2:
            raise ValueError(
                "table_name must be fully qualified (catalog.schema.table), "
                f"got {self.table_name!r}"
            )

    @classmethod
    def from_env(cls, table_name: str | None = None) -> ZerobusConfig:
        """Build config from environment variables / Databricks secrets.

        Reads ``ZEROBUS_SERVER_ENDPOINT``, ``ZEROBUS_WORKSPACE_URL``,
        ``ZEROBUS_TABLE_NAME`` (unless ``table_name`` is passed),
        ``ZEROBUS_CLIENT_ID`` and ``ZEROBUS_CLIENT_SECRET``. On a Databricks
        job these are typically injected from a secret scope via the task
        environment.
        """
        resolved_table = table_name or _require_env("ZEROBUS_TABLE_NAME")
        return cls(
            server_endpoint=_require_env("ZEROBUS_SERVER_ENDPOINT"),
            workspace_url=_require_env("ZEROBUS_WORKSPACE_URL"),
            table_name=resolved_table,
            client_id=_require_env("ZEROBUS_CLIENT_ID"),
            client_secret=_require_env("ZEROBUS_CLIENT_SECRET"),
        )

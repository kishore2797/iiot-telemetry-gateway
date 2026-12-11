"""ThreadingHTTPServer REST gateway for shop-floor telemetry ingestion, alarms, and OEE."""

from __future__ import annotations

from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from typing import Any
from urllib.parse import parse_qs, unquote, urlparse

from .protocols import normalize_ingest_payload
from .store import TelemetryStore


def create_gateway_server(
    store: TelemetryStore,
    host: str = "127.0.0.1",
    port: int = 8080,
    quiet: bool = True,
) -> ThreadingHTTPServer:
    """Create a ThreadingHTTPServer bound to `host:port` backed by `store`."""

    class GatewayHandler(BaseHTTPRequestHandler):
        def log_message(self, format: str, *args: Any) -> None:
            if not quiet:
                super().log_message(format, *args)

        def _send_json(self, status: int, payload: Any) -> None:
            body = json.dumps(payload).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def _read_json_body(self) -> Any:
            raw_len = self.headers.get("Content-Length")
            if raw_len is None:
                raise ValueError("Missing Content-Length header")
            length = int(raw_len)
            if length <= 0:
                raise ValueError("Request body cannot be empty")
            raw = self.rfile.read(length)
            try:
                return json.loads(raw.decode("utf-8"))
            except json.JSONDecodeError as exc:
                raise ValueError(f"Invalid JSON payload: {exc.msg}") from exc

        def do_GET(self) -> None:
            parsed = urlparse(self.path)
            path = parsed.path
            query = parse_qs(parsed.query)

            if path == "/health":
                self._send_json(
                    200,
                    {
                        "status": "ok",
                        "service": "iiot-telemetry-gateway",
                        "stored_samples": store.get_sample_count(),
                    },
                )
                return

            if path == "/v1/alarms":
                asset_id = query.get("asset_id", [None])[0]
                active_only = query.get("active_only", ["false"])[0].lower() == "true"
                self._send_json(200, store.get_alarms(asset_id=asset_id, active_only=active_only))
                return

            if path.startswith("/v1/assets/") and path.endswith("/latest"):
                parts = [p for p in path.split("/") if p]
                if len(parts) == 4 and parts[0] == "v1" and parts[1] == "assets" and parts[3] == "latest":
                    asset_id = unquote(parts[2])
                    tags = store.get_latest_tags(asset_id)
                    self._send_json(
                        200,
                        {"asset_id": asset_id, "count": len(tags), "tags": tags},
                    )
                    return

            if path.startswith("/v1/oee/"):
                parts = [p for p in path.split("/") if p]
                if len(parts) == 3 and parts[0] == "v1" and parts[1] == "oee":
                    asset_id = unquote(parts[2])
                    self._send_json(200, store.compute_oee(asset_id))
                    return

            self._send_json(404, {"error": f"Not found: {path}"})

        def do_POST(self) -> None:
            parsed = urlparse(self.path)
            path = parsed.path

            if path == "/v1/ingest":
                try:
                    body = self._read_json_body()
                    samples = normalize_ingest_payload(body)
                    result = store.ingest(samples)
                    self._send_json(200, result)
                except ValueError as exc:
                    self._send_json(400, {"error": str(exc)})
                return

            if path == "/v1/oee":
                try:
                    body = self._read_json_body()
                    if not isinstance(body, dict):
                        raise ValueError("OEE payload must be a JSON object")
                    oee = store.record_production_run(
                        asset_id=body.get("asset_id"),
                        planned_time_s=float(body.get("planned_time_s", 0)),
                        downtime_s=float(body.get("downtime_s", 0)),
                        ideal_cycle_time_s=float(body.get("ideal_cycle_time_s", 0)),
                        total_parts=int(body.get("total_parts", 0)),
                        good_parts=int(body.get("good_parts", 0)),
                        ts_ms=body.get("ts_ms"),
                    )
                    self._send_json(201, oee)
                except (TypeError, ValueError) as exc:
                    self._send_json(400, {"error": str(exc)})
                return

            self._send_json(404, {"error": f"Not found: {path}"})

    return ThreadingHTTPServer((host, port), GatewayHandler)

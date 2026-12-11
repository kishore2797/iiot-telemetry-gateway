"""Zero-dependency Industrial IoT and MES telemetry gateway."""

from .protocols import (
    TelemetrySample,
    normalize_ingest_payload,
    parse_modbus_frame,
    parse_mqtt_packet,
    parse_opcua_payload,
)
from .server import create_gateway_server
from .store import AlarmRule, DeadbandRule, TelemetryStore

__all__ = [
    "AlarmRule",
    "DeadbandRule",
    "TelemetrySample",
    "TelemetryStore",
    "create_gateway_server",
    "normalize_ingest_payload",
    "parse_modbus_frame",
    "parse_mqtt_packet",
    "parse_opcua_payload",
]

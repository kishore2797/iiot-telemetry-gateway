"""Deterministic protocol parsers & normalizers for Modbus, OPC-UA, and MQTT payloads."""

from __future__ import annotations

from dataclasses import asdict, dataclass
import json
import struct
import time
from typing import Any


@dataclass(frozen=True)
class TelemetrySample:
    """Canonical normalized shop-floor telemetry measurement."""

    asset_id: str
    protocol: str
    tag: str
    value: float
    unit: str
    quality: str
    ts_ms: int

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


def _validate_non_empty(value: Any, field: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"{field} must be a non-empty string")
    return value.strip()


def _normalize_quality(raw_quality: Any) -> str:
    if isinstance(raw_quality, int):
        return "GOOD" if raw_quality == 0 else "BAD"
    text = str(raw_quality or "GOOD").strip().upper()
    if text in ("GOOD", "OK", "0"):
        return "GOOD"
    if text.startswith("UNCERTAIN"):
        return "UNCERTAIN"
    if text.startswith("BAD"):
        return "BAD"
    return text


def _resolve_ts_ms(payload: dict[str, Any]) -> int:
    raw = payload.get("ts_ms") or payload.get("source_timestamp_ms")
    if raw is None:
        return int(time.time() * 1000)
    if not isinstance(raw, (int, float)) or isinstance(raw, bool):
        raise ValueError("ts_ms must be numeric")
    return int(raw)


def parse_modbus_frame(payload: dict[str, Any]) -> TelemetrySample:
    """Decode Modbus uint16/int16/uint32/float32 register frames into a TelemetrySample."""
    if not isinstance(payload, dict):
        raise ValueError("Modbus payload must be a dict")

    asset_id = _validate_non_empty(payload.get("asset_id"), "asset_id")
    tag = _validate_non_empty(payload.get("tag") or payload.get("register_name"), "tag")
    data_type = str(payload.get("data_type", "uint16")).strip().lower()
    scale = float(payload.get("scale", 1.0))
    offset = float(payload.get("offset", 0.0))

    if "raw_hex" in payload and payload["raw_hex"] is not None:
        raw_bytes = bytes.fromhex(str(payload["raw_hex"]).replace(" ", ""))
    elif "registers" in payload and isinstance(payload["registers"], list):
        regs = payload["registers"]
        if not regs or any(
            not isinstance(r, int) or isinstance(r, bool) or r < 0 or r > 65535
            for r in regs
        ):
            raise ValueError("Modbus registers must be non-empty uint16 integers [0..65535]")
        raw_bytes = b"".join(struct.pack(">H", r) for r in regs)
    else:
        raise ValueError("Modbus frame requires 'registers' or 'raw_hex'")

    if data_type == "uint16":
        if len(raw_bytes) < 2:
            raise ValueError("uint16 requires at least 2 bytes")
        raw_val = float(struct.unpack(">H", raw_bytes[:2])[0])
    elif data_type == "int16":
        if len(raw_bytes) < 2:
            raise ValueError("int16 requires at least 2 bytes")
        raw_val = float(struct.unpack(">h", raw_bytes[:2])[0])
    elif data_type == "uint32":
        if len(raw_bytes) < 4:
            raise ValueError("uint32 requires at least 4 bytes")
        raw_val = float(struct.unpack(">I", raw_bytes[:4])[0])
    elif data_type == "float32":
        if len(raw_bytes) < 4:
            raise ValueError("float32 requires at least 4 bytes")
        raw_val = float(struct.unpack(">f", raw_bytes[:4])[0])
    else:
        raise ValueError(f"Unsupported Modbus data_type: {data_type!r}")

    value = round(raw_val * scale + offset, 6)
    return TelemetrySample(
        asset_id=asset_id,
        protocol="modbus",
        tag=tag,
        value=value,
        unit=str(payload.get("unit", "")).strip(),
        quality=_normalize_quality(payload.get("quality", "GOOD")),
        ts_ms=_resolve_ts_ms(payload),
    )


def parse_opcua_payload(payload: dict[str, Any]) -> TelemetrySample:
    """Normalize OPC-UA node telemetry (`ns=2;s=ASSET.tag`) into a TelemetrySample."""
    if not isinstance(payload, dict):
        raise ValueError("OPC-UA payload must be a dict")

    node_id = str(payload.get("node_id") or "").strip()
    inferred_asset = ""
    inferred_tag = ""
    if ";s=" in node_id:
        identifier = node_id.split(";s=", 1)[1]
        if "." in identifier:
            inferred_asset, inferred_tag = identifier.split(".", 1)
        else:
            inferred_tag = identifier

    asset_id = _validate_non_empty(payload.get("asset_id") or inferred_asset, "asset_id")
    tag = _validate_non_empty(payload.get("tag") or inferred_tag, "tag")

    raw_value = payload.get("value")
    if isinstance(raw_value, bool) or not isinstance(raw_value, (int, float)):
        raise ValueError("OPC-UA value must be numeric")

    quality = _normalize_quality(payload.get("status_code", payload.get("quality", "Good")))
    return TelemetrySample(
        asset_id=asset_id,
        protocol="opcua",
        tag=tag,
        value=round(float(raw_value), 6),
        unit=str(payload.get("unit", "")).strip(),
        quality=quality,
        ts_ms=_resolve_ts_ms(payload),
    )


def parse_mqtt_packet(packet: dict[str, Any]) -> TelemetrySample:
    """Normalize an MQTT topic + JSON sensor packet into a TelemetrySample."""
    if not isinstance(packet, dict):
        raise ValueError("MQTT packet must be a dict")

    topic = str(packet.get("topic") or "").strip()
    body = packet.get("payload", packet)
    if isinstance(body, str):
        try:
            body = json.loads(body)
        except json.JSONDecodeError as exc:
            raise ValueError(f"Invalid MQTT JSON payload: {exc.msg}") from exc
    if not isinstance(body, dict):
        raise ValueError("MQTT payload must be a JSON object or dict")

    topic_parts = [part for part in topic.split("/") if part]
    inferred_asset = ""
    if len(topic_parts) >= 2:
        inferred_asset = (
            topic_parts[-2]
            if topic_parts[-1].lower() in ("telemetry", "metrics", "sensor", "data")
            else topic_parts[-1]
        )

    asset_id = _validate_non_empty(body.get("asset_id") or packet.get("asset_id") or inferred_asset, "asset_id")
    tag = _validate_non_empty(body.get("tag") or body.get("metric"), "tag")

    raw_val = body.get("value")
    if isinstance(raw_val, bool) or not isinstance(raw_val, (int, float)):
        raise ValueError("MQTT sensor value must be numeric")

    ts_ms = _resolve_ts_ms({**packet, **body})
    return TelemetrySample(
        asset_id=asset_id,
        protocol="mqtt",
        tag=tag,
        value=round(float(raw_val), 6),
        unit=str(body.get("unit", packet.get("unit", ""))).strip(),
        quality=_normalize_quality(body.get("quality", packet.get("quality", "GOOD"))),
        ts_ms=ts_ms,
    )


def parse_canonical_sample(payload: dict[str, Any]) -> TelemetrySample:
    """Validate an already-normalized canonical telemetry dictionary."""
    asset_id = _validate_non_empty(payload.get("asset_id"), "asset_id")
    protocol = _validate_non_empty(payload.get("protocol", "canonical"), "protocol").lower()
    tag = _validate_non_empty(payload.get("tag"), "tag")
    raw_val = payload.get("value")
    if isinstance(raw_val, bool) or not isinstance(raw_val, (int, float)):
        raise ValueError("value must be numeric")
    return TelemetrySample(
        asset_id=asset_id,
        protocol=protocol,
        tag=tag,
        value=round(float(raw_val), 6),
        unit=str(payload.get("unit", "")).strip(),
        quality=_normalize_quality(payload.get("quality", "GOOD")),
        ts_ms=_resolve_ts_ms(payload),
    )


def normalize_ingest_payload(payload: dict[str, Any] | list[dict[str, Any]]) -> list[TelemetrySample]:
    """Normalize a single frame or `{'samples': [...]}` batch across supported protocols."""
    if isinstance(payload, list):
        items = payload
    elif isinstance(payload, dict) and isinstance(payload.get("samples"), list):
        items = payload["samples"]
    elif isinstance(payload, dict):
        items = [payload]
    else:
        raise ValueError("Ingest payload must be a JSON object or list")

    if not items:
        raise ValueError("Ingest payload must contain at least one sample")

    normalized: list[TelemetrySample] = []
    for item in items:
        if not isinstance(item, dict):
            raise ValueError("Each telemetry item must be an object")
        proto = str(item.get("protocol", "")).strip().lower()
        if proto == "modbus" or "registers" in item or "raw_hex" in item:
            normalized.append(parse_modbus_frame(item))
        elif proto == "opcua" or "node_id" in item:
            normalized.append(parse_opcua_payload(item))
        elif proto == "mqtt" or "topic" in item:
            normalized.append(parse_mqtt_packet(item))
        else:
            normalized.append(parse_canonical_sample(item))
    return normalized

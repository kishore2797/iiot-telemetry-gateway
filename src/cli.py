"""Offline shop-floor simulation CLI demonstrating multi-protocol ingest, alarms, and OEE."""

from __future__ import annotations

import argparse
import json
import sys

from .protocols import normalize_ingest_payload
from .store import AlarmRule, DeadbandRule, TelemetryStore


def run_simulation() -> dict:
    """Simulate Modbus, OPC-UA, and MQTT shop-floor ingestion, hysteresis alarms, and OEE."""
    store = TelemetryStore(
        ":memory:",
        deadbands=[
            DeadbandRule(tag="spindle_temp", delta=1.5),
            DeadbandRule(tag="motor_current", delta=0.5),
        ],
        alarm_rules=[
            AlarmRule(
                tag="spindle_temp",
                warn_high=75.0,
                crit_high=90.0,
                hysteresis=3.0,
                consecutive_breaches=1,
            ),
        ],
    )
    try:
        raw_frames = [
            # Modbus uint16 scaled: 685 * 0.1 = 68.5 C (OK, stored)
            {
                "protocol": "modbus",
                "asset_id": "CNC-01",
                "tag": "spindle_temp",
                "registers": [685],
                "scale": 0.1,
                "unit": "C",
                "ts_ms": 1_700_000_001_000,
            },
            # Small jitter 69.2 C (|69.2 - 68.5| = 0.7 < 1.5 deadband => filtered)
            {
                "protocol": "opcua",
                "node_id": "ns=2;s=CNC-01.spindle_temp",
                "value": 69.2,
                "unit": "C",
                "status_code": "Good",
                "source_timestamp_ms": 1_700_000_002_000,
            },
            # Temp crosses WARN threshold -> 78.0 C
            {
                "protocol": "opcua",
                "node_id": "ns=2;s=CNC-01.spindle_temp",
                "value": 78.0,
                "unit": "C",
                "status_code": "Good",
                "source_timestamp_ms": 1_700_000_003_000,
            },
            # Temp spikes to CRITICAL -> 92.5 C
            {
                "protocol": "mqtt",
                "topic": "plant/bay-1/CNC-01/telemetry",
                "payload": {"tag": "spindle_temp", "value": 92.5, "unit": "C"},
                "ts_ms": 1_700_000_004_000,
            },
            # Drops to 88.5 C -> inside 3.0 C hysteresis band (87..90), stays CRITICAL
            {
                "protocol": "mqtt",
                "topic": "plant/bay-1/CNC-01/telemetry",
                "payload": {"tag": "spindle_temp", "value": 88.5, "unit": "C"},
                "ts_ms": 1_700_000_005_000,
            },
            # Drops to 70.0 C -> clears WARN hysteresis (75 - 3 = 72) => recovers to OK
            {
                "protocol": "mqtt",
                "topic": "plant/bay-1/CNC-01/telemetry",
                "payload": {"tag": "spindle_temp", "value": 70.0, "unit": "C"},
                "ts_ms": 1_700_000_006_000,
            },
            # Second tag on PRESS-02
            {
                "protocol": "mqtt",
                "topic": "plant/bay-2/PRESS-02/telemetry",
                "payload": {"tag": "hydraulic_psi", "value": 2450.0, "unit": "psi"},
                "ts_ms": 1_700_000_007_000,
            },
        ]

        samples = normalize_ingest_payload(raw_frames)
        ingest_summary = store.ingest(samples)
        oee_cnc = store.record_production_run(
            asset_id="CNC-01",
            planned_time_s=28_800.0,
            downtime_s=1_800.0,
            ideal_cycle_time_s=12.0,
            total_parts=2_100,
            good_parts=2_058,
            ts_ms=1_700_000_008_000,
        )
        return {
            "ingest_summary": ingest_summary,
            "cnc_latest": store.get_latest_tags("CNC-01"),
            "alarms": store.get_alarms("CNC-01"),
            "oee_cnc": oee_cnc,
        }
    finally:
        store.close()


def format_markdown(sim: dict) -> str:
    ing = sim["ingest_summary"]
    oee = sim["oee_cnc"]
    lines = [
        "## IIoT Telemetry Gateway Simulation Summary",
        "",
        f"- **Samples Ingested:** {ing['received']} (Stored: {ing['stored']}, Deadband Filtered: {ing['filtered_deadband']})",
        f"- **Alarm Transitions:** {len(ing['alarm_transitions'])}",
        f"- **CNC-01 OEE:** **{oee['oee_pct']:.2f}%** "
        f"(Availability: {oee['availability']:.4f} · Performance: {oee['performance']:.4f} · Quality: {oee['quality']:.4f})",
        "",
        "### Alarm State Transitions (`CNC-01 / spindle_temp`)",
        "| Timestamp (ms) | From | To | Value | Message |",
        "| ---: | :---: | :---: | ---: | :--- |",
    ]
    for ev in ing["alarm_transitions"]:
        lines.append(
            f"| {ev['ts_ms']} | `{ev['from_state']}` | `{ev['to_state']}` | {ev['value']:.1f} | {ev['message']} |"
        )
    return "\n".join(lines)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Run offline IIoT gateway simulation.")
    parser.add_argument(
        "--format",
        choices=("markdown", "json"),
        default="markdown",
        dest="output_format",
    )
    args = parser.parse_args(argv)
    sim = run_simulation()
    if args.output_format == "json":
        print(json.dumps(sim, indent=2))
    else:
        print(format_markdown(sim))
    return 0


if __name__ == "__main__":
    sys.exit(main())

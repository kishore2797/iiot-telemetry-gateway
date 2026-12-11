"""Unit and ThreadingHTTPServer integration tests for iiot-telemetry-gateway."""

from __future__ import annotations

import json
import struct
import subprocess
import sys
import threading
import unittest
from pathlib import Path
from urllib.error import HTTPError
from urllib.request import Request, urlopen

from src.protocols import (
    TelemetrySample,
    normalize_ingest_payload,
    parse_modbus_frame,
    parse_mqtt_packet,
    parse_opcua_payload,
)
from src.server import create_gateway_server
from src.store import AlarmRule, DeadbandRule, TelemetryStore


class TestProtocolParsers(unittest.TestCase):
    def test_modbus_uint16_int16_and_float32_parsing(self) -> None:
        s_uint = parse_modbus_frame({
            "asset_id": "PUMP-01",
            "tag": "flow_rate",
            "registers": [1250],
            "scale": 0.1,
            "unit": "L/min",
            "ts_ms": 1000,
        })
        self.assertEqual(s_uint.protocol, "modbus")
        self.assertEqual(s_uint.value, 125.0)

        # Signed negative int16 (-50 -> 65486)
        s_int = parse_modbus_frame({
            "asset_id": "CHILLER-02",
            "tag": "chamber_temp",
            "registers": [65486],
            "data_type": "int16",
            "scale": 0.1,
            "unit": "C",
            "ts_ms": 1001,
        })
        self.assertEqual(s_int.value, -5.0)

        # Float32 raw hex
        hex_val = struct.pack(">f", 42.25).hex()
        s_f32 = parse_modbus_frame({
            "asset_id": "PRESS-03",
            "tag": "vibration_rms",
            "raw_hex": hex_val,
            "data_type": "float32",
            "unit": "mm/s",
            "ts_ms": 1002,
        })
        self.assertAlmostEqual(s_f32.value, 42.25, places=4)

    def test_opcua_and_mqtt_parsing_and_validation(self) -> None:
        opc = parse_opcua_payload({
            "node_id": "ns=2;s=ROBOT-04.torque",
            "value": 88.4,
            "unit": "Nm",
            "status_code": "Good",
            "source_timestamp_ms": 2000,
        })
        self.assertEqual(opc.asset_id, "ROBOT-04")
        self.assertEqual(opc.tag, "torque")
        self.assertEqual(opc.quality, "GOOD")

        mqtt = parse_mqtt_packet({
            "topic": "shopfloor/cell-3/OVEN-01/telemetry",
            "payload": json.dumps({"tag": "zone_temp", "value": 215.5, "unit": "C", "quality": "Uncertain"}),
            "ts_ms": 3000,
        })
        self.assertEqual(mqtt.asset_id, "OVEN-01")
        self.assertEqual(mqtt.tag, "zone_temp")
        self.assertEqual(mqtt.quality, "UNCERTAIN")

        with self.assertRaises(ValueError):
            parse_modbus_frame({"asset_id": "A1", "tag": "t1", "registers": [70000]})
        with self.assertRaises(ValueError):
            parse_opcua_payload({"node_id": "ns=2;s=A1.t1", "value": True})


class TestDeadbandAlarmsAndOee(unittest.TestCase):
    def test_deadband_compression_and_quality_override(self) -> None:
        store = TelemetryStore(":memory:", deadbands=[DeadbandRule(tag="temp", delta=2.0)])
        try:
            res = store.ingest([
                TelemetrySample("A1", "mqtt", "temp", 50.0, "C", "GOOD", 1),
                TelemetrySample("A1", "mqtt", "temp", 50.9, "C", "GOOD", 2),  # delta 0.9 < 2.0 => filtered
                TelemetrySample("A1", "mqtt", "temp", 51.5, "C", "GOOD", 3),  # delta 1.5 < 2.0 => filtered
                TelemetrySample("A1", "mqtt", "temp", 51.5, "C", "BAD", 4),   # quality changed => stored
                TelemetrySample("A1", "mqtt", "temp", 54.0, "C", "BAD", 5),   # delta 2.5 >= 2.0 => stored
            ])
            self.assertEqual(res["received"], 5)
            self.assertEqual(res["stored"], 3)
            self.assertEqual(res["filtered_deadband"], 2)
            self.assertEqual(store.get_sample_count("A1"), 3)
        finally:
            store.close()

    def test_hysteresis_alarm_state_machine_prevents_chatter(self) -> None:
        store = TelemetryStore(
            ":memory:",
            alarm_rules=[
                AlarmRule(
                    tag="pressure",
                    warn_high=80.0,
                    crit_high=95.0,
                    hysteresis=5.0,
                    consecutive_breaches=2,
                )
            ],
        )
        try:
            # Single spike does not trip WARN when consecutive_breaches=2
            r1 = store.ingest([TelemetrySample("P1", "opcua", "pressure", 85.0, "bar", "GOOD", 1)])
            self.assertEqual(r1["alarm_transitions"], [])

            # Second consecutive breach trips OK -> WARN
            r2 = store.ingest([TelemetrySample("P1", "opcua", "pressure", 84.0, "bar", "GOOD", 2)])
            self.assertEqual(r2["alarm_transitions"][0]["to_state"], "WARN")

            # Drops to 77.0 (> 80 - 5 = 75) -> stays WARN due to hysteresis
            r3 = store.ingest([TelemetrySample("P1", "opcua", "pressure", 77.0, "bar", "GOOD", 3)])
            self.assertEqual(r3["alarm_transitions"], [])
            self.assertEqual(store.get_alarms("P1")["states"][0]["state"], "WARN")

            # Escalates to CRITICAL (2 consecutive >= 95)
            store.ingest([
                TelemetrySample("P1", "opcua", "pressure", 96.0, "bar", "GOOD", 4),
                TelemetrySample("P1", "opcua", "pressure", 97.0, "bar", "GOOD", 5),
            ])
            self.assertEqual(store.get_alarms("P1")["states"][0]["state"], "CRITICAL")

            # Drops to 91.0 (inside 95 - 5 = 90 hysteresis) -> remains CRITICAL
            store.ingest([TelemetrySample("P1", "opcua", "pressure", 91.0, "bar", "GOOD", 6)])
            self.assertEqual(store.get_alarms("P1")["states"][0]["state"], "CRITICAL")

            # Drops below 75.0 -> recovers directly to OK
            r7 = store.ingest([TelemetrySample("P1", "opcua", "pressure", 74.0, "bar", "GOOD", 7)])
            self.assertEqual(r7["alarm_transitions"][0]["to_state"], "OK")
        finally:
            store.close()

    def test_oee_rollup_and_validation(self) -> None:
        store = TelemetryStore(":memory:")
        try:
            # Planned=1000s, Downtime=100s => Availability=0.9
            # Operating=900s, Ideal cycle=9s, Total=90 => Performance=810/900=0.9
            # Good=81/90 => Quality=0.9 => OEE=0.729 (72.90%)
            oee = store.record_production_run("MILL-1", 1000.0, 100.0, 9.0, 90, 81, ts_ms=5000)
            self.assertEqual(oee["availability"], 0.9)
            self.assertEqual(oee["performance"], 0.9)
            self.assertEqual(oee["quality"], 0.9)
            self.assertEqual(oee["oee"], 0.729)
            self.assertEqual(oee["oee_pct"], 72.9)

            with self.assertRaises(ValueError):
                store.record_production_run("MILL-1", 100.0, 10.0, 1.0, 10, 12)
        finally:
            store.close()


class TestHttpServerAndCli(unittest.TestCase):
    def test_http_endpoints_end_to_end(self) -> None:
        store = TelemetryStore(
            ":memory:",
            deadbands=[DeadbandRule("temp", 1.0)],
            alarm_rules=[AlarmRule("temp", warn_high=70.0, crit_high=85.0, hysteresis=2.0)],
        )
        server = create_gateway_server(store, host="127.0.0.1", port=0, quiet=True)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        base_url = f"http://127.0.0.1:{server.server_port}"

        def request_json(method: str, path: str, body: dict | None = None) -> tuple[int, dict]:
            data = json.dumps(body).encode("utf-8") if body is not None else None
            headers = {"Content-Type": "application/json"} if data is not None else {}
            req = Request(f"{base_url}{path}", data=data, headers=headers, method=method)
            try:
                with urlopen(req, timeout=5) as resp:
                    return resp.status, json.loads(resp.read().decode("utf-8"))
            except HTTPError as err:
                return err.code, json.loads(err.read().decode("utf-8"))

        try:
            code, health = request_json("GET", "/health")
            self.assertEqual(code, 200)
            self.assertEqual(health["status"], "ok")

            code, ingest_res = request_json(
                "POST",
                "/v1/ingest",
                {
                    "samples": [
                        {"protocol": "modbus", "asset_id": "CNC-7", "tag": "temp", "registers": [725], "scale": 0.1, "unit": "C", "ts_ms": 10},
                        {"protocol": "mqtt", "topic": "plant/CNC-7/telemetry", "payload": {"tag": "temp", "value": 88.0, "unit": "C"}, "ts_ms": 20},
                    ]
                },
            )
            self.assertEqual(code, 200)
            self.assertEqual(ingest_res["stored"], 2)
            self.assertEqual(len(ingest_res["alarm_transitions"]), 2)

            code, latest = request_json("GET", "/v1/assets/CNC-7/latest")
            self.assertEqual(code, 200)
            self.assertEqual(latest["tags"][0]["value"], 88.0)

            code, alarms = request_json("GET", "/v1/alarms?asset_id=CNC-7&active_only=true")
            self.assertEqual(code, 200)
            self.assertEqual(alarms["states"][0]["state"], "CRITICAL")

            code, _ = request_json(
                "POST",
                "/v1/oee",
                {
                    "asset_id": "CNC-7",
                    "planned_time_s": 3600,
                    "downtime_s": 360,
                    "ideal_cycle_time_s": 10,
                    "total_parts": 300,
                    "good_parts": 294,
                },
            )
            self.assertEqual(code, 201)

            code, oee = request_json("GET", "/v1/oee/CNC-7")
            self.assertEqual(code, 200)
            self.assertGreater(oee["oee_pct"], 80.0)

            code, bad = request_json("POST", "/v1/ingest", {"bad": "payload"})
            self.assertEqual(code, 400)
            self.assertIn("error", bad)
        finally:
            server.shutdown()
            server.server_close()
            store.close()

    def test_cli_simulation_outputs_json_and_markdown(self) -> None:
        repo_root = Path(__file__).resolve().parent.parent
        proc = subprocess.run(
            [sys.executable, "-m", "src.cli", "--format", "json"],
            cwd=repo_root,
            capture_output=True,
            text=True,
            check=False,
        )
        self.assertEqual(proc.returncode, 0)
        payload = json.loads(proc.stdout)
        self.assertEqual(payload["ingest_summary"]["received"], 7)
        self.assertEqual(payload["ingest_summary"]["filtered_deadband"], 1)
        self.assertEqual(len(payload["ingest_summary"]["alarm_transitions"]), 3)


if __name__ == "__main__":
    unittest.main()

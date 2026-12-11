# iiot-telemetry-gateway

[![CI](https://github.com/kishore2797/iiot-telemetry-gateway/actions/workflows/ci.yml/badge.svg)](.github/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)

Zero-dependency **Python 3** Industrial IoT & MES telemetry gateway supporting deterministic **Modbus**, **OPC-UA**, and **MQTT** frame normalization, **SQLite** time-series storage, deadband compression, hysteresis alarms (`OK -> WARN -> CRITICAL`), OEE rollup, and a `ThreadingHTTPServer` REST API.

---

## Architecture

```mermaid
flowchart LR
  Edge["Shop-Floor Protocols<br/>Modbus · OPC-UA · MQTT"] --> Norm["Protocol Normalizer<br/>(src/protocols.py)"]
  Norm --> Store["TelemetryStore (sqlite3)<br/>Deadband Filter · Hysteresis Alarms · OEE"]
  Store --> API["ThreadingHTTPServer<br/>/v1/ingest · /v1/assets/:id/latest · /v1/alarms · /v1/oee/:id"]
```

---

## REST API Endpoints

| Method | Endpoint | Description |
| :--- | :--- | :--- |
| `POST` | `/v1/ingest` | Ingest single or batched Modbus, OPC-UA, MQTT, or canonical frames |
| `GET` | `/v1/assets/{id}/latest` | Retrieve latest stored tag values for an asset |
| `GET` | `/v1/alarms` | Query active alarm states (`?asset_id=...&active_only=true`) and transition log |
| `POST` | `/v1/oee` | Record a production shift/run for an asset |
| `GET` | `/v1/oee/{assetId}` | Compute Availability, Performance, Quality, and composite OEE % |
| `GET` | `/health` | Gateway health and stored sample count |

---

## Usage

### Offline Simulation CLI

```bash
python3 -m src.cli --format markdown
python3 -m src.cli --format json
```

### Running Tests

```bash
python3 -m unittest discover -s tests -v
```

---

## License

[MIT](./LICENSE)

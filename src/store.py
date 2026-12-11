"""SQLite telemetry store with deadband filtering, hysteresis alarms, and OEE rollup."""

from __future__ import annotations

from dataclasses import dataclass
import sqlite3
import threading
import time
from typing import Any, Iterable

from .protocols import TelemetrySample


@dataclass(frozen=True)
class DeadbandRule:
    """Ignore consecutive samples whose absolute change is below `delta`."""

    tag: str
    delta: float

    def __post_init__(self) -> None:
        if self.delta < 0:
            raise ValueError("Deadband delta must be >= 0")


@dataclass(frozen=True)
class AlarmRule:
    """Threshold + hysteresis state-machine alarm rule (`OK -> WARN -> CRITICAL`)."""

    tag: str
    warn_high: float | None = None
    crit_high: float | None = None
    warn_low: float | None = None
    crit_low: float | None = None
    hysteresis: float = 0.0
    consecutive_breaches: int = 1

    def __post_init__(self) -> None:
        if self.hysteresis < 0:
            raise ValueError("hysteresis must be >= 0")
        if self.consecutive_breaches < 1:
            raise ValueError("consecutive_breaches must be >= 1")


class TelemetryStore:
    """Thread-safe SQLite tag store, deadband filter, alarm evaluator, and OEE calculator."""

    def __init__(
        self,
        db_path: str = ":memory:",
        deadbands: Iterable[DeadbandRule] = (),
        alarm_rules: Iterable[AlarmRule] = (),
    ) -> None:
        self.db_path = db_path
        self._lock = threading.RLock()
        self.conn = sqlite3.connect(db_path, check_same_thread=False)
        self.conn.row_factory = sqlite3.Row
        self.closed = False
        self._deadbands = {rule.tag: rule for rule in deadbands}
        self._alarm_rules = {rule.tag: rule for rule in alarm_rules}
        self._init_schema()

    def _init_schema(self) -> None:
        with self._lock:
            self.conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS telemetry_samples (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    asset_id TEXT NOT NULL,
                    protocol TEXT NOT NULL,
                    tag TEXT NOT NULL,
                    value REAL NOT NULL,
                    unit TEXT NOT NULL,
                    quality TEXT NOT NULL,
                    ts_ms INTEGER NOT NULL
                );

                CREATE INDEX IF NOT EXISTS idx_samples_asset_tag_ts
                    ON telemetry_samples(asset_id, tag, ts_ms DESC);

                CREATE TABLE IF NOT EXISTS latest_tags (
                    asset_id TEXT NOT NULL,
                    tag TEXT NOT NULL,
                    protocol TEXT NOT NULL,
                    value REAL NOT NULL,
                    unit TEXT NOT NULL,
                    quality TEXT NOT NULL,
                    ts_ms INTEGER NOT NULL,
                    PRIMARY KEY (asset_id, tag)
                );

                CREATE TABLE IF NOT EXISTS alarm_states (
                    asset_id TEXT NOT NULL,
                    tag TEXT NOT NULL,
                    state TEXT NOT NULL,
                    breach_count INTEGER NOT NULL DEFAULT 0,
                    last_value REAL NOT NULL,
                    message TEXT NOT NULL,
                    updated_ts_ms INTEGER NOT NULL,
                    PRIMARY KEY (asset_id, tag)
                );

                CREATE TABLE IF NOT EXISTS alarm_events (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    asset_id TEXT NOT NULL,
                    tag TEXT NOT NULL,
                    from_state TEXT NOT NULL,
                    to_state TEXT NOT NULL,
                    value REAL NOT NULL,
                    message TEXT NOT NULL,
                    ts_ms INTEGER NOT NULL
                );

                CREATE TABLE IF NOT EXISTS production_runs (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    asset_id TEXT NOT NULL,
                    planned_time_s REAL NOT NULL,
                    downtime_s REAL NOT NULL,
                    ideal_cycle_time_s REAL NOT NULL,
                    total_parts INTEGER NOT NULL,
                    good_parts INTEGER NOT NULL,
                    ts_ms INTEGER NOT NULL
                );
                """
            )
            self.conn.commit()

    def set_deadband(self, rule: DeadbandRule) -> None:
        with self._lock:
            self._deadbands[rule.tag] = rule

    def set_alarm_rule(self, rule: AlarmRule) -> None:
        with self._lock:
            self._alarm_rules[rule.tag] = rule

    def _evaluate_target_level(self, value: float, rule: AlarmRule) -> str:
        if (rule.crit_high is not None and value >= rule.crit_high) or (
            rule.crit_low is not None and value <= rule.crit_low
        ):
            return "CRITICAL"
        if (rule.warn_high is not None and value >= rule.warn_high) or (
            rule.warn_low is not None and value <= rule.warn_low
        ):
            return "WARN"
        return "OK"

    def _apply_hysteresis(
        self,
        current_state: str,
        value: float,
        rule: AlarmRule,
    ) -> str:
        raw_level = self._evaluate_target_level(value, rule)
        h = rule.hysteresis
        if h <= 0.0:
            return raw_level

        if current_state == "CRITICAL":
            cleared_crit_high = rule.crit_high is None or value < (rule.crit_high - h)
            cleared_crit_low = rule.crit_low is None or value > (rule.crit_low + h)
            if not (cleared_crit_high and cleared_crit_low):
                return "CRITICAL"
            # Check if still inside WARN (or cleared WARN with hysteresis too)
            cleared_warn_high = rule.warn_high is None or value < (rule.warn_high - h)
            cleared_warn_low = rule.warn_low is None or value > (rule.warn_low + h)
            return "OK" if (cleared_warn_high and cleared_warn_low) else "WARN"

        if current_state == "WARN":
            if raw_level == "CRITICAL":
                return "CRITICAL"
            cleared_warn_high = rule.warn_high is None or value < (rule.warn_high - h)
            cleared_warn_low = rule.warn_low is None or value > (rule.warn_low + h)
            return "OK" if (cleared_warn_high and cleared_warn_low) else "WARN"

        return raw_level

    def _evaluate_alarm_tx(self, sample: TelemetrySample) -> dict[str, Any] | None:
        rule = self._alarm_rules.get(sample.tag)
        if rule is None:
            return None

        row = self.conn.execute(
            "SELECT state, breach_count FROM alarm_states WHERE asset_id = ? AND tag = ?",
            (sample.asset_id, sample.tag),
        ).fetchone()
        prev_state = str(row["state"]) if row else "OK"
        breach_count = int(row["breach_count"]) if row else 0

        candidate_state = self._apply_hysteresis(prev_state, sample.value, rule)
        rank = {"OK": 0, "WARN": 1, "CRITICAL": 2}

        new_state = prev_state
        if rank[candidate_state] > rank[prev_state]:
            breach_count += 1
            if breach_count >= rule.consecutive_breaches:
                new_state = candidate_state
        elif rank[candidate_state] < rank[prev_state]:
            breach_count = 0
            new_state = candidate_state
        else:
            breach_count = 0 if candidate_state == "OK" else breach_count

        msg = f"{sample.tag}={sample.value}{sample.unit} -> {new_state}"
        self.conn.execute(
            """
            INSERT INTO alarm_states (asset_id, tag, state, breach_count, last_value, message, updated_ts_ms)
            VALUES (?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(asset_id, tag) DO UPDATE SET
                state = excluded.state,
                breach_count = excluded.breach_count,
                last_value = excluded.last_value,
                message = excluded.message,
                updated_ts_ms = excluded.updated_ts_ms
            """,
            (sample.asset_id, sample.tag, new_state, breach_count, sample.value, msg, sample.ts_ms),
        )

        if new_state != prev_state:
            self.conn.execute(
                """
                INSERT INTO alarm_events (asset_id, tag, from_state, to_state, value, message, ts_ms)
                VALUES (?, ?, ?, ?, ?, ?, ?)
                """,
                (sample.asset_id, sample.tag, prev_state, new_state, sample.value, msg, sample.ts_ms),
            )
            return {
                "asset_id": sample.asset_id,
                "tag": sample.tag,
                "from_state": prev_state,
                "to_state": new_state,
                "value": sample.value,
                "ts_ms": sample.ts_ms,
                "message": msg,
            }
        return None

    def ingest(self, samples: Iterable[TelemetrySample]) -> dict[str, Any]:
        """Ingest normalized samples with deadband filtering and alarm evaluation."""
        sample_list = list(samples)
        stored = 0
        filtered_deadband = 0
        transitions: list[dict[str, Any]] = []

        with self._lock, self.conn:
            for sample in sample_list:
                deadband = self._deadbands.get(sample.tag)
                latest = self.conn.execute(
                    "SELECT value, quality FROM latest_tags WHERE asset_id = ? AND tag = ?",
                    (sample.asset_id, sample.tag),
                ).fetchone()

                should_store = True
                if deadband is not None and latest is not None:
                    delta = abs(sample.value - float(latest["value"]))
                    if delta < deadband.delta and str(latest["quality"]) == sample.quality:
                        should_store = False

                if should_store:
                    self.conn.execute(
                        """
                        INSERT INTO telemetry_samples (asset_id, protocol, tag, value, unit, quality, ts_ms)
                        VALUES (?, ?, ?, ?, ?, ?, ?)
                        """,
                        (
                            sample.asset_id,
                            sample.protocol,
                            sample.tag,
                            sample.value,
                            sample.unit,
                            sample.quality,
                            sample.ts_ms,
                        ),
                    )
                    self.conn.execute(
                        """
                        INSERT INTO latest_tags (asset_id, tag, protocol, value, unit, quality, ts_ms)
                        VALUES (?, ?, ?, ?, ?, ?, ?)
                        ON CONFLICT(asset_id, tag) DO UPDATE SET
                            protocol = excluded.protocol,
                            value = excluded.value,
                            unit = excluded.unit,
                            quality = excluded.quality,
                            ts_ms = excluded.ts_ms
                        """,
                        (
                            sample.asset_id,
                            sample.tag,
                            sample.protocol,
                            sample.value,
                            sample.unit,
                            sample.quality,
                            sample.ts_ms,
                        ),
                    )
                    stored += 1
                else:
                    filtered_deadband += 1

                transition = self._evaluate_alarm_tx(sample)
                if transition is not None:
                    transitions.append(transition)

        return {
            "received": len(sample_list),
            "stored": stored,
            "filtered_deadband": filtered_deadband,
            "alarm_transitions": transitions,
        }

    def get_latest_tags(self, asset_id: str) -> list[dict[str, Any]]:
        with self._lock:
            rows = self.conn.execute(
                """
                SELECT asset_id, tag, protocol, value, unit, quality, ts_ms
                FROM latest_tags
                WHERE asset_id = ?
                ORDER BY tag ASC
                """,
                (asset_id,),
            ).fetchall()
            return [dict(r) for r in rows]

    def get_sample_count(self, asset_id: str | None = None) -> int:
        with self._lock:
            if asset_id:
                row = self.conn.execute(
                    "SELECT COUNT(*) FROM telemetry_samples WHERE asset_id = ?",
                    (asset_id,),
                ).fetchone()
            else:
                row = self.conn.execute("SELECT COUNT(*) FROM telemetry_samples").fetchone()
            return int(row[0])

    def get_alarms(self, asset_id: str | None = None, active_only: bool = False) -> dict[str, Any]:
        with self._lock:
            state_sql = "SELECT * FROM alarm_states"
            params: list[Any] = []
            clauses: list[str] = []
            if asset_id:
                clauses.append("asset_id = ?")
                params.append(asset_id)
            if active_only:
                clauses.append("state != 'OK'")
            if clauses:
                state_sql += " WHERE " + " AND ".join(clauses)
            state_sql += " ORDER BY updated_ts_ms DESC, asset_id ASC, tag ASC"
            states = [dict(r) for r in self.conn.execute(state_sql, params).fetchall()]

            ev_sql = "SELECT * FROM alarm_events"
            ev_params: list[Any] = []
            if asset_id:
                ev_sql += " WHERE asset_id = ?"
                ev_params.append(asset_id)
            ev_sql += " ORDER BY id DESC LIMIT 100"
            events = [dict(r) for r in self.conn.execute(ev_sql, ev_params).fetchall()]

            return {"states": states, "events": events}

    def record_production_run(
        self,
        asset_id: str,
        planned_time_s: float,
        downtime_s: float,
        ideal_cycle_time_s: float,
        total_parts: int,
        good_parts: int,
        ts_ms: int | None = None,
    ) -> dict[str, Any]:
        """Record a production shift/run for OEE calculation."""
        if not isinstance(asset_id, str) or not asset_id.strip():
            raise ValueError("asset_id must be a non-empty string")
        if planned_time_s <= 0 or ideal_cycle_time_s <= 0:
            raise ValueError("planned_time_s and ideal_cycle_time_s must be positive")
        if downtime_s < 0 or downtime_s > planned_time_s:
            raise ValueError("downtime_s must be in [0, planned_time_s]")
        if total_parts < 0 or good_parts < 0 or good_parts > total_parts:
            raise ValueError("good_parts must satisfy 0 <= good_parts <= total_parts")

        clean_asset = asset_id.strip()
        ts = int(time.time() * 1000) if ts_ms is None else int(ts_ms)
        with self._lock, self.conn:
            self.conn.execute(
                """
                INSERT INTO production_runs (
                    asset_id, planned_time_s, downtime_s, ideal_cycle_time_s, total_parts, good_parts, ts_ms
                ) VALUES (?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    clean_asset,
                    float(planned_time_s),
                    float(downtime_s),
                    float(ideal_cycle_time_s),
                    int(total_parts),
                    int(good_parts),
                    ts,
                ),
            )
        return self.compute_oee(clean_asset)

    def compute_oee(self, asset_id: str) -> dict[str, Any]:
        """Compute Availability, Performance, Quality, and composite OEE for `asset_id`."""
        with self._lock:
            rows = self.conn.execute(
                """
                SELECT planned_time_s, downtime_s, ideal_cycle_time_s, total_parts, good_parts
                FROM production_runs
                WHERE asset_id = ?
                """,
                (asset_id,),
            ).fetchall()

        if not rows:
            return {
                "asset_id": asset_id,
                "runs": 0,
                "availability": 0.0,
                "performance": 0.0,
                "quality": 0.0,
                "oee": 0.0,
                "oee_pct": 0.0,
            }

        planned = sum(float(r["planned_time_s"]) for r in rows)
        downtime = sum(float(r["downtime_s"]) for r in rows)
        operating = max(0.0, planned - downtime)
        ideal_run_time = sum(
            float(r["ideal_cycle_time_s"]) * int(r["total_parts"]) for r in rows
        )
        total_parts = sum(int(r["total_parts"]) for r in rows)
        good_parts = sum(int(r["good_parts"]) for r in rows)

        availability = (operating / planned) if planned > 0 else 0.0
        performance = min(1.0, ideal_run_time / operating) if operating > 0 else 0.0
        quality = (good_parts / total_parts) if total_parts > 0 else 0.0
        oee = availability * performance * quality

        return {
            "asset_id": asset_id,
            "runs": len(rows),
            "planned_time_s": round(planned, 2),
            "operating_time_s": round(operating, 2),
            "total_parts": total_parts,
            "good_parts": good_parts,
            "availability": round(availability, 4),
            "performance": round(performance, 4),
            "quality": round(quality, 4),
            "oee": round(oee, 4),
            "oee_pct": round(oee * 100.0, 2),
        }

    def close(self) -> None:
        with self._lock:
            if not self.closed:
                self.conn.close()
                self.closed = True

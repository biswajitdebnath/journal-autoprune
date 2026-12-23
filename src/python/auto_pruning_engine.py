import os
import time
import json
import uuid
import sqlite3
import urllib.request
import urllib.error
from typing import Dict, Any, List, Optional


class AutoPruningAnalyticsEngine:
    def __init__(
        self,
        db_file_path: str = "analytics.db",
        max_quota_bytes: int = 50 * 1024 * 1024,
        threshold_prune: float = 0.70,
        threshold_aggregate: float = 0.85,
        window_duration_ms: int = 5000,
        downsample_batch_threshold: int = 40,
        journal_mode: str = "DELETE",
        synchronous: str = "NORMAL",
        enable_pruning: bool = True,
        enable_downsampling: bool = True,
        enforce_dag_guard: bool = True,
        protected_keys: Optional[List[str]] = None,
        prunable_keys: Optional[List[str]] = None,
    ):
        self.db_file_path = db_file_path
        self.max_quota_bytes = max_quota_bytes
        self.threshold_prune = threshold_prune
        self.threshold_aggregate = threshold_aggregate
        self.window_duration_ms = window_duration_ms
        self.downsample_batch_threshold = downsample_batch_threshold
        self.journal_mode = journal_mode
        self.synchronous = synchronous
        self.enable_pruning = enable_pruning
        self.enable_downsampling = enable_downsampling
        self.enforce_dag_guard = enforce_dag_guard
        self.protected_keys = set(
            protected_keys if protected_keys is not None else ["latency_ms", "component_id", "action"]
        )
        self.prunable_keys = (
            list(prunable_keys)
            if prunable_keys is not None
            else [
                "user_agent",
                "viewport",
                "connection_type",
                "debug_info",
                "screen_resolution",
                "session_metadata",
            ]
        )
        self.broken_query_events = 0
        self._init_database()

    def _get_connection(self) -> sqlite3.Connection:
        conn = sqlite3.connect(self.db_file_path, timeout=30.0)
        conn.row_factory = sqlite3.Row
        conn.execute(f"PRAGMA journal_mode={self.journal_mode};")
        conn.execute(f"PRAGMA synchronous={self.synchronous};")
        return conn

    def _init_database(self) -> None:
        with self._get_connection() as conn:
            cursor = conn.cursor()
            cursor.execute("""
                CREATE TABLE IF NOT EXISTS event_queue (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    event_type TEXT NOT NULL,
                    timestamp INTEGER NOT NULL,
                    payload TEXT NOT NULL,
                    synced INTEGER DEFAULT 0
                );
            """)
            cursor.execute("CREATE INDEX IF NOT EXISTS idx_synced ON event_queue(synced);")
            cursor.execute("CREATE INDEX IF NOT EXISTS idx_event_type ON event_queue(event_type);")
            conn.commit()

    def get_storage_ratio(self) -> float:
        if not os.path.exists(self.db_file_path):
            return 0.0
        file_size = os.path.getsize(self.db_file_path)
        return file_size / self.max_quota_bytes

    def log_event(
        self,
        event_type: str,
        payload: Dict[str, Any],
        timestamp_ms: int | None = None,
    ) -> None:
        ratio = self.get_storage_ratio()
        processed_payload = payload.copy()

        if self.enable_pruning and ratio >= self.threshold_prune:
            self.prune_and_store_payload(event_type, processed_payload, timestamp_ms=timestamp_ms)
        else:
            self.store_payload(event_type, processed_payload, timestamp_ms=timestamp_ms)

        if self.enable_downsampling and ratio >= self.threshold_aggregate:
            self.run_downsampling_pipeline(self.window_duration_ms, current_time_ms=timestamp_ms)

    def prune_and_store_payload(
        self,
        event_type: str,
        processed_payload: Dict[str, Any],
        timestamp_ms: int | None = None,
    ) -> None:
        keys_to_drop = list(self.prunable_keys)
        if not self.enforce_dag_guard:
            # No-DAG naive drop intentionally strips protected active-query keys too
            keys_to_drop.extend(["latency_ms", "component_id"])
            self.broken_query_events += 1

        for key in keys_to_drop:
            if self.enforce_dag_guard and key in self.protected_keys:
                continue
            processed_payload.pop(key, None)
        self.store_payload(event_type, processed_payload, timestamp_ms=timestamp_ms)

    def store_payload(
        self,
        event_type: str,
        processed_payload: Dict[str, Any],
        timestamp_ms: int | None = None,
    ) -> None:
        record_timestamp = timestamp_ms if timestamp_ms is not None else int(time.time() * 1000)
        json_payload = json.dumps(processed_payload)
        with self._get_connection() as conn:
            cursor = conn.cursor()
            cursor.execute(
                "INSERT INTO event_queue (event_type, timestamp, payload, synced) VALUES (?, ?, ?, 0)",
                (event_type, record_timestamp, json_payload),
            )
            conn.commit()

    def get_event_count(self) -> int:
        try:
            with self._get_connection() as conn:
                cursor = conn.cursor()
                cursor.execute("SELECT COUNT(*) FROM event_queue")
                result = cursor.fetchone()
                return int(result[0]) if result else 0
        except Exception as e:
            print(f"Error fetching event count: {e}")
            return 0

    def run_downsampling_pipeline(
        self,
        window_ms: int = 5000,
        current_time_ms: int | None = None,
    ) -> None:
        now_ms = current_time_ms if current_time_ms is not None else int(time.time() * 1000)
        with self._get_connection() as conn:
            cursor = conn.cursor()
            cursor.execute("""
                SELECT id, event_type, timestamp, payload
                FROM event_queue
                WHERE synced = 0 AND event_type NOT LIKE '%_summary'
            """)
            rows = cursor.fetchall()
            if not rows:
                return

            groups: Dict[str, List[sqlite3.Row]] = {}
            for row in rows:
                groups.setdefault(row["event_type"], []).append(row)

            for event_type, group_records in groups.items():
                if len(group_records) < 2:
                    continue

                timestamps = [r["timestamp"] for r in group_records]
                min_time = min(timestamps)
                max_time = max(timestamps)
                count = len(group_records)

                cond_record_limit = count > self.downsample_batch_threshold
                cond_time_window = (now_ms - min_time) > window_ms

                if cond_record_limit or cond_time_window:
                    latencies: List[float] = []
                    missing_lat = 0
                    for r in group_records:
                        try:
                            payload_data = json.loads(r["payload"])
                            if isinstance(payload_data, dict) and "latency_ms" in payload_data:
                                latencies.append(float(payload_data["latency_ms"]))
                            else:
                                missing_lat += 1
                        except (json.JSONDecodeError, TypeError, ValueError):
                            missing_lat += 1

                    if missing_lat > 0 and not self.enforce_dag_guard:
                        self.broken_query_events += missing_lat

                    sum_latency = sum(latencies) if latencies else 0.0
                    sum_sq_latency = sum(x * x for x in latencies) if latencies else 0.0
                    mean_latency = (sum_latency / len(latencies)) if latencies else 0.0

                    summary_payload = json.dumps({
                        "start_time": min_time,
                        "end_time": max_time,
                        "event_count": count,
                        "latency_ms": mean_latency,
                        "sum_latency": sum_latency,
                        "sum_sq_latency": sum_sq_latency,
                        "missing_latency_count": missing_lat,
                        "aggregated": True,
                    })

                    record_ids = [(r["id"],) for r in group_records]
                    cursor.executemany("DELETE FROM event_queue WHERE id = ?", record_ids)
                    cursor.execute(
                        "INSERT INTO event_queue (event_type, timestamp, payload, synced) VALUES (?, ?, ?, 0)",
                        (f"{event_type}_summary", max_time, summary_payload),
                    )
            conn.commit()

    def sync_with_server(self, server_url: str, client_id: str = "client_default") -> bool:
        with self._get_connection() as conn:
            cursor = conn.cursor()
            cursor.execute("SELECT id, event_type, timestamp, payload FROM event_queue WHERE synced = 0 LIMIT 50")
            rows = cursor.fetchall()
            if not rows:
                print("No pending records to sync.")
                return True

            records_payload = []
            for row in rows:
                is_summary = row["event_type"].endswith("_summary")
                records_payload.append({
                    "local_id": row["id"],
                    "event_type": row["event_type"],
                    "timestamp": row["timestamp"],
                    "is_summary": is_summary,
                    "payload": json.loads(row["payload"]),
                })

            batch_id = f"batch_{int(time.time() * 1000)}_{uuid.uuid4().hex[:6]}"
            sync_payload = {
                "client_id": client_id,
                "sync_batch_id": batch_id,
                "sent_at": int(time.time() * 1000),
                "records": records_payload,
            }

            data = json.dumps(sync_payload).encode("utf-8")
            req = urllib.request.Request(
                f"{server_url}/api/v1/analytics/sync",
                data=data,
                headers={"Content-Type": "application/json"},
            )

            try:
                with urllib.request.urlopen(req, timeout=15) as response:
                    if response.status == 200:
                        res_body = json.loads(response.read().decode("utf-8"))
                        processed_ids = res_body.get("processed_ids", [])
                        if processed_ids:
                            cursor.executemany(
                                "DELETE FROM event_queue WHERE id = ?",
                                [(pid,) for pid in processed_ids],
                            )
                            conn.commit()
                        print(f"Sync successful: {len(processed_ids)} records purged locally.")
                        return True
            except urllib.error.URLError as e:
                print(f"Sync failed due to network error: {e}")
                return False
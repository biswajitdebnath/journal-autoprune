import os
import time
import json
import sqlite3
from typing import Dict, Any


class NoPruningAnalyticsEngine:
    def __init__(
        self,
        db_file_path: str = "unmanaged.db",
        max_quota_bytes: int = 50 * 1024 * 1024,
        journal_mode: str = "DELETE",
        synchronous: str = "NORMAL",
    ):
        self.db_file_path = db_file_path
        self.max_quota_bytes = max_quota_bytes
        self.journal_mode = journal_mode
        self.synchronous = synchronous
        self._init_database()

    def _get_connection(self) -> sqlite3.Connection:
        conn = sqlite3.connect(self.db_file_path, timeout=30.0)
        conn.row_factory = sqlite3.Row
        conn.execute(f"PRAGMA journal_mode={self.journal_mode};")
        conn.execute(f"PRAGMA synchronous={self.synchronous};")
        return conn

    def close_and_cleanup_sidecars(self) -> None:
        for suffix in ("-wal", "-shm", "-journal"):
            p = self.db_file_path + suffix
            if os.path.exists(p):
                try:
                    os.remove(p)
                except OSError:
                    pass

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

    def log_event(self, event_type: str, payload: Dict[str, Any], timestamp_ms: int | None = None) -> None:
        processed_payload = payload.copy()
        self.store_payload(event_type, processed_payload, timestamp_ms=timestamp_ms)

    def store_payload(self, event_type: str, processed_payload: Dict[str, Any], timestamp_ms: int | None = None) -> None:
        record_timestamp = timestamp_ms if timestamp_ms is not None else int(time.time() * 1000)
        json_payload = json.dumps(processed_payload)
        with self._get_connection() as conn:
            cursor = conn.cursor()
            cursor.execute(
                "INSERT INTO event_queue (event_type, timestamp, payload, synced) VALUES (?, ?, ?, 0)",
                (event_type, record_timestamp, json_payload),
            )
            conn.commit()

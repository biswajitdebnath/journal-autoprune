# run: python -m uvicorn server:app --reload --host 127.0.0.1 --port 8005
from fastapi import FastAPI, HTTPException, status
from pydantic import BaseModel
from typing import List, Dict, Any
import sqlite3
import json

app = FastAPI(title="Analytics Ingestion API")

DB_FILE = "backend_warehouse.db"


def get_conn() -> sqlite3.Connection:
    conn = sqlite3.connect(DB_FILE, timeout=30.0, check_same_thread=False)
    conn.execute("PRAGMA journal_mode=WAL;")
    conn.execute("PRAGMA synchronous=NORMAL;")
    return conn


def init_backend_db() -> None:
    with get_conn() as conn:
        cursor = conn.cursor()

        cursor.execute("""
            CREATE TABLE IF NOT EXISTS processed_batches (
                batch_id TEXT PRIMARY KEY,
                processed_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            );
        """)

        cursor.execute("""
            CREATE TABLE IF NOT EXISTS raw_events (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                client_id TEXT,
                event_type TEXT,
                timestamp INTEGER,
                payload TEXT
            );
        """)

        cursor.execute("""
            CREATE TABLE IF NOT EXISTS summary_events (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                client_id TEXT,
                event_type TEXT,
                start_time INTEGER,
                end_time INTEGER,
                event_count INTEGER,
                payload TEXT
            );
        """)
        conn.commit()


init_backend_db()


class EventRecord(BaseModel):
    local_id: int
    event_type: str
    timestamp: int
    is_summary: bool
    payload: Dict[str, Any]


class SyncBatchPayload(BaseModel):
    client_id: str
    sync_batch_id: str
    sent_at: int
    records: List[EventRecord]


class SyncResponse(BaseModel):
    status: str
    sync_batch_id: str
    processed_ids: List[int]


@app.get("/health-check")
def healthcheck():
    return {"status": "ok"}


@app.post("/api/v1/analytics/sync", response_model=SyncResponse)
def sync_analytics(batch: SyncBatchPayload):
    with get_conn() as conn:
        cursor = conn.cursor()

        cursor.execute(
            "SELECT batch_id FROM processed_batches WHERE batch_id = ?",
            (batch.sync_batch_id,),
        )
        if cursor.fetchone():
            return SyncResponse(
                status="duplicate_batch_ignored",
                sync_batch_id=batch.sync_batch_id,
                processed_ids=[],
            )

        processed_ids: List[int] = []
        try:
            for rec in batch.records:
                payload_str = json.dumps(rec.payload)
                if rec.is_summary:
                    start_time = rec.payload.get("start_time", rec.timestamp)
                    end_time = rec.payload.get("end_time", rec.timestamp)
                    event_count = rec.payload.get("event_count", 1)
                    cursor.execute(
                        """
                        INSERT INTO summary_events (
                            client_id, event_type, start_time, end_time, event_count, payload
                        ) VALUES (?, ?, ?, ?, ?, ?)
                        """,
                        (
                            batch.client_id,
                            rec.event_type,
                            start_time,
                            end_time,
                            event_count,
                            payload_str,
                        ),
                    )
                else:
                    cursor.execute(
                        """
                        INSERT INTO raw_events (client_id, event_type, timestamp, payload)
                        VALUES (?, ?, ?, ?)
                        """,
                        (batch.client_id, rec.event_type, rec.timestamp, payload_str),
                    )
                processed_ids.append(rec.local_id)

            cursor.execute(
                "INSERT INTO processed_batches (batch_id) VALUES (?)",
                (batch.sync_batch_id,),
            )
            conn.commit()
        except Exception as e:
            conn.rollback()
            raise HTTPException(
                status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
                detail=f"Failed to process batch: {str(e)}",
            )

    return SyncResponse(
        status="success",
        sync_batch_id=batch.sync_batch_id,
        processed_ids=processed_ids,
    )
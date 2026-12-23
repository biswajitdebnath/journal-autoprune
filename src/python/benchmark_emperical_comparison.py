import gc
import os
import json
import time
import sqlite3
import tempfile
from pathlib import Path
import matplotlib.pyplot as plt
from auto_pruning_engine import AutoPruningAnalyticsEngine
from no_pruning_engine import NoPruningAnalyticsEngine


def generate_sample_payload(event_id: int) -> dict:
    return {
        "user_agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36",
        "viewport": "1920x1080",
        "connection_type": "4g",
        "debug_info": {"thread_id": 1042, "heap_used_mb": 42.8},
        "screen_resolution": "1920x1080",
        "session_metadata": {
            "ip": "192.168.1.45",
            "referrer": "https://example.com/checkout",
            "breadcrumbs": ["home", "cart", "checkout"],
        },
        "action": "click_button",
        "component_id": f"btn_{event_id}",
        "latency_ms": 100,
    }


def empirical_query_latency_scaling_graph(
    auto_prune_db_path: str,
    no_prune_db_path: str,
    out_path: str = "empirical_query_latency_scaling.png",
) -> None:
    fig, ax = plt.subplots(figsize=(7, 5))
    milestones = [1000, 3000, 5000, 7000, 10000, 15000, 20000, 25000, 30000, 35000, 40000, 45000, 50000]
    no_prune_lat = []
    auto_prune_lat = []

    for db_p in (no_prune_db_path, auto_prune_db_path):
        if os.path.exists(db_p):
            with sqlite3.connect(db_p) as conn_w:
                conn_w.execute("SELECT COUNT(*) FROM event_queue WHERE id <= 100")

    for m in milestones:
        with sqlite3.connect(no_prune_db_path) as conn_raw:
            conn_raw.row_factory = sqlite3.Row
            t0 = time.perf_counter()
            rows = conn_raw.execute("SELECT payload FROM event_queue WHERE id <= ?", (m,)).fetchall()
            total = 0.0
            cnt = 0
            for r in rows:
                try:
                    p = json.loads(r["payload"])
                    if isinstance(p, dict) and "latency_ms" in p:
                        total += float(p["latency_ms"])
                        cnt += 1
                except (json.JSONDecodeError, TypeError, ValueError):
                    continue
            _ = (total / cnt) if cnt else 0.0
            no_prune_lat.append((time.perf_counter() - t0) * 1000.0)

        with sqlite3.connect(auto_prune_db_path) as conn_eng:
            conn_eng.row_factory = sqlite3.Row
            t0 = time.perf_counter()
            rows = conn_eng.execute("SELECT payload FROM event_queue WHERE id <= ?", (m,)).fetchall()
            total = 0.0
            cnt = 0
            for r in rows:
                try:
                    p = json.loads(r["payload"])
                    if isinstance(p, dict):
                        if "sum_latency" in p:
                            total += float(p["sum_latency"])
                            cnt += int(p.get("event_count", 1))
                        elif "latency_ms" in p:
                            total += float(p["latency_ms"])
                            cnt += 1
                except (json.JSONDecodeError, TypeError, ValueError):
                    continue
            _ = (total / cnt) if cnt else 0.0
            auto_prune_lat.append((time.perf_counter() - t0) * 1000.0)

    ax.plot(milestones, no_prune_lat, label="Unmanaged Baseline (Full Scan)", color="#d9534f", linestyle="--", marker="o", linewidth=2)
    ax.plot(milestones, auto_prune_lat, label="AutoPruningAnalyticsEngine (CA-DS)", color="#0275d8", marker="s", linewidth=2.5)
    ax.set_title("Empirical Query Read Latency Scaling (Live Comparison)", fontsize=12, fontweight="bold")
    ax.set_xlabel("Total Logged Events", fontsize=10)
    ax.set_ylabel("Query Execution Latency (ms)", fontsize=10)
    ax.grid(True, linestyle=":", alpha=0.6)
    ax.legend(loc="upper left", fontsize=9)
    plt.tight_layout()
    plt.savefig(out_path, dpi=300)
    plt.close(fig)
    print(f"Saved {out_path}")


def run_empirical_benchmark(num_events: int = 50000, quota_bytes: int = 1000 * 1024) -> None:
    base_ts = 1_700_000_000_000
    with tempfile.TemporaryDirectory() as tmp:
        auto_db = str(Path(tmp) / "auto_pruning.db")
        no_db = str(Path(tmp) / "no_pruning.db")

        no_engine = NoPruningAnalyticsEngine(db_file_path=no_db, max_quota_bytes=quota_bytes)
        auto_engine = AutoPruningAnalyticsEngine(
            db_file_path=auto_db,
            max_quota_bytes=quota_bytes,
            threshold_prune=0.70,
            threshold_aggregate=0.85,
            window_duration_ms=5000,
        )

        for i in range(1, num_events + 1):
            payload = generate_sample_payload(i)
            ts = base_ts + i * 50
            no_engine.log_event("user_interaction", payload, timestamp_ms=ts)
            auto_engine.log_event("user_interaction", payload, timestamp_ms=ts)

        empirical_query_latency_scaling_graph(auto_db, no_db)
        del no_engine
        del auto_engine
        gc.collect()


if __name__ == "__main__":
    run_empirical_benchmark()

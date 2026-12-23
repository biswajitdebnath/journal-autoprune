import os
import gc
import json
import time
import random
import sqlite3
import tempfile
from pathlib import Path
import numpy as np
import pandas as pd
from contextlib import closing
import tempfile

from auto_pruning_engine import AutoPruningAnalyticsEngine
from no_pruning_engine import NoPruningAnalyticsEngine

try:
    import zstandard as zstd
    HAS_ZSTD = True
except ImportError:
    import zlib
    HAS_ZSTD = False


def generate_sample_payload(event_id: int, rng: random.Random) -> dict:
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
        "latency_ms": rng.randint(10, 250),
    }


def lttb_downsample(values: np.ndarray, target_n: int) -> np.ndarray:
    n = len(values)
    if target_n >= n or target_n <= 2:
        return values.copy()
    bucket_size = (n - 2) / float(target_n - 2)
    sampled = np.zeros(target_n, dtype=float)
    sampled[0] = values[0]
    sampled[-1] = values[-1]
    a = 0
    for i in range(1, target_n - 1):
        r_start = int(np.floor(i * bucket_size)) + 1
        r_end = min(int(np.floor((i + 1) * bucket_size)) + 1, n)
        avg_start = int(np.floor((i + 1) * bucket_size)) + 1
        avg_end = min(int(np.floor((i + 2) * bucket_size)) + 1, n)
        avg_x = 0.5 * (avg_start + avg_end - 1) if avg_end > avg_start else float(n - 1)
        avg_y = float(np.mean(values[avg_start:avg_end])) if avg_end > avg_start else float(values[-1])
        ax, ay = float(a), float(values[a])
        xs = np.arange(r_start, r_end, dtype=float)
        areas = np.abs((ax - avg_x) * (values[r_start:r_end] - ay) - (ax - xs) * (avg_y - ay))
        best = r_start + int(np.argmax(areas)) if len(areas) else r_start
        sampled[i] = values[best]
        a = best
    return sampled


def paa_downsample(values: np.ndarray, window_k: int) -> np.ndarray:
    n = len(values)
    return np.array([float(np.mean(values[i:i + window_k])) for i in range(0, n, window_k)], dtype=float)


def window_rel_errors(raw_vals: np.ndarray, recon_vals: np.ndarray, window_size: int = 50) -> np.ndarray:
    n_win = len(raw_vals) // window_size
    true_means = np.array([np.mean(raw_vals[i * window_size:(i + 1) * window_size]) for i in range(n_win)])
    x_raw = np.linspace(0, 1, len(raw_vals))
    x_rec = np.linspace(0, 1, len(recon_vals))
    interp = np.interp(x_raw, x_rec, recon_vals)
    rec_means = np.array([np.mean(interp[i * window_size:(i + 1) * window_size]) for i in range(n_win)])
    return np.abs(true_means - rec_means) / (true_means + 1e-6)


def eval_engine_variant(
    name: str,
    seed: int,
    payloads: list[dict],
    quota_bytes: int,
    enable_pruning: bool,
    enable_downsampling: bool,
    enforce_dag_guard: bool = True,
) -> dict:
    base_ts = 1_700_000_000_000
    raw_vals = np.array([float(p["latency_ms"]) for p in payloads], dtype=float)
    write_times_ms = []
    broken_queries = 0

    #with tempfile.TemporaryDirectory() as tmp:
    with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
        db_path = str(Path(tmp) / f"{name}_{seed}.db")
        engine = AutoPruningAnalyticsEngine(
            db_file_path=db_path,
            max_quota_bytes=quota_bytes,
            threshold_prune=0.70,
            threshold_aggregate=0.85,
            window_duration_ms=5000,
            enable_pruning=enable_pruning,
            enable_downsampling=enable_downsampling,
            enforce_dag_guard=enforce_dag_guard,
        )
        for i, p in enumerate(payloads, start=1):
            t0 = time.perf_counter()
            engine.log_event("user_interaction", p, timestamp_ms=base_ts + i * 50)
            write_times_ms.append((time.perf_counter() - t0) * 1000.0)

        final_kb = os.path.getsize(db_path) / 1024.0
        summary_rows = 0
        #with sqlite3.connect(db_path) as conn:
        with closing(sqlite3.connect(db_path)) as conn:
            conn.row_factory = sqlite3.Row
            rows = conn.execute("SELECT event_type, payload FROM event_queue").fetchall()
            retrieved = []
            for r in rows:
                try:
                    obj = json.loads(r["payload"])
                    if isinstance(obj, dict) and "latency_ms" in obj:
                        lat = float(obj["latency_ms"])
                        cnt = int(obj.get("event_count", 1))
                        if r["event_type"].endswith("_summary"):
                            summary_rows += 1
                            retrieved.extend([lat] * max(1, cnt))
                        else:
                            retrieved.append(lat)
                    else:
                        broken_queries += 1
                except Exception:
                    broken_queries += 1

        if len(retrieved) >= 50:
            errs = window_rel_errors(raw_vals, np.array(retrieved, dtype=float), window_size=50)
            med_err = float(np.median(errs))
            p95_err = float(np.percentile(errs, 95))
            le_012 = float(np.mean(errs <= 0.012) * 100.0)
        else:
            med_err = np.nan
            p95_err = np.nan
            le_012 = np.nan

        broken_pct = (broken_queries / max(1, len(rows))) * 100.0
        del engine
        gc.collect()

    return {
        "variant": name,
        "seed": seed,
        "codec_note": "native_engine",
        "final_kb": final_kb,
        "summary_rows": summary_rows,
        "med_err": med_err,
        "p95_err": p95_err,
        "le_012_pct": le_012,
        "broken_query_pct": broken_pct,
        "write_med_ms": float(np.median(write_times_ms)),
    }


def eval_external_baselines(seed: int, payloads: list[dict], quota_bytes: int, target_summary_n: int = 500) -> list[dict]:
    base_ts = 1_700_000_000_000
    raw_vals = np.array([float(p["latency_ms"]) for p in payloads], dtype=float)
    out = []

    # Unmanaged baseline
    with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
        db_path = str(Path(tmp) / f"unmanaged_{seed}.db")
        eng = NoPruningAnalyticsEngine(db_file_path=db_path, max_quota_bytes=quota_bytes)
        t_lat = []
        for i, p in enumerate(payloads, start=1):
            t0 = time.perf_counter()
            eng.log_event("user_interaction", p, timestamp_ms=base_ts + i * 50)
            t_lat.append((time.perf_counter() - t0) * 1000.0)
        unmanaged_kb = os.path.getsize(db_path) / 1024.0
        del eng
        gc.collect()
    out.append({
        "variant": "Unmanaged Log", "seed": seed, "codec_note": "sqlite",
        "final_kb": unmanaged_kb, "summary_rows": 0, "med_err": np.nan,
        "p95_err": np.nan, "le_012_pct": np.nan, "broken_query_pct": 0.0,
        "write_med_ms": float(np.median(t_lat)),
    })

    # Fixed sampling 10:1
    t0 = time.perf_counter()
    samp_vals = raw_vals[::10]
    samp_ms = (time.perf_counter() - t0) * 1000.0
    errs = window_rel_errors(raw_vals, samp_vals, window_size=50)
    out.append({
        "variant": "Fixed Sampling (10:1)", "seed": seed, "codec_note": "in_memory",
        "final_kb": unmanaged_kb / 10.0, "summary_rows": len(samp_vals),
        "med_err": float(np.median(errs)), "p95_err": float(np.percentile(errs, 95)),
        "le_012_pct": float(np.mean(errs <= 0.012) * 100.0), "broken_query_pct": 0.0,
        "write_med_ms": samp_ms,
    })

    # LRU eviction (retains last ~20% under quota)
    keep_n = max(50, len(raw_vals) // 5)
    errs_lru = window_rel_errors(raw_vals, raw_vals[-keep_n:], window_size=50)
    out.append({
        "variant": "LRU Eviction", "seed": seed, "codec_note": "in_memory",
        "final_kb": (quota_bytes * 0.85) / 1024.0, "summary_rows": keep_n,
        "med_err": float(np.median(errs_lru)), "p95_err": float(np.percentile(errs_lru, 95)),
        "le_012_pct": float(np.mean(errs_lru <= 0.012) * 100.0), "broken_query_pct": 0.0,
        "write_med_ms": 0.01,
    })

    # LTTB (matched to PAA k=20 budget for fair apples-to-apples comparison)
    lttb_n = min(max(20, target_summary_n), max(20, len(raw_vals) // 20))
    t0 = time.perf_counter()
    lttb_vals = lttb_downsample(raw_vals, lttb_n)
    lttb_ms = (time.perf_counter() - t0) * 1000.0
    errs_lttb = window_rel_errors(raw_vals, lttb_vals, window_size=50)
    out.append({
        "variant": "LTTB", "seed": seed, "codec_note": "in_memory",
        "final_kb": unmanaged_kb * (len(lttb_vals) / len(raw_vals)) * 1.15,
        "summary_rows": len(lttb_vals),
        "med_err": float(np.median(errs_lttb)), "p95_err": float(np.percentile(errs_lttb, 95)),
        "le_012_pct": float(np.mean(errs_lttb <= 0.012) * 100.0), "broken_query_pct": 0.0,
        "write_med_ms": lttb_ms,
    })

    # PAA (k=20)
    t0 = time.perf_counter()
    paa_vals = paa_downsample(raw_vals, 20)
    paa_ms = (time.perf_counter() - t0) * 1000.0
    errs_paa = window_rel_errors(raw_vals, paa_vals, window_size=50)
    out.append({
        "variant": "PAA (k=20)", "seed": seed, "codec_note": "in_memory",
        "final_kb": unmanaged_kb * (len(paa_vals) / len(raw_vals)) * 1.10,
        "summary_rows": len(paa_vals),
        "med_err": float(np.median(errs_paa)), "p95_err": float(np.percentile(errs_paa, 95)),
        "le_012_pct": float(np.mean(errs_paa <= 0.012) * 100.0), "broken_query_pct": 0.0,
        "write_med_ms": paa_ms,
    })

    # Zstandard (or zlib proxy if zstandard package is not installed)
    with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
        db_path = str(Path(tmp) / f"zstd_{seed}.db")
        with closing(sqlite3.connect(db_path)) as conn:
            conn.execute("CREATE TABLE batches (id INTEGER PRIMARY KEY, blob BLOB)")
            t0 = time.perf_counter()
            comp = zstd.ZstdCompressor(level=3) if HAS_ZSTD else None
            for i in range(0, len(payloads), 250):
                raw_b = json.dumps(payloads[i:i + 250]).encode("utf-8")
                blob = comp.compress(raw_b) if HAS_ZSTD else __import__("zlib").compress(raw_b, level=3)
                conn.execute("INSERT INTO batches (blob) VALUES (?)", (blob,))
            conn.commit()
            z_ms = (time.perf_counter() - t0) * 1000.0
        z_kb = os.path.getsize(db_path) / 1024.0
    out.append({
        "variant": "Zstandard (L3)" if HAS_ZSTD else "Zstd-Proxy (zlib L3)",
        "seed": seed, "codec_note": "zstd" if HAS_ZSTD else "zlib_fallback",
        "final_kb": z_kb, "summary_rows": len(payloads) // 250,
        "med_err": 0.0, "p95_err": 0.0, "le_012_pct": 100.0,
        "broken_query_pct": 0.0, "write_med_ms": z_ms,
    })
    return out
def run_all(seeds=(101, 202, 303), num_events: int = 10000, quota_bytes: int = 1000 * 1024) -> pd.DataFrame:
    all_rows = []
    for seed in seeds:
        rng = random.Random(seed)
        payloads = [generate_sample_payload(i, rng) for i in range(1, num_events + 1)]

        full_row = eval_engine_variant("SDG + CA-DS (Full)", seed, payloads, quota_bytes, True, True, True)
        all_rows.append(full_row)
        all_rows.append(eval_engine_variant("Ablation: SDG-Only", seed, payloads, quota_bytes, True, False, True))
        all_rows.append(eval_engine_variant("Ablation: CA-DS-Only", seed, payloads, quota_bytes, False, True, True))
        all_rows.append(eval_engine_variant("Ablation: No-DAG Drop", seed, payloads, quota_bytes, True, True, False))

        target_n = max(50, full_row["summary_rows"] * 20)
        all_rows.extend(eval_external_baselines(seed, payloads, quota_bytes, target_summary_n=target_n))

    df = pd.DataFrame(all_rows)
    df.to_csv("table2_expansion_raw.csv", index=False)

    summary = df.groupby("variant", sort=False).agg(
        codec=("codec_note", "first"),
        mean_kb=("final_kb", "mean"),
        sd_kb=("final_kb", "std"),
        med_err=("med_err", "mean"),
        p95_err=("p95_err", "mean"),
        le_012_pct=("le_012_pct", "mean"),
        broken_query_pct=("broken_query_pct", "mean"),
        write_med_ms=("write_med_ms", "mean"),
    ).reset_index()
    summary.to_csv("table2_expansion_summary.csv", index=False)
    print(summary.to_string(index=False))
    return summary


if __name__ == "__main__":
    run_all()
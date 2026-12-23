import sqlite3InitModule from '@sqlite.org/sqlite-wasm';

const QUOTA_BYTES = 1000 * 1024;
const T1 = 0.70;
const T2 = 0.85;
const POLL_INTERVAL = 100;
const HEARTBEAT_INTERVAL = 500;

function mulberry32(seed) {
  let a = seed >>> 0;
  return function () {
    a |= 0;
    a = (a + 0x6d2b79f5) | 0;
    let t = Math.imul(a ^ (a >>> 15), 1 | a);
    t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}

function makePayload(i, pruned, rng) {
  const latencyMs = 10 + Math.floor(rng() * 241); // Uniform [10, 250]
  const base = {
    action: 'click_button',
    component_id: `btn_${i}`,
    latency_ms: latencyMs,
  };
  if (pruned) return base;
  return {
    ...base,
    user_agent: 'Mozilla/5.0 (Windows NT 10.0; Win64; x64)',
    viewport: '1920x1080',
    connection_type: '4g',
    debug_info: { thread_id: 1042, heap_used_mb: 42.8 },
    session_metadata: { ip: '192.168.1.45', breadcrumbs: ['home', 'cart', 'checkout'] },
  };
}

async function getOpfsSize(name) {
  try {
    const root = await navigator.storage.getDirectory();
    const fh = await root.getFileHandle(name, { create: false });
    const file = await fh.getFile();
    return file.size;
  } catch {
    return 0;
  }
}

async function clearOpfsFile(name) {
  const root = await navigator.storage.getDirectory();
  await root.removeEntry(name).catch(() => {});
}

function mean(arr) {
  return arr.reduce((a, b) => a + b, 0) / arr.length;
}

function std(arr) {
  if (arr.length < 2) return 0;
  const m = mean(arr);
  return Math.sqrt(arr.reduce((s, x) => s + (x - m) ** 2, 0) / (arr.length - 1));
}

async function runSingleSeed(sqlite3, seed, numEvents, overallStart) {
  const dbName = `edge_check_seed_${seed}.sqlite3`;
  await clearOpfsFile(dbName);
  const db = new sqlite3.oo1.OpfsDb(`/${dbName}`);
  const rng = mulberry32(seed);

  const writeLatencies = [];
  const states = { NORMAL: 0, PRUNED: 0, DOWNSAMPLED: 0 };
  let summaryBatches = 0;
  let parseErrors = 0;
  let cachedSizeBytes = 0;
  const seedStart = performance.now();

  try {
    db.exec(`
      CREATE TABLE IF NOT EXISTS event_queue (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        event_type TEXT NOT NULL,
        payload TEXT NOT NULL
      );
    `);

    for (let i = 1; i <= numEvents; i++) {
      if (i === 1 || i % POLL_INTERVAL === 0) {
        cachedSizeBytes = await getOpfsSize(dbName);
      }

      const ratio = cachedSizeBytes / QUOTA_BYTES;
      let state = 'NORMAL';
      let pruned = false;
      if (ratio >= T2) {
        state = 'DOWNSAMPLED';
        pruned = true;
      } else if (ratio >= T1) {
        state = 'PRUNED';
        pruned = true;
      }
      states[state]++;

      const payload = makePayload(i, pruned, rng);
      const t0 = performance.now();

      db.transaction((tx) => {
        if (state === 'DOWNSAMPLED' && i % 20 === 0) {
          const rows = tx.exec({
            sql: `SELECT id, payload FROM event_queue
                  WHERE event_type = 'user_interaction'
                  ORDER BY id ASC LIMIT 20`,
            returnValue: 'resultRows',
          });

          if (rows.length === 20) {
            const lats = [];
            const ids = [];
            for (const [id, rawPayload] of rows) {
              try {
                const parsed = JSON.parse(rawPayload);
                if (typeof parsed?.latency_ms === 'number') {
                  lats.push(parsed.latency_ms);
                  ids.push(id);
                }
              } catch {
                parseErrors++;
              }
            }

            if (lats.length > 0 && ids.length === rows.length) {
              const avg = lats.reduce((a, b) => a + b, 0) / lats.length;
              tx.exec({
                sql: 'INSERT INTO event_queue (event_type, payload) VALUES (?, ?)',
                bind: [
                  'user_interaction_summary',
                  JSON.stringify({ event_count: ids.length, latency_ms: avg }),
                ],
              });
              const placeholders = ids.map(() => '?').join(',');
              tx.exec({
                sql: `DELETE FROM event_queue WHERE id IN (${placeholders})`,
                bind: ids,
              });
              summaryBatches++;
            }
          }
        }

        tx.exec({
          sql: 'INSERT INTO event_queue (event_type, payload) VALUES (?, ?)',
          bind: ['user_interaction', JSON.stringify(payload)],
        });
      });

      writeLatencies.push(performance.now() - t0);

      if (i % HEARTBEAT_INTERVAL === 0 || i === numEvents) {
        self.postMessage({
          type: 'PROGRESS',
          seed,
          eventIndex: i,
          numEvents,
          seedElapsedSec: Number(((performance.now() - seedStart) / 1000).toFixed(1)),
          totalElapsedSec: Number(((performance.now() - overallStart) / 1000).toFixed(1)),
          cachedKB: Number((cachedSizeBytes / 1024).toFixed(1)),
          states: { ...states },
          summaryBatches,
        });
      }
    }

    const tRead0 = performance.now();
    const agg = db.exec({
      sql: `SELECT COUNT(*), AVG(CAST(json_extract(payload, '$.latency_ms') AS REAL)) FROM event_queue`,
      returnValue: 'resultRows',
    });
    const readMs = performance.now() - tRead0;

    writeLatencies.sort((a, b) => a - b);
    const p50 = writeLatencies[Math.floor(writeLatencies.length * 0.5)] ?? 0;
    const p95 = writeLatencies[Math.floor(writeLatencies.length * 0.95)] ?? 0;
    const finalBytes = await getOpfsSize(dbName);

    return {
      seed,
      numEvents,
      elapsedSec: Number(((performance.now() - seedStart) / 1000).toFixed(2)),
      finalKB: Number((finalBytes / 1024).toFixed(2)),
      states,
      summaryBatches,
      parseErrors,
      writeP50Ms: Number(p50.toFixed(3)),
      writeP95Ms: Number(p95.toFixed(3)),
      readQueryMs: Number(readMs.toFixed(3)),
      rowCount: agg[0]?.[0] ?? 0,
      avgLatencyMs: Number((agg[0]?.[1] ?? 0).toFixed(2)),
      rawWriteLatencies: writeLatencies,
    };
  } finally {
    db.close();
  }
}

self.onmessage = async ({ data }) => {
  if (data?.type === 'CLEAR') {
    for (const seed of [101, 202, 303]) {
      await clearOpfsFile(`edge_check_seed_${seed}.sqlite3`);
    }
    await clearOpfsFile('edge_check.sqlite3');
    self.postMessage({ type: 'CLEARED' });
    return;
  }

  if (data?.type !== 'RUN') return;

  const numEvents = data.numEvents ?? 5000;
  const seeds = data.seeds ?? [101, 202, 303];
  const overallStart = performance.now();

  try {
    const sqlite3 = await sqlite3InitModule();
    const perSeed = [];
    const allWrites = [];

    for (const seed of seeds) {
      const result = await runSingleSeed(sqlite3, seed, numEvents, overallStart);
      allWrites.push(...result.rawWriteLatencies);
      delete result.rawWriteLatencies;
      perSeed.push(result);
    }

    allWrites.sort((a, b) => a - b);
    const pooledP50 = allWrites[Math.floor(allWrites.length * 0.5)] ?? 0;
    const pooledP95 = allWrites[Math.floor(allWrites.length * 0.95)] ?? 0;
    const sizes = perSeed.map((r) => r.finalKB);
    const reads = perSeed.map((r) => r.readQueryMs);
    const avgLats = perSeed.map((r) => r.avgLatencyMs);

    self.postMessage({
      type: 'DONE',
      ok: true,
      crossOriginIsolated: self.crossOriginIsolated,
      seeds,
      numEventsPerSeed: numEvents,
      totalSec: Number(((performance.now() - overallStart) / 1000).toFixed(2)),
      pooled: {
        finalKBMean: Number(mean(sizes).toFixed(2)),
        finalKBStd: Number(std(sizes).toFixed(2)),
        writeP50Ms: Number(pooledP50.toFixed(3)),
        writeP95Ms: Number(pooledP95.toFixed(3)),
        readQueryMsMean: Number(mean(reads).toFixed(3)),
        readQueryMsStd: Number(std(reads).toFixed(3)),
        avgLatencyMsMean: Number(mean(avgLats).toFixed(2)),
        totalSummaryBatches: perSeed.reduce((s, r) => s + r.summaryBatches, 0),
        totalParseErrors: perSeed.reduce((s, r) => s + r.parseErrors, 0),
      },
      perSeed,
    });
  } catch (err) {
    self.postMessage({
      type: 'ERROR',
      message: err?.message ?? String(err),
      stack: err?.stack ?? null,
    });
  }
};
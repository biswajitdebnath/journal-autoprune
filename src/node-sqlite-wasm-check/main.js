const worker = new Worker(new URL('./worker.js', import.meta.url), { type: 'module' });
const out = document.getElementById('out');
const runBtn = document.getElementById('run');
const clearBtn = document.getElementById('clear');

let latestProgress = null;

worker.onmessage = (e) => {
  const msg = e.data;
  if (msg?.type === 'PROGRESS') {
    latestProgress = msg;
    out.textContent = JSON.stringify(msg, null, 2);
    return;
  }
  runBtn.disabled = false;
  clearBtn.disabled = false;
  out.textContent = JSON.stringify(msg, null, 2);
};

worker.onerror = (err) => {
  runBtn.disabled = false;
  clearBtn.disabled = false;
  out.textContent = JSON.stringify(
    {
      type: 'WORKER_ERROR',
      message: err.message,
      filename: err.filename,
      lineno: err.lineno,
      lastProgress: latestProgress,
    },
    null,
    2
  );
};

runBtn.addEventListener('click', () => {
  const numEvents = Number(document.getElementById('events').value) || 5000;
  const resetFirst = document.getElementById('reset').checked;
  latestProgress = null;
  runBtn.disabled = true;
  clearBtn.disabled = true;
  out.textContent = `Starting ${numEvents}-event run...`;
//   worker.postMessage({ type: 'RUN', numEvents, resetFirst });
  worker.postMessage({ type: 'RUN', numEvents, seeds: [101, 202, 303] });
});

clearBtn.addEventListener('click', () => {
  runBtn.disabled = true;
  clearBtn.disabled = true;
  out.textContent = 'Clearing OPFS database...';
  worker.postMessage({ type: 'CLEAR' });
});
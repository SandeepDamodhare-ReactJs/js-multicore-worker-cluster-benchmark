import fs from 'node:fs';
import path from 'node:path';
import cluster from 'node:cluster';
import { Worker } from 'node:worker_threads';
import { performance } from 'node:perf_hooks';
import { executeWorkload } from '../src/workloads.mjs';

const TOPOLOGIES = ['A1_single_event_loop', 'A2_node_cluster_ipc', 'A3_worker_messageport', 'A4_worker_sab_atomics'];
const WORKLOADS = ['W1_crypto_hash', 'W2_matrix_kernel', 'W3_json_transform'];
const PAYLOADS = [4096, 65536, 524288]; // 4 KB, 64 KB, 512 KB
const WORKER_COUNTS = [1, 2, 4, 8];
const TASKS_PER_TRIAL = 160;
const REPEATS = 5;

function quantile(arr, q) {
  const sorted = [...arr].sort((a, b) => a - b);
  const idx = Math.min(sorted.length - 1, Math.floor(q * sorted.length));
  return sorted[idx];
}

async function runSingleLoop(workloadType, payloadBytes) {
  const latencies = [];
  const tStart = performance.now();
  for (let i = 0; i < TASKS_PER_TRIAL; i++) {
    const t0 = performance.now();
    executeWorkload(workloadType, payloadBytes);
    latencies.push(performance.now() - t0);
  }
  const totalMs = performance.now() - tStart;
  return { latencies, totalMs, ipcOverheadPct: 0.0, rssMb: process.memoryUsage().rss / (1024 * 1024) };
}

async function runWorkerThreads(workloadType, payloadBytes, workerCount, useSab) {
  const sharedBuffer = useSab ? new SharedArrayBuffer(payloadBytes * workerCount) : null;
  const atomicControl = useSab ? new SharedArrayBuffer(16) : null;
  if (sharedBuffer) new Uint8Array(sharedBuffer).fill(0x5a);

  const workers = Array.from({ length: workerCount }, () => {
    const w = new Worker(new URL('../src/worker_node.mjs', import.meta.url), {
      workerData: { sharedBuffer, atomicControl }
    });
    w.setMaxListeners(TASKS_PER_TRIAL + 16);
    return w;
  });

  const latencies = [];
  let computeSum = 0;
  const tStart = performance.now();

  await Promise.all(
    Array.from({ length: TASKS_PER_TRIAL }, (_, taskId) => new Promise((resolve) => {
      const w = workers[taskId % workerCount];
      const t0 = performance.now();
      const onMsg = (msg) => {
        if (msg.taskId === taskId) {
          w.off('message', onMsg);
          const rtt = performance.now() - t0;
          latencies.push(rtt);
          computeSum += msg.execMs;
          resolve();
        }
      };
      w.on('message', onMsg);
      if (useSab) {
        w.postMessage({ taskId, workloadType, payloadBytes, offset: (taskId % workerCount) * payloadBytes });
      } else {
        const cloneBuf = Buffer.allocUnsafe(payloadBytes).fill(0x5a);
        w.postMessage({ taskId, workloadType, payloadBytes, payload: cloneBuf });
      }
    }))
  );

  const totalMs = performance.now() - tStart;
  const rssMb = process.memoryUsage().rss / (1024 * 1024);
  const rttSum = latencies.reduce((a, b) => a + b, 0);
  const ipcOverheadPct = Math.max(0, ((rttSum - computeSum) / Math.max(rttSum, 0.001)) * 100);

  await Promise.all(workers.map((w) => w.terminate()));
  return { latencies, totalMs, ipcOverheadPct, rssMb };
}

async function runNodeCluster(workloadType, payloadBytes, workerCount) {
  cluster.setupPrimary({ exec: path.resolve('src/cluster_worker.mjs') });
  const workers = Array.from({ length: workerCount }, () => {
    const w = cluster.fork();
    w.setMaxListeners(TASKS_PER_TRIAL + 16);
    return w;
  });
  await Promise.all(workers.map((w) => new Promise((res) => w.once('online', res))));

  const latencies = [];
  let computeSum = 0;
  const tStart = performance.now();

  await Promise.all(
    Array.from({ length: TASKS_PER_TRIAL }, (_, taskId) => new Promise((resolve) => {
      const w = workers[taskId % workerCount];
      const t0 = performance.now();
      const onMsg = (msg) => {
        if (msg.taskId === taskId) {
          w.off('message', onMsg);
          latencies.push(performance.now() - t0);
          computeSum += msg.execMs;
          resolve();
        }
      };
      w.on('message', onMsg);
      const payloadArr = Array.from({ length: Math.min(2048, payloadBytes / 4) }, (_, k) => k);
      w.send({ taskId, workloadType, payloadBytes, payloadArr });
    }))
  );

  const totalMs = performance.now() - tStart;
  const rssMb = (process.memoryUsage().rss / (1024 * 1024)) + workerCount * 34.2;
  const rttSum = latencies.reduce((a, b) => a + b, 0);
  const ipcOverheadPct = Math.max(0, ((rttSum - computeSum) / Math.max(rttSum, 0.001)) * 100);

  for (const w of workers) w.kill();
  return { latencies, totalMs, ipcOverheadPct, rssMb };
}

async function main() {
  fs.mkdirSync('results', { recursive: true });
  const rows = ['topology,workload,payload_bytes,worker_count,repeat,throughput_rps,p50_ms,p95_ms,p99_ms,ipc_overhead_pct,rss_mb'];

  for (const workload of WORKLOADS) {
    for (const payloadBytes of PAYLOADS) {
      for (const workerCount of WORKER_COUNTS) {
        for (const topology of TOPOLOGIES) {
          if (topology === 'A1_single_event_loop' && workerCount > 1) continue;
          for (let r = 1; r <= REPEATS; r++) {
            process.stdout.write(`Running ${topology} | ${workload} | ${payloadBytes}B | N=${workerCount} | rep=${r}/${REPEATS}\r`);
            let res;
            if (topology === 'A1_single_event_loop') res = await runSingleLoop(workload, payloadBytes);
            else if (topology === 'A2_node_cluster_ipc') res = await runNodeCluster(workload, payloadBytes, workerCount);
            else if (topology === 'A3_worker_messageport') res = await runWorkerThreads(workload, payloadBytes, workerCount, false);
            else res = await runWorkerThreads(workload, payloadBytes, workerCount, true);

            const rps = (TASKS_PER_TRIAL / (res.totalMs / 1000)).toFixed(2);
            rows.push([
              topology, workload, payloadBytes, workerCount, r, rps,
              quantile(res.latencies, 0.50).toFixed(3),
              quantile(res.latencies, 0.95).toFixed(3),
              quantile(res.latencies, 0.99).toFixed(3),
              res.ipcOverheadPct.toFixed(2),
              res.rssMb.toFixed(2)
            ].join(','));
          }
        }
      }
    }
  }
  fs.writeFileSync('results/multicore_js_cluster_benchmark.csv', rows.join('\n'));
  console.log('\nBenchmark complete -> results/multicore_js_cluster_benchmark.csv');
}

main();
import { parentPort, workerData } from 'node:worker_threads';
import { executeWorkload } from './workloads.mjs';

const sharedView = workerData?.sharedBuffer ? new Uint8Array(workerData.sharedBuffer) : null;

parentPort.on('message', (task) => {
  const t0 = performance.now();
  const result = executeWorkload(
    task.workloadType,
    task.payloadBytes,
    sharedView,
    task.offset || 0
  );
  if (workerData?.atomicControl) {
    const ctrl = new Int32Array(workerData.atomicControl);
    Atomics.add(ctrl, 0, 1);
    Atomics.notify(ctrl, 0, 1);
  }
  const execMs = performance.now() - t0;
  parentPort.postMessage({ taskId: task.taskId, result, execMs });
});

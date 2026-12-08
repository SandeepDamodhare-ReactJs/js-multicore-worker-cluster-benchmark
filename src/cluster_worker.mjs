import { executeWorkload } from './workloads.mjs';

process.on('message', (task) => {
  const t0 = performance.now();
  const result = executeWorkload(task.workloadType, task.payloadBytes);
  const execMs = performance.now() - t0;
  process.send({ taskId: task.taskId, result, execMs });
});

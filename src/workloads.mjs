import crypto from 'node:crypto';

export function executeWorkload(workloadType, payloadBytes, bufferView = null, offset = 0) {
  if (workloadType === 'W1_crypto_hash') {
    const buf = bufferView
      ? bufferView.subarray(offset, offset + payloadBytes)
      : Buffer.allocUnsafe(payloadBytes).fill(0x5a);
    let digest = buf;
    for (let i = 0; i < 12; i++) {
      digest = crypto.createHash('sha256').update(digest).digest();
    }
    return digest[0];
  }

  if (workloadType === 'W2_matrix_kernel') {
    const n = Math.max(16, Math.floor(Math.sqrt(payloadBytes / 8)));
    let acc = 0.0;
    for (let i = 0; i < n; i++) {
      for (let j = 0; j < n; j++) {
        const val = bufferView ? bufferView[(offset + (i * n + j)) % bufferView.length] : ((i * 31 + j * 17) & 0xff);
        acc += Math.sin(val * 0.01) * Math.cos((i + j) * 0.05);
      }
    }
    return Math.round(acc * 1000);
  }

  // W3_json_transform: Structured record batch serialization & filtering
  const recordCount = Math.max(8, Math.floor(payloadBytes / 128));
  const records = new Array(recordCount);
  for (let i = 0; i < recordCount; i++) {
    records[i] = {
      id: i,
      node: `worker-${i % 8}`,
      ts: 1733640000 + i,
      metric: (i * 1.37) % 100,
      flags: ['active', 'verified', i % 2 === 0 ? 'edge' : 'core']
    };
  }
  const serialized = JSON.stringify(records);
  const parsed = JSON.parse(serialized);
  let sum = 0;
  for (let i = 0; i < parsed.length; i++) sum += parsed[i].metric;
  return Math.round(sum);
}

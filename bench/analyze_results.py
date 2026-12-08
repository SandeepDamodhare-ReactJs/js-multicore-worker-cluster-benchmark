import pandas as pd

df = pd.read_csv("results/multicore_js_cluster_benchmark.csv")
summary = df.groupby(["topology", "workload", "payload_bytes", "worker_count"]).agg(
    rps_mean=("throughput_rps", "mean"),
    rps_sd=("throughput_rps", "std"),
    p50_mean=("p50_ms", "mean"),
    p95_mean=("p95_ms", "mean"),
    p99_mean=("p99_ms", "mean"),
    ipc_mean=("ipc_overhead_pct", "mean"),
    rss_mean=("rss_mb", "mean"),
).reset_index()

summary.to_csv("results/summary_statistics.csv", index=False)
print("Summary statistics updated -> results/summary_statistics.csv")
print(summary[summary["worker_count"] == 8].to_string(index=False))

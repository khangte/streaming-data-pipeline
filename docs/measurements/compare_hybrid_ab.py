"""A/B 실행별 analysis.json의 스파이크 집계를 한 파일로 모으고 반복 간, 경로 간 차이를 계산한다.

  python3 docs/measurements/compare_hybrid_ab.py docs/measurements/2026-12-07-hybrid-ab A1 A2 B1 B2
"""

import json
import re
import sys
from pathlib import Path

KEYS = ("input", "trigger", "classify", "jdbc", "dlq", "max_cache_bytes")
JOB_KEYS = ("wall_ms", "task_span_ms", "task_run_sum_ms", "task_cpu_ms", "task_gc_max_ms", "cache_read_bytes",
            "cache_bytes_by_rank_mean", "task_ms_by_cache_rank_mean")


def cgroup_delta(path: Path) -> dict:
    """실행 전후 cgroup cpu.stat 차이(컨테이너별 CPU 사용과 throttle)."""
    def read(name):
        text = (path / name).read_text()
        out = {}
        for c in ("spark", "clickhouse", "kafka"):
            block = re.search(rf"log-etlm-2-{c}-1\n(.*?)(?=log-etlm-2-|\Z)", text, re.S)
            pairs = dict(line.split()[:2] for line in block[1].splitlines() if len(line.split()) == 2)
            out[c] = {k: int(pairs[k]) for k in ("usage_usec", "nr_throttled", "throttled_usec")}
        return out
    before, after = read("cg_before.txt"), read("cg_after.txt")
    return {c: {k: after[c][k] - before[c][k] for k in after[c]} for c in after}


def main():
    root, runs = Path(sys.argv[1]), sys.argv[2:]
    out = {}
    for run in runs:
        data = json.loads((root / run / "analysis.json").read_text())
        spike = data["spike"]
        out[run] = {
            "batches": spike["batch_count"], "layout": spike["layout"],
            **{k: spike[k] for k in KEYS}, "per_input_us": spike["per_input_us"],
            "jobs": {role: {k: v[k] for k in JOB_KEYS if k in v} for role, v in spike["jobs"].items()},
            "python": spike["python"], "inserts": spike["inserts"],
            "host_stalls": len(data["host_stalls"]), "failed_attempts": len(data["failed_attempts"]),
            "batch_totals": data["batch_totals"], "cgroup_delta": cgroup_delta(root / run),
        }
    avg = lambda run, key: out[run][key]["avg"]  # noqa: E731
    diffs = {}
    for key in ("trigger", "classify", "jdbc", "dlq"):
        a = [avg(r, key) for r in runs if r.startswith("A")]
        b = [avg(r, key) for r in runs if r.startswith("B")]
        diffs[key] = {"A_spread_ms": round(max(a) - min(a), 1), "B_spread_ms": round(max(b) - min(b), 1),
                      "B_minus_A_mean_ms": round(sum(b) / len(b) - sum(a) / len(a), 1)}
    result = {"runs": out, "avg_differences": diffs}
    (root / "summary.json").write_text(json.dumps(result, ensure_ascii=False, indent=2) + "\n")
    print(json.dumps(diffs, ensure_ascii=False))


if __name__ == "__main__":
    main()

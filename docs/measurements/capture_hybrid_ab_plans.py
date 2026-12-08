"""A/B 평가 배치 한 개의 Spark SQL 상세 실행 계획을 저장한다."""

import gzip
import json
import re
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

from collect_spark_tasks import get


def capture(path):
    """평가 배치의 집계 및 두 쓰기 실행 계획을 가져온다."""
    ids_path = path / "ids.txt"
    while not ids_path.exists() or "gen_start " not in ids_path.read_text():
        time.sleep(1)
    ids = dict(line.split(maxsplit=1) for line in ids_path.read_text().splitlines())
    start = datetime.fromisoformat(ids["gen_start"]).replace(tzinfo=timezone.utc)
    wait_until = start + timedelta(seconds=365)
    time.sleep(max(0, (wait_until - datetime.now(timezone.utc)).total_seconds()))
    app_id = get("")[0]["id"]
    executions = get(f"/{app_id}/sql?details=false&planDescription=false")
    by_batch = {}
    for execution in executions:
        description = execution["description"]
        match = re.search(r"batch = (\d+)$", description)
        if match and ids["spark_run_id"] in description and execution["status"] == "COMPLETED":
            jobs = execution["successJobIds"]
            if jobs:
                by_batch.setdefault(int(match[1]), []).append(execution)
    batch, chosen = max((key, value) for key, value in by_batch.items() if len(value) >= 3)
    details = [get(f"/{app_id}/sql/{x['id']}?details=true&planDescription=true") for x in chosen]
    with gzip.open(path / "sample_plan.json.gz", "wt", encoding="utf-8") as stream:
        json.dump({"batch": batch, "executions": details}, stream, ensure_ascii=False)


if __name__ == "__main__":
    for variant in sys.argv[2:]:
        capture(Path(sys.argv[1]) / variant)

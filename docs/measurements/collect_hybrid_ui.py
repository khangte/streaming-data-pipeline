"""Spark UI REST에서 완료 SQL 실행 지표와 배치 캐시 상태를 수집한다."""

import gzip
import json
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

from collect_spark_tasks import get


def main() -> None:
    """캐시는 0.5초마다, 완료 SQL 상세는 15초마다 저장한다."""
    out = Path(sys.argv[1])
    seen = set()
    next_sql = 0.0
    app = None
    with (out / "storage.jsonl").open("w", buffering=1) as storage, gzip.open(
        out / "sql.jsonl.gz", "wt", encoding="utf-8"
    ) as sql:
        while True:
            stop = (out / "STOP").exists()
            try:
                app = app or get("")[0]["id"]
                now = datetime.now(timezone.utc).isoformat()
                rdds = get(f"/{app}/storage/rdd")
                storage.write(json.dumps({"at": now, "rdds": [{
                    key: rdd[key] for key in ("id", "numPartitions", "numCachedPartitions", "memoryUsed", "diskUsed")
                } for rdd in rdds]}) + "\n")
                if stop or time.monotonic() >= next_sql:
                    executions = get(f"/{app}/sql?details=false&planDescription=false")
                    for execution in executions:
                        ident = execution["id"]
                        if ident in seen or execution["status"] == "RUNNING":
                            continue
                        detail = get(f"/{app}/sql/{ident}?details=true&planDescription=false")
                        if detail["status"] != "RUNNING":
                            sql.write(json.dumps(detail) + "\n")
                            seen.add(ident)
                    sql.flush()
                    next_sql = time.monotonic() + 15
            except Exception as exc:
                print(f"{datetime.now(timezone.utc).isoformat()} {exc}", file=sys.stderr, flush=True)
            if stop:
                return
            time.sleep(0.5)


if __name__ == "__main__":
    main()

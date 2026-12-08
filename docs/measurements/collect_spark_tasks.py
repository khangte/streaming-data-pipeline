"""실행 중인 Spark UI REST에서 job 목록과 모든 job의 태스크 지표를 주기적으로 모아 파일로 남긴다.

사용: python3 docs/measurements/collect_spark_tasks.py <출력 디렉터리> [주기 초]
- 출력: jobs.json(jobId 기준 누적), tasks.jsonl(job stage의 태스크 1행씩, jobName 포함). 출력 디렉터리에 STOP 파일이 생기면 마지막 수집 뒤 끝낸다.
- Spark UI 보관 한도(job 1,000개) 안에서 사라지기 전에 받으려고 주기적으로 받는다. 읽기만 하며 Spark를 바꾸지 않는다.
"""

import json
import os
import sys
import time
import urllib.request
from pathlib import Path

BASE = f"http://127.0.0.1:{os.environ.get('SPARK_UI_PORT', '4040')}/api/v1/applications"


def get(path: str):
    """Spark UI REST JSON 응답을 돌려준다."""
    with urllib.request.urlopen(f"{BASE}{path}", timeout=10) as r:
        return json.load(r)


def poll(app: str, jobs: dict, seen: set, task_file) -> None:
    """새 job을 누적하고, 완료된 job의 stage 태스크를 한 번씩만 기록한다."""
    for job in get(f"/{app}/jobs?status=succeeded"):
        jobs[job["jobId"]] = job
        for sid in job["stageIds"]:
            if sid in seen:
                continue
            for st in get(f"/{app}/stages/{sid}"):
                tasks = get(f"/{app}/stages/{sid}/{st['attemptId']}/taskList?length=500")
                for t in tasks:
                    m = t.get("taskMetrics") or {}
                    task_file.write(json.dumps({
                        "jobId": job["jobId"], "jobName": job["name"][:20], "stageId": sid, "stageName": st["name"][:40], "numTasks": st["numTasks"],
                        "taskId": t["taskId"], "index": t["index"], "status": t["status"], "launchTime": t["launchTime"],
                        "duration": t.get("duration"), "schedulerDelay": t.get("schedulerDelay"),
                        "executorRunTime": m.get("executorRunTime"), "executorCpuTime": m.get("executorCpuTime"),
                        "jvmGcTime": m.get("jvmGcTime"), "resultSerializationTime": m.get("resultSerializationTime"),
                        "executorDeserializeTime": m.get("executorDeserializeTime"),
                        "recordsRead": (m.get("inputMetrics") or {}).get("recordsRead"),
                        "bytesRead": (m.get("inputMetrics") or {}).get("bytesRead"),
                        "recordsWritten": (m.get("outputMetrics") or {}).get("recordsWritten"),
                        "shuffleRecordsRead": (m.get("shuffleReadMetrics") or {}).get("recordsRead"),
                    }) + "\n")
            task_file.flush()
            seen.add(sid)


def main() -> None:
    out = Path(sys.argv[1])
    every = float(sys.argv[2]) if len(sys.argv) > 2 else 20
    out.mkdir(parents=True, exist_ok=True)
    app, jobs, seen = None, {}, set()
    with open(out / "tasks.jsonl", "a") as task_file:
        while True:
            stop = (out / "STOP").exists()
            try:
                app = app or get("")[0]["id"]
                poll(app, jobs, seen, task_file)
                (out / "jobs.json").write_text(json.dumps(list(jobs.values())))
            except Exception as exc:  # Spark가 아직 안 떴거나 일시 오류면 다음 주기에 다시 받는다
                print("poll error", exc, file=sys.stderr)
            if stop:
                return
            time.sleep(every)


if __name__ == "__main__":
    main()

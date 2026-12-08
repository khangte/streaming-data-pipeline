"""jstack 반복 샘플(run_jdbc_decomp.sh sample)에서 JDBC 쓰기 태스크 스레드의 시간 구성을 분류한다.

사용: python3 docs/measurements/analyze_jstack.py <jstack.txt> > out.json
- 대상: 이름이 'Executor task launch worker'이고 스택에 JdbcUtils$.savePartition이 있는 스레드 샘플.
- 분류는 스택 안 프레임으로 정한다(위에서 아래로 먼저 맞는 규칙). 규칙은 CATEGORIES 참고.
- 샘플은 jstack을 연속 실행해 얻은 것이라 간격이 일정하지 않다. 비율만 의미 있고 절대 시간으로 쓰지 않는다.
"""

import json
import re
import sys
from collections import Counter

# (이름, 스택 안에서 찾을 정규식). 위에서부터 먼저 맞는 것으로 분류한다.
# 네트워크, 압축은 executeBatch 안에서 일어나므로 드라이버 범주보다 앞에 둔다.
CATEGORIES = [
    ("network_read_response", re.compile(r"socketRead|SocketInputStream\.read|NioSocketImpl\.(read|implRead)|SocketDispatcher\.read")),
    ("network_write_request", re.compile(r"socketWrite|SocketOutputStream\.write|NioSocketImpl\.(write|implWrite)|SocketDispatcher\.write")),
    ("connect", re.compile(r"Socket\.connect|NioSocketImpl\.(connect|implConnect)")),
    ("driver_compress", re.compile(r"net\.jpountz|LZ4|Deflater|GZIP|Compress")),
    ("driver_executeBatch_other", re.compile(r"PreparedStatementImpl\.executeBatch")),
    ("driver_set_values_addBatch", re.compile(r"PreparedStatementImpl\.(addBatch|set\w+|encodeObject)|SQLUtils")),
    ("spark_from_json_parse", re.compile(r"Jackson|JsonToStructs|JsonFilters|JsonExpressionUtils|from_json")),
    ("spark_cache_read", re.compile(r"InMemoryTableScan|CachedRDD|CachedBatch|ColumnAccessor|ColumnarBatch")),
]
TASK = re.compile(r'^"Executor task launch worker')


def category(frames: list[str]) -> str:
    """스택 프레임 목록을 시간 구성 범주 하나로 분류한다."""
    text = "\n".join(frames)
    for name, rx in CATEGORIES:
        if rx.search(text):
            return name
    return "spark_plan_and_row_convert_other"  # savePartition의 행 읽기와 setter에서 위 범주에 안 잡힌 나머지


def main() -> None:
    counts, tops, samples, cur, in_task = Counter(), Counter(), 0, [], False
    detail = Counter()

    def flush() -> None:
        nonlocal cur
        if cur and any("JdbcUtils$.savePartition" in f for f in cur):
            counts[category(cur)] += 1
            tops[cur[0].strip()[:150]] += 1
            # savePartition 바로 아래(안쪽) 첫 프레임의 클래스로 세부 구분
            for i, f in enumerate(cur):
                if "JdbcUtils$.savePartition" in f:
                    detail[cur[i - 1].strip().split("(")[0][:110] if i else "(savePartition 자체)"] += 1
                    break
        cur = []

    with open(sys.argv[1], errors="replace") as fh:
        for line in fh:
            if line.startswith("==="):
                samples += 1
            if line.startswith('"'):
                flush()
                in_task = bool(TASK.match(line))
            elif in_task and line.lstrip().startswith("at "):
                cur.append(line.rstrip())
        flush()
    total = sum(counts.values())
    print(json.dumps({"jstack_samples": samples, "write_thread_samples": total,
                      "category_ratio": {k: round(v / total, 3) for k, v in counts.most_common()},
                      "category_samples": dict(counts), "direct_callee_of_savePartition": detail.most_common(12),
                      "top_frames": tops.most_common(15)}, ensure_ascii=False, indent=1))


if __name__ == "__main__":
    main()

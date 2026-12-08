"""기본 pytest 수집 순서를 유지하며 마지막 안전성 테스트의 입력 ID를 확인한다."""

import json
import sys
import pytest

TARGET = "test_혼합_검증_1단_통과_입력은_classify도_같은_유효_판정"

class Audit:
    """안전성 테스트의 지역 변수에서 실제 입력과 결과 건수를 기록한다."""

    @pytest.hookimpl(hookwrapper=True)
    def pytest_runtest_call(self, item):
        """안전성 테스트가 정상 종료하면 모든 입력 ID가 있는지 확인한다."""
        if item.name != TARGET:
            yield
            return
        captured = {}

        def observe(frame, event, arg):
            """대상 테스트 반환 시점의 데이터프레임 수집 결과를 집계한다."""
            if event == "return" and frame.f_code.co_name == TARGET:
                local = frame.f_locals
                if "rows" in local:
                    captured.update({
                        "recorded": len(item.module.CLASSIFY_INPUTS),
                        "variants": len(local["variants"]),
                        "boundary_cases": len(local["cases"]),
                        "generated": len(local["events"]),
                        "rows": len(local["rows"]),
                        "total": len(local["values"]),
                        "fast_accepted": len(local["passed"]),
                        "all_ids_present": {r["id"] for r in local["rows"]} == set(range(len(local["values"]))),
                    })

        sys.setprofile(observe)
        try:
            outcome = yield
        finally:
            sys.setprofile(None)
        outcome.get_result()
        assert captured["recorded"] > 3000 and captured["all_ids_present"], captured
        assert captured["rows"] == captured["total"] == sum(captured[k] for k in
            ("recorded", "variants", "boundary_cases", "generated")), captured
        print("SAFETY_CORPUS " + json.dumps(captured, sort_keys=True), flush=True)

raise SystemExit(pytest.main([
    "-p", "no:cacheprovider", "/opt/app/apps/streaming/tests/test_transforms_validation.py", "-v", "-s",
], plugins=[Audit()]))

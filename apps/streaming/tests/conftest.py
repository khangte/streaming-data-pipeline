"""테스트 공용 헬퍼: 표준 샘플 로더와 주문 변형 도구."""

import copy
import json
from pathlib import Path

import pytest

SAMPLES = Path(__file__).resolve().parents[3] / "contracts" / "samples"


def sample_bytes(name: str) -> bytes:
    """표준 샘플 파일의 페이로드 bytes(끝 LF 제외)를 읽는다."""
    return (SAMPLES / name).read_bytes().rstrip(b"\n")


def dump(doc) -> bytes:
    """문서를 공백 없는 UTF-8 JSON bytes로 직렬화한다."""
    return json.dumps(doc, separators=(",", ":"), ensure_ascii=False).encode("utf-8")


@pytest.fixture
def order_doc() -> dict:
    """표준 정상 주문 샘플을 dict로 돌려준다. 호출마다 새 복사본이다."""
    return json.loads(sample_bytes("valid_order_completed.json"))


@pytest.fixture
def mutate(order_doc):
    """표준 주문에 변경을 적용해 bytes로 직렬화하는 함수를 돌려준다.

    사용: mutate(lambda d: d["properties"].pop("order_id"))
    """

    def _apply(fn) -> bytes:
        doc = copy.deepcopy(order_doc)
        fn(doc)
        return dump(doc)

    return _apply


@pytest.fixture(scope="session")
def spark():
    """UTC 시간대, 셔플 3의 local 세션. 운영과 같은 설정으로 만든다. Spark 테스트 모듈이 함께 쓴다."""
    from pyspark.sql import SparkSession

    s = (SparkSession.builder.master("local[2]").appName("streaming-tests")
         .config("spark.sql.session.timeZone", "UTC").config("spark.sql.shuffle.partitions", "3")
         .config("spark.ui.enabled", "false").config("spark.driver.memory", "1g").getOrCreate())
    s.sparkContext.setLogLevel("ERROR")
    yield s
    s.stop()


def fast_cases() -> dict[str, list[tuple[str, bytes | None, str | None]]]:
    """혼합 검증 1단 사례(PRD 03 '분류 단계 혼합 검증 설계' 대응표). 값은 (이름, 원문, 기대 오류 코드나 outcome).

    reject: 기존 classify가 불량으로 보는 입력. 기대 값은 오류 코드이며 None이면 불량 여부만 본다.
    slow_valid: 기존 classify는 유효지만 1단이 애매하다고 보고 Python 경로로 보내는 입력. 기대 값은 outcome.
    fast: 1단을 통과해야 하는 입력. 기대 값은 outcome.
    """
    order, health = sample_bytes("valid_order_completed.json"), sample_bytes("valid_health_check.json")

    def sub(old: bytes, new: bytes, raw: bytes = order) -> bytes:
        """원문의 첫 일치 부분을 바꾼다. 일치하지 않으면 사례가 무의미하므로 실패시킨다."""
        assert old in raw, old
        return raw.replace(old, new, 1)

    amounts = b'"total_amount":27000,"discount_amount":3000'
    item = (b'{"product_id":"prod_0001","product_name":"USB-C Cable","category":"electronics",'
            b'"price":15000,"quantity":2}')
    big_q = (2**63 - 1) // 15000
    return {
        "reject": [
            ("null", None, "NULL_VALUE"),
            ("빈 값", b"", "EMPTY_VALUE"),
            ("파싱 불가", order[:-1] + b"!", "INVALID_JSON"),
            ("BOM", b"\xef\xbb\xbf" + order, "INVALID_JSON"),
            ("작은따옴표 키", sub(b'"event_id"', b"'event_id'"), "INVALID_JSON"),
            ("뒤쪽 여분 토큰", order + b"x", "INVALID_JSON"),
            ("끝 쉼표", order[:-1] + b",}", "INVALID_JSON"),
            ("중복 키 최상위", sub(b'"event_name":"health_check"',
                                b'"event_name":"health_check","event_name":"health_check"', health), "INVALID_JSON"),
            ("중복 키 중첩", sub(b'"os":"iOS"', b'"os":"iOS","os":"iOS"'), "INVALID_JSON"),
            ("NaN", sub(b'"total_amount":27000', b'"total_amount":NaN'), "INVALID_JSON"),
            ("Infinity", sub(b'"total_amount":27000', b'"total_amount":Infinity'), "INVALID_JSON"),
            ("-Infinity", sub(b'"discount_amount":3000', b'"discount_amount":-Infinity'), "INVALID_JSON"),
            ("잘못된 UTF-8", sub(b'"os":"iOS"', b'"os":"\xff"'), "INVALID_UTF8"),
            ("인코딩된 서로게이트", sub(b'"os":"iOS"', b'"os":"\xed\xa0\x80"'), "INVALID_UTF8"),
            ("비객체", b"[]", "SCHEMA_TYPE"),
            ("소수점 정수", sub(b'"total_amount":27000', b'"total_amount":27000.0'), "SCHEMA_TYPE"),
            ("지수 표기 정수", sub(b'"total_amount":27000', b'"total_amount":2.7e4'), "SCHEMA_TYPE"),
            ("숫자 문자열", sub(b'"total_amount":27000', b'"total_amount":"27000"'), "SCHEMA_TYPE"),
            ("문자열 필드에 숫자", sub(b'"carrier":"synthetic"', b'"carrier":123'), "SCHEMA_TYPE"),
            ("문자열 필드에 불리언", sub(b'"carrier":"synthetic"', b'"carrier":true'), "SCHEMA_TYPE"),
            ("문자열 필드에 객체", sub(b'"carrier":"synthetic"', b'"carrier":{"a":1}'), "SCHEMA_TYPE"),
            ("불리언 문자열", sub(b'"is_logged_in":true', b'"is_logged_in":"true"'), "SCHEMA_TYPE"),
            ("불리언에 숫자", sub(b'"is_logged_in":true', b'"is_logged_in":1'), "SCHEMA_TYPE"),
            ("필수 누락", sub(b',"utm_medium":"none"', b""), "SCHEMA_REQUIRED"),
            ("null 값", sub(b'"order_id":"ord_550e8400e29b41d4a716446655440000"', b'"order_id":null'), "SCHEMA_TYPE"),
            ("null 객체", sub(b'"network":{"carrier":"synthetic","country":"KR","region":"Seoul","city":"Geumcheon-gu"}',
                            b'"network":null'), "SCHEMA_TYPE"),
            ("빈 객체", sub(b'"network":{"carrier":"synthetic","country":"KR","region":"Seoul","city":"Geumcheon-gu"}',
                          b'"network":{}'), "SCHEMA_REQUIRED"),
            ("추가 필드 최상위", order[:-1] + b',"extra":1}', "SCHEMA_ADDITIONALPROPERTIES"),
            ("추가 필드 중첩", sub(b'"device_type":"mobile"', b'"device_type":"mobile","extra":"x"'),
             "SCHEMA_ADDITIONALPROPERTIES"),
            ("추가 필드 items 원소", sub(b'"quantity":2}', b'"quantity":2,"extra":1}'), "SCHEMA_ADDITIONALPROPERTIES"),
            ("대소문자 다른 키", sub(b'"event_id"', b'"Event_id"'), None),
            ("pattern 위반", sub(b'"user_id":"usr_00001"', b'"user_id":"usr_1"'), "SCHEMA_PATTERN"),
            ("끝 개행 값", sub(b'"user_id":"usr_00001"', b'"user_id":"usr_00001\\n"'), "SCHEMA_PATTERN"),
            ("끝 개행 event_id", sub(b'446655440000"', b'446655440000\\n"'), "SCHEMA_PATTERN"),
            ("대문자 UUID", sub(b'"event_id":"550e8400', b'"event_id":"550E8400'), "SCHEMA_PATTERN"),
            ("URL 쿼리", sub(b'"current_url":"/checkout/complete"', b'"current_url":"/a?x=1"'), "SCHEMA_PATTERN"),
            ("country 소문자", sub(b'"country":"KR"', b'"country":"kr"'), "SCHEMA_PATTERN"),
            ("enum 위반", sub(b'"payment_method":"credit_card"', b'"payment_method":"cash"'), "SCHEMA_ENUM"),
            ("const 위반", sub(b'"currency":"KRW"', b'"currency":"krw"'), "SCHEMA_CONST"),
            ("minimum 위반", sub(b'"quantity":2', b'"quantity":0'), "SCHEMA_MINIMUM"),
            ("음수 금액", sub(amounts, b'"total_amount":-1,"discount_amount":3000'), "SCHEMA_MINIMUM"),
            ("빈 문자열", sub(b'"os":"iOS"', b'"os":""'), "SCHEMA_MINLENGTH"),
            ("items 0건", sub(b"[" + item + b"]", b"[]"), "SCHEMA_MINITEMS"),
            ("items 2건", sub(b"[" + item + b"]", b"[" + item + b"," + item + b"]"), "SCHEMA_MAXITEMS"),
            ("items null 원소", sub(b"[" + item + b"]", b"[null]"), "SCHEMA_TYPE"),
            ("연도 0000", sub(b'"2026-11-16T06:08:00.123Z"', b'"0000-11-16T06:08:00.123Z"'), "SCHEMA_FORMAT"),
            ("초 60", sub(b'"2026-11-16T06:08:00.123Z"', b'"2026-11-16T23:59:60.000Z"'), "SCHEMA_FORMAT"),
            ("2월 30일", sub(b'"2026-11-16T06:08:00.123Z"', b'"2026-02-30T06:08:00.123Z"'), "SCHEMA_FORMAT"),
            ("윤년 아닌 2월 29일", sub(b'"2026-11-16T06:08:00.123Z"', b'"2025-02-29T06:08:00.123Z"'), "SCHEMA_FORMAT"),
            ("24시", sub(b'"2026-11-16T06:08:00.123Z"', b'"2026-11-16T24:00:00.000Z"'), "SCHEMA_FORMAT"),
            ("시각 형식", sub(b'"2026-11-16T06:08:00.123Z"', b'"2026-11-16T06:08:00Z"'), "SCHEMA_PATTERN"),
            ("event_name 미지원", sub(b'"event_name":"order_completed"', b'"event_name":"order_created"'),
             "CONTRACT_UNSUPPORTED"),
            ("event_name 대문자", sub(b'"event_name":"order_completed"', b'"event_name":"ORDER_COMPLETED"'),
             "CONTRACT_UNSUPPORTED"),
            ("schema_version 미지원", sub(b'"schema_version":"1.0.0"', b'"schema_version":"2.0.0"'),
             "CONTRACT_UNSUPPORTED"),
            ("schema_version 숫자", sub(b'"schema_version":"1.0.0"', b'"schema_version":1'), "CONTRACT_FIELD_INVALID"),
            ("event_name 누락", sub(b'"event_name":"order_completed",', b""), "CONTRACT_FIELD_INVALID"),
            ("주문에 health_check 이름", sub(b'"event_name":"order_completed"', b'"event_name":"health_check"'),
             "SCHEMA_ADDITIONALPROPERTIES"),
            ("health_check에 빈 context", health[:-1] + b',"context":{}}', "SCHEMA_ADDITIONALPROPERTIES"),
            ("health_check에 null context", health[:-1] + b',"context":null}', "SCHEMA_ADDITIONALPROPERTIES"),
            ("health_check 추가 필드", health[:-1] + b',"x":1}', "SCHEMA_ADDITIONALPROPERTIES"),
            ("health_check 필수 누락", b"{" + health.split(b",", 1)[1], "SCHEMA_REQUIRED"),
            ("health_check 이름의 주문 필드 누락", sub(b'"event_name":"health_check"',
                                                b'"event_name":"order_completed"', health), "SCHEMA_REQUIRED"),
            ("상품 이름 불일치", sub(b'"product_name":"USB-C Cable"', b'"product_name":"Other"'),
             "SEMANTIC_PRODUCT_MISMATCH"),
            ("상품 가격 불일치", sub(b'"price":15000', b'"price":16000', sub(amounts, b'"total_amount":29000,'
                                                                              b'"discount_amount":3000')),
             "SEMANTIC_PRODUCT_MISMATCH"),
            ("상품 풀에 없는 ID", sub(b'"product_id":"prod_0001"', b'"product_id":"prod_9999"'),
             "SEMANTIC_PRODUCT_MISMATCH"),
            ("지역 불일치", sub(b'"city":"Geumcheon-gu"', b'"city":"Nowhere"'), "SEMANTIC_LOCATION_MISMATCH"),
            ("지역 조합 불일치", sub(b'"region":"Seoul"', b'"region":"Busan"'), "SEMANTIC_LOCATION_MISMATCH"),
            ("금액 불일치", sub(b'"total_amount":27000', b'"total_amount":27001'), "SEMANTIC_AMOUNT_MISMATCH"),
            ("할인 상한 초과", sub(amounts, b'"total_amount":0,"discount_amount":30001'), "SEMANTIC_DISCOUNT_EXCEEDS"),
            ("곱셈 long 초과", sub(b'"quantity":2', b'"quantity":%d' % (2**62), sub(
                amounts, b'"total_amount":%d,"discount_amount":0' % (2**63 - 1))), "SEMANTIC_AMOUNT_MISMATCH"),
            ("LongType 범위 초과", sub(b'"quantity":2', b'"quantity":%d' % 2**63, sub(
                amounts, b'"total_amount":%d,"discount_amount":0' % (15000 * 2**63))), "CONVERSION_LONG_RANGE"),
            ("음수 LongType 범위 초과", sub(b'"discount_amount":3000', b'"discount_amount":%d' % -(2**63 + 1)),
             "SCHEMA_MINIMUM"),
        ],
        "slow_valid": [
            ("공백 포함", order.replace(b'":', b'": ').replace(b',"', b', "'), "order"),
            ("끝 개행", order + b"\n", "order"),
            ("키 순서 다름", sub(b'{"event_id":"550e8400-e29b-41d4-a716-446655440000","event_timestamp":'
                               b'"2026-11-16T06:08:00.123Z"',
                               b'{"event_timestamp":"2026-11-16T06:08:00.123Z","event_id":'
                               b'"550e8400-e29b-41d4-a716-446655440000"'), "order"),
            ("유니코드 이스케이프", sub(b'"os":"iOS"', b'"os":"\\uc544\\uc774"'), "order"),
            ("슬래시 이스케이프", sub(b'"current_url":"/checkout/complete"', b'"current_url":"\\/checkout"'), "order"),
            ("단독 서로게이트", sub(b'"os":"iOS"', b'"os":"\\ud800"'), "order"),
            ("-0 할인", sub(amounts, b'"total_amount":30000,"discount_amount":-0'), "order"),
            ("연도 0001", sub(b'"2026-11-16T06:08:00.123Z"', b'"0001-01-01T00:00:00.000Z"'), "order"),
            ("연도 1999", sub(b'"2026-11-16T06:08:00.123Z"', b'"1999-12-31T23:59:59.999Z"'), "order"),
            ("health_check 공백", health.replace(b",", b", "), "excluded"),
        ],
        "fast": [
            ("표준 주문", order, "order"),
            ("표준 health_check", health, "excluded"),
            ("비ASCII 문자열", sub(b'"os":"iOS"', "\"os\":\"아이폰🍎\"".encode()), "order"),
            ("윤년 2월 29일", sub(b'"2026-11-16T06:08:00.123Z"', b'"2028-02-29T23:59:59.999Z"'), "order"),
            ("할인 상한 경계", sub(amounts, b'"total_amount":0,"discount_amount":30000'), "order"),
            ("long 안 최대 수량", sub(b'"quantity":2', b'"quantity":%d' % big_q, sub(
                amounts, b'"total_amount":%d,"discount_amount":0' % (15000 * big_q))), "order"),
        ],
    }

---
paths:
  - "src/**"
  - "dags/**"
  - "tests/**"
  - "conf/**"
---

# batch 규칙 (Spark, Airflow)

Python 공통 규칙은 `python.md`, 구조 원칙은 `code-structure.md`를 따른다.

## 디렉터리 구조

```
batch/
├── src/tidelake_batch/
│   ├── jobs/
│   │   └── <job_name>/         # Spark 잡 하나 = 패키지 하나
│   │       ├── __main__.py     # 진입점: 인자 → 설정 → 읽기 → 변환 → 쓰기
│   │       ├── config.py       # 이 잡의 인자와 설정
│   │       ├── transform.py    # DataFrame → DataFrame 순수 함수
│   │       └── schema.py       # 입출력 컬럼 정의
│   ├── tables/                 # Iceberg 테이블 읽기·쓰기(병합, 덮어쓰기) 어댑터
│   ├── session.py              # SparkSession 생성
│   └── quality/                # 건수 대조, null·중복 검사
├── dags/
│   └── <dag_id>.py             # DAG 정의만. 변환 로직 없음
├── tests/
│   ├── jobs/<job_name>/        # 로컬 SparkSession으로 transform 검증
│   ├── dags/                   # DAG 적재·의존 관계 검증
│   └── integration/            # 오브젝트 스토리지·Iceberg 컨테이너가 필요한 테스트
└── conf/                       # Spark 설정 묶음(환경별 값은 infra에 둔다)
```

## Spark 잡

- **변환은 `transform.py`의 순수 함수로 둔다.** `DataFrame`을 받아 `DataFrame`을 돌려주고, 읽기·쓰기·`SparkSession` 생성·현재 시각 조회를 하지 않는다.
- **잡은 멱등해야 한다.** 같은 인자로 다시 돌리면 결과가 같다. 처리 구간(날짜, 시간)은 인자로 받고 `now()`로 정하지 않는다.
- **쓰기는 구간 단위로 교체하거나 병합한다.** 단순 추가(append)는 재실행 때 중복을 만든다.
- 드라이버로 데이터를 모으지 않는다. `collect()`, `toPandas()`는 건수가 한정된 메타데이터에만 쓴다.
- Python UDF는 쓰지 않는다. 내장 함수로 안 되면 사용자에게 확인한 뒤 pandas UDF를 쓴다.
- 조인 전에 양쪽 키의 분포를 확인한다. 쏠린 키가 있으면 처리 방법을 잡의 설명에 적는다.
- 입출력 컬럼은 `schema.py`에 명시한다. 스키마 추론에 맡기지 않는다.
- 잡 이름, 처리 구간, 입력·출력 건수를 로그와 지표로 남긴다.

## Iceberg 테이블

- 테이블 정의의 원본은 `contracts`다. 잡에서 테이블을 만들거나 컬럼을 바꾸지 않는다.
- 읽기·쓰기는 `tables/`의 함수로만 한다. 잡에서 테이블 이름과 SQL을 직접 조립하지 않는다.
- 컴팩션과 스냅숏 만료는 별도 잡으로 두고 데이터 잡에 섞지 않는다.

## Airflow DAG

- **DAG 파일에는 정의만 둔다.** 변환 로직, 무거운 import, DB 조회를 넣지 않는다. DAG 파일은 스케줄러가 계속 다시 읽는다.
- 태스크는 Spark 잡을 제출만 한다. 태스크 안에서 데이터를 처리하지 않는다.
- 처리 구간은 Airflow가 주는 데이터 구간에서 받아 잡 인자로 넘긴다.
- `catchup`, `max_active_runs`, 재시도 횟수와 간격을 DAG마다 명시한다.
- DAG ID와 파일 이름을 같게 한다. 태스크 ID는 `<동사>_<대상>` 형식으로 한다.
- 태스크 사이에 큰 데이터를 XCom으로 넘기지 않는다. 경로나 식별자만 넘긴다.

## 테스트

공통 규칙은 `testing.md`를 따른다.

- `transform.py`는 작은 `DataFrame`을 직접 만들어 넣고 결과를 비교한다. 파일이나 테이블을 읽지 않는다.
- 멱등성 테스트: 같은 구간을 두 번 처리한 결과가 한 번 처리한 결과와 같은지 본다.
- DAG 테스트: 모든 DAG가 오류 없이 적재되고 순환이 없는지 본다.
- 로컬 `SparkSession`은 테스트 세션 전체에서 하나만 만든다(pytest fixture, `scope="session"`).

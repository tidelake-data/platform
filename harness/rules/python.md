---
paths:
  - "**/*.py"
  - "**/pyproject.toml"
---

# Python 규칙 (loadgen, batch, contracts 도구)

공통 원칙은 `code-structure.md`를 따른다. `batch` 레포의 Spark·Airflow 구조는 `batch.md`에 있다.

## 디렉터리 구조

```
<repo>/
├── pyproject.toml          # uv로 관리. 의존성, pytest, mypy 설정
├── ruff.toml               # 메인 레포에서 배포된다. 고치지 않는다
├── src/tidelake_<repo>/    # 패키지 하나. 이름은 tidelake_<레포 이름>
│   ├── __main__.py         # 진입점: 인자와 설정을 읽고 조립해 실행
│   ├── config.py           # 설정 객체 하나
│   ├── <feature>/          # 기능 단위 하위 패키지
│   │   ├── __init__.py     # 밖에 공개하는 이름만 내보낸다
│   │   ├── model.py        # 값 객체(dataclass)
│   │   ├── <동사>.py       # 핵심 로직. 입출력 없음
│   │   └── io.py           # 입출력 어댑터
│   └── <공용 모듈>/        # 둘 이상의 기능이 쓰는 것만
├── tests/
│   ├── <feature>/          # 소스 구조를 따른다
│   └── integration/        # 컨테이너·외부 시스템이 필요한 테스트
└── tools/                  # 패키지에 속하지 않는 단일 파일 도구(검사 스크립트 등)
```

- 소스는 반드시 `src/` 아래에 둔다. 레포 루트에 패키지를 두지 않는다.
- `tools/`의 스크립트도 테스트와 타입 검사 대상이다.
- 실행은 `uv run python -m tidelake_<repo>`로 한다. 경로를 직접 조작(`sys.path`)하지 않는다.

## 모듈화

- 기능 패키지는 `__init__.py`에서 내보낸 이름으로만 서로 쓴다. 다른 기능의 내부 모듈을 직접 import하지 않는다.
- 핵심 로직 모듈은 `io` 모듈, 네트워크·DB 클라이언트, `os.environ`, `datetime.now()`, `random`을 직접 쓰지 않는다. 필요한 값은 인자나 주입된 객체로 받는다.
- 모듈 수준에서 연결을 열거나 설정을 읽지 않는다. import만으로 부작용이 없어야 한다.
- 전역 가변 상태를 두지 않는다.

## 타입과 데이터

- 모든 함수에 타입을 단다. mypy `strict`를 통과해야 한다.
- 값 객체는 `@dataclass(frozen=True, slots=True)`로 둔다. 딕셔너리를 구조체처럼 넘기지 않는다.
- `Any`는 외부 라이브러리 경계에서만 쓰고, 바로 구체 타입으로 좁힌다.

## 오류 처리

- 예외를 삼키지 않는다. `except Exception`은 진입점과 재시도 경계에서만 쓰고 반드시 기록한다.
- 잘못된 입력 데이터는 예외로 흐름을 끊지 않고 결과 값(정상/격리)으로 돌려준다. 격리 여부 판정은 핵심 로직이다.
- 기능별 예외는 그 기능 패키지에 정의한다.

## 설정과 로그

- 설정은 `config.py`의 객체 하나로 모으고 진입점에서 한 번 읽는다. 환경변수 이름은 `.env.example`에 적는다.
- 로그는 `logging`으로 남기고 `print`는 쓰지 않는다(단일 파일 도구의 결과 출력은 예외). 구조화된 필드에 배치·잡 식별자를 넣는다.

## 테스트

공통 규칙은 `testing.md`를 따른다. 여기에는 pytest에서의 형식만 적는다.

- 요구사항을 검증하는 테스트는 함수 이름을 `test_<영역>_r<번호>_<동작>`으로 하고 설명 첫머리에 `[영역-R번호]`를 적는다.
- 통합 테스트는 `tests/integration/`에 두고 `@pytest.mark.integration`을 붙인다.
- 커버리지 하한과 제외 경로는 `pyproject.toml`의 pytest·coverage 설정에 둔다.

## 의존성

- 라이브러리는 `uv add`로 추가하고 `uv.lock`을 함께 커밋한다(새 라이브러리 도입은 `CONSTRAINTS.md`의 확인 대상이다).
- 표준 라이브러리로 되는 일에 라이브러리를 들이지 않는다.

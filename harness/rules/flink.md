---
paths:
  - "jobs/**"
  - "libs/**"
  - "buildSrc/**"
---

# streaming 규칙 (Flink)

Java 공통 규칙은 `java.md`, 구조 원칙은 `code-structure.md`를 따른다. Spring은 쓰지 않는다.
Flink는 버전마다 API가 다르다. 쓰기 전에 고정한 버전의 공식 문서를 확인한다.

## 디렉터리 구조

```
streaming/
├── settings.gradle.kts
├── buildSrc/                     # convention 플러그인
├── gradle/libs.versions.toml
├── libs/                         # 둘 이상의 잡이 쓰는 것만
│   ├── serialization/            # Avro 직렬화, 스키마 레지스트리 연동
│   ├── connectors/               # Kafka·Iceberg source/sink 조립
│   └── testing/                  # 테스트용 공용 도구
└── jobs/
    └── <job-name>/               # 잡 하나 = Gradle 모듈 하나 = 배포 jar 하나
        └── src/main/java/io/tidelake/streaming/<job>/
            ├── <Job>Main.java    # 진입점: 설정 → 토폴로지 조립 → execute
            ├── <Job>Config.java  # 이 잡의 설정
            ├── <Job>Topology.java# source·연산자·sink 연결. 로직 없음
            ├── function/         # 연산자 구현(Map, Process, Aggregate 등)
            ├── model/            # 연산자 사이를 흐르는 값
            └── rule/             # Flink를 모르는 판정·변환 로직
```

- 잡끼리 서로 참조하지 않는다. 공유가 필요하면 `libs/`로 올린다.
- `libs/` 모듈은 잡을 참조하지 않는다.

## 연산자와 로직의 분리

- **판정·변환 로직은 `rule/`에 Flink를 모르는 순수 클래스로 둔다.** `function/`의 연산자는 상태와 타이머를 다루고 로직은 `rule/`에 맡긴다.
- 토폴로지 조립(`Topology`)은 실행 환경과 source·sink를 인자로 받는다. 테스트에서 가짜 source·sink로 같은 토폴로지를 돌릴 수 있어야 한다.
- 연산자 안에서 블로킹 입출력을 하지 않는다. 외부 조회가 필요하면 Async I/O나 상태에 실은 데이터로 한다.

## 직렬화

- 연산자 사이를 흐르는 타입과 상태 타입은 Flink가 효율적으로 직렬화할 수 있어야 한다(Avro 생성 타입 또는 Flink POJO 규칙을 지키는 타입). Kryo 대체 직렬화에 의존하지 않고, 실행 설정에서 일반 타입을 금지한다.
- 연산자가 가진 필드는 직렬화되어 작업 노드로 전달된다. 직렬화할 수 없는 객체(클라이언트, 연결)는 필드로 두지 않고 `open()`에서 만든다.
- 상태 타입을 바꾸면 기존 세이브포인트에서 복원되는지 확인한다.

## 상태와 시간

- **상태가 있는 연산자와 source·sink에는 모두 고정된 `uid`를 준다.** 없으면 토폴로지가 바뀔 때 세이브포인트 복원이 깨진다. `uid`는 한번 정하면 바꾸지 않는다.
- 키 상태는 끝없이 자라지 않게 한다. TTL이나 타이머로 지우는 시점을 연산자마다 정하고 주석에 근거를 적는다.
- 집계와 중복 제거는 이벤트 시간(`occurred_at`) 기준이다. 처리 시간을 쓰면 재처리 결과가 달라진다.
- 워터마크 전략, 허용 지연 시간, 지연 이벤트의 처리(별도 출력)는 잡의 설정으로 드러낸다.
- 키를 정할 때 쏠림을 확인한다. 쏠리는 키를 쓰는 연산자에는 대응 방법을 주석에 적는다.

## 정확성

- 체크포인트 간격·방식, 재시작 전략을 잡마다 명시한다.
- sink는 재시작 때 중복이 생기지 않게 한다(트랜잭션 커밋 또는 멱등 쓰기). 선택한 방식을 `Topology`에 주석으로 적는다.
- 파싱이나 검증에 실패한 메시지는 예외로 잡을 죽이지 않고 별도 출력으로 격리 토픽에 보낸다. 원본과 실패 사유를 함께 남긴다.

## 테스트

공통 규칙은 `testing.md`를 따른다.

| 대상 | 방법 |
| --- | --- |
| `rule/` | 순수 JUnit. Flink 없이 |
| 상태·타이머가 있는 연산자 | Flink 연산자 테스트 하네스로 이벤트와 워터마크를 넣어 본다 |
| 토폴로지 | 로컬 미니 클러스터에서 가짜 source·sink로 실행(`@Tag("integration")`) |
| 복구 | 체크포인트 후 재시작해 결과 건수가 같은지(`@Tag("integration")`) |

- 지연·순서 뒤바뀜·중복은 테스트 입력으로 직접 만들어 넣는다.

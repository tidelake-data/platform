---
paths:
  - "**/*.java"
  - "**/*.gradle.kts"
  - "**/gradle/libs.versions.toml"
---

# Java 공통 규칙 (streaming, backend)

구조 원칙은 `code-structure.md`를 따른다. Flink는 `flink.md`, Spring은 `spring.md`에 따로 있다.

## 빌드

- Gradle(Kotlin DSL)을 쓴다. Java 버전은 toolchain으로 고정한다.
- 의존성 버전은 `gradle/libs.versions.toml` 한 곳에 둔다. 모듈의 빌드 파일에 버전을 직접 쓰지 않는다.
- 모듈 공통 설정(컴파일 옵션, 포맷, 테스트, 커버리지)은 `buildSrc`의 convention 플러그인에 두고 모듈은 적용만 한다.
- 포맷은 Spotless(google-java-format)가 정한다. 정적 분석은 Error Prone을 쓰고 경고를 오류로 다룬다.

## 패키지

- 기본 패키지는 `io.tidelake.<레포>`다(`io.tidelake.streaming`, `io.tidelake.backend`).
- 그 아래는 기능 단위로 나눈다. `controller`, `service`, `util` 같은 계층 이름을 최상위에 두지 않는다.
- 패키지 밖에서 쓰지 않는 클래스는 `public`을 붙이지 않는다. 패키지 접근 제한이 모듈 경계다.
- 테스트는 대상과 같은 패키지에 둔다(`src/test/java` 아래 같은 경로).

## 클래스 설계

- 값은 `record`로 표현한다. 가변 필드와 setter를 두지 않는다.
- 필드는 `private final`이 기본이다. 의존 대상은 생성자로 받는다.
- 상속보다 조합을 쓴다. 구현을 공유하려고 추상 클래스를 만들지 않는다.
- `null`을 돌려주지 않는다. 없을 수 있는 값은 `Optional`로 반환한다(필드와 인자에는 `Optional`을 쓰지 않는다).
- 정적 유틸리티 클래스는 상태가 없는 순수 함수에만 쓴다. 이름은 하는 일로 짓는다(`Utils` 금지).
- 한 클래스가 300줄을 넘거나 생성자 인자가 5개를 넘으면 책임을 나눈다.

## 오류 처리

- 검사 예외는 경계(입출력 어댑터)에서 의미 있는 비검사 예외로 바꾼다. 원인을 반드시 붙인다.
- 예외를 잡고 아무것도 하지 않는 코드를 쓰지 않는다.
- 잘못된 입력 데이터는 예외가 아니라 결과 타입(정상/격리)으로 표현한다. `sealed interface`와 `record`를 쓴다.

## 시간과 난수

- `Instant.now()`, `System.currentTimeMillis()`를 핵심 로직에서 직접 부르지 않는다. `Clock`이나 값을 인자로 받는다.
- 시각은 `Instant`로 다루고 UTC로 저장한다. 시간대 변환은 표시 경계에서만 한다.

## 로그

- SLF4J를 쓴다. `System.out`을 쓰지 않는다.
- 메시지는 영어로, 값은 자리표시자(`{}`)로 넣는다. 문자열을 이어 붙이지 않는다.
- 건별 로그를 `INFO` 이상으로 남기지 않는다. 대량 처리 경로에서는 집계 지표로 대신한다.

## 테스트

공통 규칙은 `testing.md`를 따른다. 여기에는 Java에서의 형식만 적는다.

- JUnit 5와 AssertJ를 쓴다.
- 요구사항을 검증하는 테스트는 `@DisplayName("[영역-R번호] …")`으로 ID를 적는다. 메서드 이름은 동작을 영어로 쓴다.
- 컨테이너가 필요한 테스트는 Testcontainers를 쓰고 `@Tag("integration")`을 붙인다.
- 의존 방향은 ArchUnit 테스트로 강제한다(`code-structure.md`의 의존 방향).
- 커버리지 하한과 제외 경로는 JaCoCo 설정에 둔다.

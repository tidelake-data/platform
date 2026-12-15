---
paths:
  - "services/**"
  - "libs/**"
  - "buildSrc/**"
---

# backend 규칙: 서비스 내부 구조 (Spring Boot)

backend는 MSA다. 서비스 사이의 규칙과 게이트웨이는 `msa.md`에 있다. 이 파일은 서비스 하나의 내부 구조를 다룬다.
Java 공통 규칙은 `java.md`, 구조 원칙은 `code-structure.md`를 따른다.

## 디렉터리 구조

```
backend/
├── settings.gradle.kts
├── buildSrc/                         # convention 플러그인
├── gradle/libs.versions.toml
├── libs/                             # 기술 공용만. 업무 로직·도메인 모델 금지
│   ├── web/                          # 오류 응답 형식, 요청 추적
│   ├── messaging/                    # 아웃박스, 멱등 소비
│   └── testing/
└── services/
    ├── api-gateway/                  # 외부에서 들어오는 유일한 통로
    └── <service>/                    # 서비스 하나 = Gradle 모듈 = 이미지 = DB 스키마
        ├── Dockerfile
        └── src/main/
            ├── java/io/tidelake/backend/<service>/
            │   ├── <Service>Application.java
            │   ├── config/           # 이 서비스의 전역 설정
            │   └── <feature>/        # 서비스 안의 기능 단위
            │       ├── api/          # 컨트롤러, 요청·응답 DTO
            │       ├── application/  # 유스케이스. 트랜잭션 경계
            │       ├── domain/       # 모델, 규칙, 포트(인터페이스)
            │       └── infrastructure/  # 포트 구현: DB, Kafka, 다른 서비스 호출
            └── resources/db/migration/  # 이 서비스 스키마의 Flyway 파일
```

- 서비스 모듈은 다른 서비스 모듈을 Gradle 의존성으로 참조하지 않는다. `libs/`만 참조한다.
- 서비스 안에 기능이 하나뿐이면 `<feature>/` 단계를 두지 않고 계층을 바로 둔다.

## 계층과 의존 방향

```
api → application → domain ← infrastructure
```

| 계층 | 두는 것 | 두지 않는 것 |
| --- | --- | --- |
| `api` | 요청 검증, DTO 변환, 상태 코드 | 업무 규칙, 리포지토리 호출 |
| `application` | 유스케이스 흐름, 트랜잭션, 권한 확인 | HTTP·JPA·Kafka 타입 |
| `domain` | 모델, 불변식, 포트 인터페이스 | Spring·JPA 애너테이션, 프레임워크 타입 |
| `infrastructure` | JPA 엔티티·리포지토리, Kafka, HTTP 클라이언트 | 업무 규칙 |

- `domain`은 프레임워크를 모른다. JPA 엔티티는 `infrastructure`에 두고 도메인 모델과 변환한다.
- 다른 서비스 호출은 `domain`의 포트로 추상화하고 구현을 `infrastructure`에 둔다.
- 이 방향과 "서비스 간 참조 금지"는 ArchUnit 테스트로 강제한다.

## Spring 사용 규칙

- 의존성은 생성자로 주입한다. 필드 주입과 setter 주입을 쓰지 않는다.
- 설정값은 `@ConfigurationProperties` record로 묶는다. `@Value`를 흩어 쓰지 않는다.
- `@Transactional`은 `application` 계층의 공개 메서드에만 붙인다. 읽기 전용이면 `readOnly = true`로 둔다.
- 트랜잭션 안에서 외부 호출(HTTP, Kafka 전송)을 하지 않는다. 이벤트 발행 방식은 `msa.md`의 "이벤트"를 따른다.
- 컨트롤러는 엔티티나 도메인 모델을 그대로 내보내지 않는다. 응답 DTO로 바꾼다.
- 순환 의존과 `@Lazy`로 순환을 가리는 것을 금지한다.

## API

- 명세의 원본은 `contracts`의 OpenAPI(서비스당 파일 하나)다. 명세를 먼저 고치고 구현한다.
- 외부 공개 경로는 `/api/v{n}/<복수형-리소스>`, 서비스끼리만 쓰는 경로는 `/internal/v{n}/…`이다. kebab-case, JSON 필드는 camelCase다.
- 오류 응답은 `application/problem+json`(RFC 9457)으로 통일한다. 형식은 `libs/web`이 제공하고 각 서비스의 전역 예외 처리기에서 만든다.
- 입력 검증은 `api` 계층에서 Bean Validation으로 한다. 목록 조회는 반드시 페이지를 나눈다.

## 데이터 접근

- 스키마 변경은 Flyway 마이그레이션으로만 한다. 적용된 파일은 고치지 않는다. `ddl-auto`는 `validate`로 둔다.
- 연관 관계는 지연 로딩이 기본이다. N+1은 조회 전용 쿼리로 푼다.
- 대량 집계는 ClickHouse 조회 경로로 보낸다. 서비스 DB로 집계하지 않는다.

## 테스트

공통 규칙은 `testing.md`, 서비스 간 계약·장애 테스트는 `msa.md`를 따른다.

| 대상 | 방법 |
| --- | --- |
| `domain`, `application` | 순수 JUnit. Spring 없이, 포트는 직접 만든 가짜 구현으로 |
| `api` | `@WebMvcTest`로 요청·응답·오류 형식 검증 |
| `infrastructure` | Testcontainers로 실제 DB·Kafka(`@Tag("integration")`) |
| 전체 조립 | `@SpringBootTest`는 기동 확인 등 소수만 |

<!-- scripts/harness.py trace가 생성한다. 직접 고치지 않는다. -->
# 영역 색인

| 영역 | 내용 | 요구사항 수 | 테스트 없는 요구사항 | 관련 레포 |
| --- | --- | --- | --- | --- |
| [BRONZE](BRONZE.md) | 원본 적재 | 13 | - | infra, streaming, 메인 |
| [CDC](CDC.md) | 변경 데이터 수집 | 11 | - | contracts, infra, loadgen, streaming, 메인 |
| [GOLD](GOLD.md) | 지표 집계 | 16 | - | contracts, loadgen, streaming, 메인 |
| [INFRA](INFRA.md) | 플랫폼 기반 | 28 | - | infra, 메인 |
| [INGEST](INGEST.md) | 이벤트 수집 | 20 | - | contracts, infra, loadgen, streaming, 메인 |
| [OBS](OBS.md) | 관측성 | 8 | - | infra |
| [SILVER](SILVER.md) | 정제 적재 | 12 | - | streaming, 메인 |

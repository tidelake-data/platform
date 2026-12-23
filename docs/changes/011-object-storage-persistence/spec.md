---
id: 011
title: 오브젝트 스토리지의 데이터를 영구 볼륨에 둔다
status: 구현 중
repos: [infra, platform]
areas: [INFRA]
created: 2026-12-23
---

# 011 오브젝트 스토리지의 데이터를 영구 볼륨에 둔다

## 목적

SeaweedFS의 데이터가 `emptyDir`에 있어 Pod가 다시 만들어지면 버킷의 객체가 전부 사라진다. 카탈로그의 기록은 PostgreSQL의 영구 볼륨에 남으므로 기록과 파일이 어긋나 테이블이 깨진다(2026-12-23, SeaweedFS의 CPU 상한을 고친 선언이 반영되며 `lakehouse`가 0개가 됐고 잡 셋이 `Location does not exist`로 실패했다).
로컬 클러스터가 `main`을 자동으로 따라가므로(INFRA-R24) SeaweedFS의 선언을 고칠 때마다 같은 일이 생긴다.

## 요구사항 변경

| 구분 | ID | 요구사항 |
| --- | --- | --- |
| 추가 | INFRA-R27 | 오브젝트 스토리지의 데이터는 Pod가 다시 만들어져도 남는다. |

## 수용 기준

- INFRA-R27: 렌더링한 선언에서 SeaweedFS의 master, volume, filer가 데이터 경로(`/data`)를 볼륨 요청 틀(`volumeClaimTemplates`)의 볼륨에 둔다. Pod의 볼륨(`emptyDir` 등)에 있으면 실패한다.
- INFRA-R27(클러스터, 수동): 객체를 쓴 뒤 SeaweedFS의 선언을 고쳐 Pod가 다시 만들어져도 그 객체를 읽을 수 있다.
- INFRA-R1: `down.sh`로 클러스터를 지우면 이 데이터도 같이 지워진다(지금 동작 그대로).

## 범위 밖

- SeaweedFS의 복제와 백업. 로컬과 테스트 전용 저장소이고 운영은 S3를 쓴다.
- 잡 제출이 실패한 뒤 JobManager가 잡 없이 남는 문제. 변경 008에서 다룬다.

## 영향

- 떠 있는 클러스터에는 그대로 반영되지 않는다(StatefulSet의 볼륨 요청 틀은 고칠 수 없다). 클러스터를 다시 만든다.
- 노드의 디스크를 쓴다. volume은 12Gi를 요청하지만 쓴 만큼만 차지한다.

## 확인 필요

- 없음.

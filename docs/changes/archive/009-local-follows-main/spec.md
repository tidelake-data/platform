---
id: 009
title: 로컬 클러스터가 infra의 main을 따라간다
status: 완료
repos: [infra, platform]
areas: [INFRA]
created: 2026-12-23
---

# 009 로컬 클러스터가 infra의 main을 따라간다

## 목적

지금은 `up.sh`가 루트 Application을 실행 시점의 커밋에 고정한다. `infra`의 `main`에 머지해도 떠 있는 클러스터는 바뀌지 않고, `up.sh`를 다시 실행해야 반영된다(2026-12-23, 잡 이미지 `6023683`이 머지 뒤에도 반영되지 않았다).
로컬 클러스터가 기본으로 `main`을 따라가게 해서 머지만으로 반영되게 한다. Argo CD가 git을 확인하는 주기도 줄인다(지금은 차트 기본값인 120초에 흔들림 60초, 최대 180초).

## 요구사항 변경

| 구분 | ID | 요구사항 |
| --- | --- | --- |
| 추가 | INFRA-R24 | `up.sh`는 기본으로 Application 전체가 `infra`의 `main` 브랜치를 따라가게 띄운다. `REVISION`을 주면 그 커밋이나 브랜치에 고정한다. |
| 추가 | INFRA-R25 | Argo CD는 git을 30초마다 확인한다. 값은 선언에 적는다. |
| 수정 | INFRA-R2 | 띄우는 명령은 모든 구성 요소가 따라가는 대상의 최신 커밋으로 준비되면 성공으로, 제한 시간 안에 준비되지 않으면 실패로 끝난다. |

## 수용 기준

- INFRA-R24: `REVISION` 없이 루트 차트를 렌더링하면 루트와 자식 Application의 `targetRevision`이 전부 `main`이다.
- INFRA-R24: `REVISION=<커밋>`으로 렌더링하면 `targetRevision`이 전부 그 커밋이다(지금 동작).
- INFRA-R24: `REVISION` 없이 실행한 `up.sh`는 로컬 체크아웃이 아니라 원격 `main`의 `images.yaml`과 `contracts.lock`으로 이미지를 채우고 스키마를 등록한다. 로컬이 `main`보다 뒤처져 있어도 결과가 같다.
- INFRA-R24: `REVISION`에 준 커밋이 원격에 없으면 `up.sh`는 지금처럼 클러스터를 만들기 전에 실패한다. `main`을 따라갈 때는 이 검사를 하지 않는다.
- INFRA-R24: 야간 `cluster` 워크플로는 `REVISION`에 검사하는 커밋을 주어 고정으로 실행한다(브랜치의 선언을 검증해야 하기 때문이다).
- INFRA-R25: 렌더링한 `argocd-cm`의 `timeout.reconciliation`이 `30s`, `timeout.reconciliation.jitter`가 `0s`다.
- INFRA-R2: `up.sh`가 성공으로 끝났을 때 Application 전체가 `Synced`, `Healthy`이고, 동기화된 커밋이 실행 중에 확인한 원격 `main`의 커밋(고정이면 그 커밋)이다.
- INFRA-R24(클러스터, 수동 확인): 떠 있는 클러스터에서 `main`에 머지된 `images.yaml` 변경이 `up.sh` 없이 60초 안에 동기화되기 시작한다.

## 범위 밖

- `dev` 브랜치와 환경별 브랜치. 환경이 로컬 하나뿐이어서 두지 않는다.
- `streaming`이 머지될 때 `images.yaml`의 커밋을 자동으로 올리지 않는다. 지금처럼 `infra`의 PR로 올린다.
- GitHub 웹훅. 로컬 클러스터는 밖에서 닿지 않는다.
- 이미지가 Harbor에 없는 커밋으로 `images.yaml`이 머지되는 경우의 자동 복구. self-hosted 러너가 꺼져 있었다면 `up.sh`(또는 `images.sh`)를 실행해 채운다.

## 영향

- 떠 있는 클러스터는 `main`의 머지에 30초 안에 반응한다. 끝에서 끝 검증이나 복구 검증을 돌리는 동안 `infra`에 머지하면 잡이 재시작되어 결과가 흔들린다. 검증 중에는 머지하지 않는다.
- 브랜치의 선언을 로컬에서 확인하려면 push한 뒤 `REVISION=<브랜치 또는 커밋> ./scripts/up.sh`로 띄운다. 확인이 끝나면 `./scripts/up.sh`로 `main`에 되돌린다.
- 고칠 문서: ADR-0007(로컬은 push된 커밋만 읽는다는 문장), `infra`의 `CLAUDE.md`, `INFRA.md`(상한 8000바이트에 닿아 있어 줄여서 넣는다).

## 확인 필요

- 없음.

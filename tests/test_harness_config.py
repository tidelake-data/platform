"""실제 하네스 설정이 약해지지 않았는지 지키는 테스트.

기준을 바꾸려면 설정과 이 테스트를 함께 고쳐야 한다.
설정만 슬쩍 바꾸는 변경이 검사에 걸리게 하려는 것이다.
기준을 낮추는 변경은 사용자 확인과 ADR이 필요하다(.claude/rules/harness.md).
"""

import json
import re
import tomllib
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
CONFIG = tomllib.loads((ROOT / "harness" / "config.toml").read_text(encoding="utf-8"))
SETTINGS = json.loads((ROOT / ".claude/settings.json").read_text(encoding="utf-8"))

# 모든 하위 레포에 반드시 배포돼야 하는 바닥층 파일.
REQUIRED_COMMON = {
    ".claude/settings.json",
    ".claude/hooks/guard-secrets.py",
    ".claude/hooks/post-edit-format.py",
    ".claude/harness/check.py",
    "CONSTRAINTS.md",
}
# 문서 크기 상한의 천장. 상한은 이 값 이하로만 둘 수 있다.
LIMIT_CEILINGS = {
    "CLAUDE.md": ("max_lines", 80),
    "docs/STATUS.md": ("max_lines", 50),
    "docs/ROADMAP.md": ("max_bytes", 6000),
    "docs/capabilities/*.md": ("max_bytes", 8000),
    "docs/changes/*/spec.md": ("max_bytes", 8000),
    ".claude/rules/*.md": ("max_bytes", 6000),
    "harness/rules/*.md": ("max_bytes", 6000),
    "docs/trace/*.md": ("max_bytes", 12000),
}
REQUIRED_DENY = {
    "Read(**/.env)",
    "Bash(git push --force:*)",
    "Bash(git commit --no-verify:*)",
    "Bash(kubectl apply:*)",
    "Bash(terraform apply:*)",
}
MAIN_COVERAGE_MIN = 85
PYTHON_REPO_COVERAGE_MIN = 85


def test_floor_files_are_distributed_to_every_repo() -> None:
    assert set(CONFIG["sync"]["common"]) >= REQUIRED_COMMON


def test_document_limits_exist_and_are_not_raised() -> None:
    limits = {limit["glob"]: limit for limit in CONFIG["limits"]}
    for glob, (key, ceiling) in LIMIT_CEILINGS.items():
        assert glob in limits, f"상한이 사라졌다: {glob}"
        assert limits[glob][key] <= ceiling, f"상한이 올라갔다: {glob}"


def test_settings_keep_guard_hooks_and_deny_rules() -> None:
    hooks = json.dumps(SETTINGS["hooks"])
    assert "guard-secrets.py" in hooks
    assert "post-edit-format.py" in hooks
    assert set(SETTINGS["permissions"]["deny"]) >= REQUIRED_DENY


def test_main_repo_coverage_floor_is_kept() -> None:
    pyproject = tomllib.loads((ROOT / "pyproject.toml").read_text(encoding="utf-8"))
    addopts = pyproject["tool"]["pytest"]["ini_options"]["addopts"]
    floor = re.search(r"--cov-fail-under=(\d+)", addopts)
    assert floor is not None
    assert int(floor.group(1)) >= MAIN_COVERAGE_MIN
    assert "--cov-branch" in addopts


def test_every_python_repo_declares_a_coverage_floor() -> None:
    for name, repo in CONFIG["repos"].items():
        if "python" in repo.get("stacks", []):
            assert repo.get("coverage_min", 0) >= PYTHON_REPO_COVERAGE_MIN, name


def test_batch_repo_gets_spark_rules_and_its_own_floor() -> None:
    batch = CONFIG["repos"]["batch"]
    assert {"python", "spark"} <= set(batch["stacks"])
    assert batch["coverage_min"] >= 90
    spark = CONFIG["sync"]["stacks"]["spark"]
    assert any(entry.endswith("=> .claude/rules/batch.md") for entry in spark)


def test_batch_ci_installs_jdk_and_runs_every_floor_check() -> None:
    workflow = (ROOT / "harness/repos/batch/checks.yml").read_text(encoding="utf-8")
    # 통합 테스트가 로컬 Spark를 띄운다. JDK가 없으면 테스트가 돌지 못한다.
    assert "actions/setup-java@" in workflow
    assert 'java-version: "21"' in workflow
    for step in ("ruff format --check", "ruff check", "mypy", "lint-imports", "pytest"):
        assert step in workflow, f"batch CI에서 검사가 빠졌다: {step}"
    assert "continue-on-error" not in workflow


def test_ci_runs_every_floor_check() -> None:
    workflow = (ROOT / ".github/workflows/checks.yml").read_text(encoding="utf-8")
    for step in ("ruff format --check", "ruff check", "mypy", "pytest", "harness.py check"):
        assert step in workflow, f"CI에서 검사가 빠졌다: {step}"
    assert "continue-on-error" not in workflow

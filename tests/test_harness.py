"""scripts/harness.py의 동작 검증. 요구사항 ID 예시는 실제 영역과 겹치지 않게 DEMO를 쓴다."""

import datetime as dt
import importlib.util
import json
import subprocess
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
_spec = importlib.util.spec_from_file_location("harness", ROOT / "scripts" / "harness.py")
assert _spec and _spec.loader
harness = importlib.util.module_from_spec(_spec)
sys.modules["harness"] = harness
_spec.loader.exec_module(harness)

CHECK_PY = ROOT / ".claude" / "harness" / "check.py"


def write(path: Path, text: str) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8")
    return path


@pytest.fixture
def main_repo(tmp_path: Path) -> Path:
    root = tmp_path / "main"
    write(root / "CONSTRAINTS.md", "기준\n")
    write(root / "ruff.toml", "line-length = 100\n")
    write(root / ".claude/harness/check.py", CHECK_PY.read_text(encoding="utf-8"))
    (root / "repos" / "child").mkdir(parents=True)
    return root


CONFIG = {
    "repos": {"child": {"url": "", "stacks": ["python"]}},
    "sync": {
        "common": ["CONSTRAINTS.md", ".claude/harness/check.py"],
        "stacks": {"python": ["ruff.toml"]},
    },
}


# --- 설정 배포 -------------------------------------------------------------


def test_sync_copies_common_and_stack_files_and_writes_lock(main_repo: Path) -> None:
    assert harness.sync(main_repo, CONFIG, check=False) == []

    child = main_repo / "repos" / "child"
    assert (child / "CONSTRAINTS.md").read_text(encoding="utf-8") == "기준\n"
    assert (child / "ruff.toml").is_file()
    lock = json.loads((child / ".harness.lock").read_text(encoding="utf-8"))
    assert sorted(lock["files"]) == [".claude/harness/check.py", "CONSTRAINTS.md", "ruff.toml"]


def test_sync_check_reports_drift_without_writing(main_repo: Path) -> None:
    harness.sync(main_repo, CONFIG, check=False)
    write(main_repo / "CONSTRAINTS.md", "바뀐 기준\n")

    problems = harness.sync(main_repo, CONFIG, check=True)

    assert any("CONSTRAINTS.md" in p for p in problems)
    assert (main_repo / "repos" / "child" / "CONSTRAINTS.md").read_text(
        encoding="utf-8"
    ) == "기준\n"


def test_sync_skips_repo_that_is_not_cloned(main_repo: Path) -> None:
    config = {**CONFIG, "repos": {"absent": {"url": "", "stacks": []}}}
    assert harness.sync(main_repo, config, check=True) == []


def test_child_check_detects_local_edit_of_distributed_file(main_repo: Path) -> None:
    harness.sync(main_repo, CONFIG, check=False)
    child = main_repo / "repos" / "child"
    write(child / "CLAUDE.md", "# child\n")
    child_check = harness.load_module(child / ".claude/harness/check.py", "child_check")
    assert child_check.check(child) == []

    write(child / "CONSTRAINTS.md", "레포에서 몰래 낮춘 기준\n")

    assert any("CONSTRAINTS.md" in p for p in child_check.check(child))


def test_child_check_limits_claude_md_length(main_repo: Path) -> None:
    harness.sync(main_repo, CONFIG, check=False)
    child = main_repo / "repos" / "child"
    write(child / "CLAUDE.md", "줄\n" * 71)
    child_check = harness.load_module(child / ".claude/harness/check.py", "child_check")

    assert any("CLAUDE.md" in p for p in child_check.check(child))


# --- 문서 크기 상한 --------------------------------------------------------


def test_limits_flag_oversized_documents_but_not_archive(tmp_path: Path) -> None:
    write(tmp_path / "docs/STATUS.md", "줄\n" * 51)
    write(tmp_path / "docs/changes/001-a/spec.md", "가" * 3000)  # 9000바이트
    write(tmp_path / "docs/changes/archive/000-old/spec.md", "가" * 9000)
    limits = [
        {"glob": "docs/STATUS.md", "max_lines": 50},
        {"glob": "docs/changes/*/spec.md", "max_bytes": 8000},
        {"glob": "docs/changes/*/*/spec.md", "max_bytes": 8000},
    ]

    problems = harness.check_limits(tmp_path, limits)

    assert len(problems) == 2
    assert any("STATUS.md" in p and "51" in p for p in problems)
    assert any("001-a/spec.md" in p for p in problems)


def test_limits_pass_within_bounds(tmp_path: Path) -> None:
    write(tmp_path / "CLAUDE.md", "줄\n" * 80)
    assert harness.check_limits(tmp_path, [{"glob": "CLAUDE.md", "max_lines": 80}]) == []


# --- 예외 만료 -------------------------------------------------------------

EXCEPTIONS = """
[[exception]]
id = "EX-001"
scope = "streaming spec 선행"
expires = 2027-01-24

[[exception]]
id = "EX-002"
scope = "끝난 예외"
expires = 2027-01-10
closed = 2027-01-09
"""


def test_expired_open_exception_fails(tmp_path: Path) -> None:
    path = write(tmp_path / "exceptions.toml", EXCEPTIONS)

    assert harness.check_exceptions(path, today=dt.date(2027, 1, 24)) == []
    problems = harness.check_exceptions(path, today=dt.date(2027, 1, 25))

    assert len(problems) == 1
    assert "EX-001" in problems[0]


def test_exception_without_expiry_fails(tmp_path: Path) -> None:
    path = write(tmp_path / "exceptions.toml", '[[exception]]\nid = "EX-003"\nscope = "x"\n')
    assert any("EX-003" in p for p in harness.check_exceptions(path, today=dt.date(2027, 1, 1)))


# --- 추적 색인 -------------------------------------------------------------

CAPABILITY = """# DEMO

| ID | 요구사항 |
| --- | --- |
| DEMO-R1 | 첫째 요구사항 |
| DEMO-R2 | 둘째 요구사항 |
"""

TRACE_CONFIG = {
    "repos": {"child": {"url": "", "stacks": []}},
    "trace": {"exclude_dirs": ["docs", ".git"], "exclude_suffixes": [".md"]},
}


@pytest.fixture
def traced_repo(tmp_path: Path) -> Path:
    root = tmp_path / "main"
    write(root / "docs/capabilities/DEMO.md", CAPABILITY)
    write(root / "repos/child/tests/test_a.py", '"""[DEMO-R1] 검증."""\n')
    write(root / "repos/child/src/a.py", "# DEMO-R1: 근거\n")
    write(root / "repos/child/README.md", "DEMO-R2는 문서라서 세지 않는다\n")
    write(root / "e2e/tests/test_flow.py", "# DEMO-R1\n")
    return root


def cover_all(repo: Path) -> None:
    """픽스처에서 테스트가 없는 DEMO-R2에 테스트를 붙인다."""
    write(repo / "repos/child/tests/test_r2.py", "# DEMO-R2\n")


def test_requirement_without_test_fails_the_check(traced_repo: Path) -> None:
    """현재 동작 문서의 요구사항에 테스트가 하나도 없으면 검사가 실패한다."""
    problems = harness.trace(traced_repo, TRACE_CONFIG, check=False)
    assert len(problems) == 1
    assert "DEMO-R2" in problems[0]

    cover_all(traced_repo)

    assert harness.trace(traced_repo, TRACE_CONFIG, check=False) == []


def test_parse_requirements_reads_id_rows_only() -> None:
    assert harness.parse_requirements(CAPABILITY) == {
        "DEMO-R1": "첫째 요구사항",
        "DEMO-R2": "둘째 요구사항",
    }


def test_trace_index_links_requirements_to_tests_and_code(traced_repo: Path) -> None:
    index = harness.build_trace(traced_repo, TRACE_CONFIG)

    text = index["docs/trace/DEMO.md"]
    r1 = next(line for line in text.splitlines() if line.startswith("| DEMO-R1 "))
    assert "`repos/child/tests/test_a.py`" in r1
    assert "`e2e/tests/test_flow.py`" in r1
    assert "`repos/child/src/a.py`" in r1
    r2 = next(line for line in text.splitlines() if line.startswith("| DEMO-R2 "))
    assert "README" not in r2
    assert r2.count("없음") == 2


def test_trace_check_detects_stale_index(traced_repo: Path) -> None:
    cover_all(traced_repo)
    assert harness.trace(traced_repo, TRACE_CONFIG, check=True) != []
    assert harness.trace(traced_repo, TRACE_CONFIG, check=False) == []
    assert harness.trace(traced_repo, TRACE_CONFIG, check=True) == []

    write(traced_repo / "repos/child/tests/test_b.py", "# DEMO-R1\n")

    assert any("DEMO.md" in p for p in harness.trace(traced_repo, TRACE_CONFIG, check=True))


def test_trace_reports_ids_that_no_capability_defines(traced_repo: Path) -> None:
    write(traced_repo / "repos/child/tests/test_c.py", "# DEMO-R9\n")

    problems = harness.trace(traced_repo, TRACE_CONFIG, check=False)

    assert any("DEMO-R9" in p and "repos/child/tests/test_c.py" in p for p in problems)


def test_trace_removes_index_of_deleted_capability(traced_repo: Path) -> None:
    write(traced_repo / "docs/trace/GONE.md", "옛 색인\n")
    harness.trace(traced_repo, TRACE_CONFIG, check=False)
    assert not (traced_repo / "docs/trace/GONE.md").exists()


def test_sync_copies_source_to_a_different_destination(main_repo: Path) -> None:
    """스택 규칙은 메인의 .claude/rules 밖에 원본을 두고 하위 레포의 .claude/rules로 배포한다."""
    write(main_repo / "harness/rules/python.md", "규칙\n")
    config = {
        "repos": {"child": {"url": "", "stacks": ["python"]}},
        "sync": {
            "common": [],
            "stacks": {"python": ["harness/rules/python.md => .claude/rules/python.md"]},
        },
    }

    assert harness.sync(main_repo, config, check=False) == []

    child = main_repo / "repos" / "child"
    assert (child / ".claude/rules/python.md").read_text(encoding="utf-8") == "규칙\n"
    assert not (child / "harness").exists()
    lock = json.loads((child / ".harness.lock").read_text(encoding="utf-8"))
    assert list(lock["files"]) == [".claude/rules/python.md"]
    assert harness.sync(main_repo, config, check=True) == []


def test_sync_reports_missing_source(main_repo: Path) -> None:
    (main_repo / "ruff.toml").unlink()
    assert any("ruff.toml" in p for p in harness.sync(main_repo, CONFIG, check=False))


def test_trace_flags_requirement_filed_under_wrong_area(traced_repo: Path) -> None:
    write(traced_repo / "docs/capabilities/OTHER.md", "| DEMO-R3 | 남의 영역 |\n")
    assert any("OTHER.md" in p for p in harness.trace(traced_repo, TRACE_CONFIG, check=False))


def test_list_files_follows_gitignore(tmp_path: Path) -> None:
    subprocess.run(["git", "init", "-q", str(tmp_path)], check=True)  # noqa: S603, S607
    write(tmp_path / ".gitignore", "ignored/\n")
    write(tmp_path / "kept/a.py", "")
    write(tmp_path / "ignored/b.py", "")

    names = [p.as_posix() for p in harness.list_files(tmp_path)]

    assert "kept/a.py" in names
    assert "ignored/b.py" not in names


# --- 명령줄과 내려받기 -----------------------------------------------------

HARNESS_TOML = """
[repos.child]
url = ""
stacks = []

[sync]
common = ["CONSTRAINTS.md"]

[[limits]]
glob = "CLAUDE.md"
max_lines = 2
"""


@pytest.fixture
def cli_repo(tmp_path: Path) -> Path:
    write(tmp_path / "harness/config.toml", HARNESS_TOML)
    write(tmp_path / "CONSTRAINTS.md", "기준\n")
    write(tmp_path / "CLAUDE.md", "한 줄\n")
    (tmp_path / "repos" / "child").mkdir(parents=True)
    return tmp_path


def test_cli_check_passes_after_sync_and_fails_on_violation(
    cli_repo: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    root = ["--root", str(cli_repo)]
    assert harness.main([*root, "check"]) == 1
    assert harness.main([*root, "sync"]) == 0
    assert harness.main([*root, "trace"]) == 0
    assert harness.main([*root, "check"]) == 0

    write(cli_repo / "CLAUDE.md", "줄\n" * 3)

    assert harness.main([*root, "check"]) == 1
    assert "CLAUDE.md" in capsys.readouterr().err


def test_bootstrap_syncs_present_repos_and_reports_missing_remote(cli_repo: Path) -> None:
    config = harness.load_config(cli_repo)
    config["repos"]["absent"] = {"url": "", "stacks": []}

    assert harness.bootstrap(cli_repo, config, require_all=False) == []
    assert (cli_repo / "repos" / "child" / "CONSTRAINTS.md").is_file()

    problems = harness.bootstrap(cli_repo, config, require_all=True)
    assert len(problems) == 1
    assert "absent" in problems[0]


def test_bootstrap_clones_from_configured_url(cli_repo: Path, tmp_path: Path) -> None:
    origin = tmp_path / "origin"
    subprocess.run(["git", "init", "-q", str(origin)], check=True)  # noqa: S603, S607
    write(origin / "README.md", "원격\n")
    git = ["git", "-C", str(origin), "-c", "user.name=t", "-c", "user.email=t@example.com"]
    subprocess.run([*git, "add", "."], check=True)  # noqa: S603
    subprocess.run([*git, "commit", "-qm", "init"], check=True)  # noqa: S603
    config = harness.load_config(cli_repo)
    config["repos"] = {"cloned": {"url": str(origin), "stacks": []}}

    assert harness.bootstrap(cli_repo, config, require_all=True) == []
    assert (cli_repo / "repos" / "cloned" / "README.md").is_file()
    assert (cli_repo / "repos" / "cloned" / "CONSTRAINTS.md").is_file()


def test_bootstrap_clone_only_leaves_drift_for_check_to_find(cli_repo: Path) -> None:
    root = ["--root", str(cli_repo)]

    assert harness.main([*root, "bootstrap", "--clone-only"]) == 0

    assert not (cli_repo / "repos" / "child" / "CONSTRAINTS.md").exists()
    assert harness.main([*root, "sync", "--check"]) == 1


def test_trace_builds_one_page_index_of_all_areas(traced_repo: Path) -> None:
    """영역마다 제목, 요구사항 수, 테스트 없는 요구사항, 관련 레포를 한 줄로 보여 준다."""
    write(traced_repo / "docs/capabilities/DEMO.md", "# DEMO: 시연 영역\n\n" + CAPABILITY)

    index = harness.build_trace(traced_repo, TRACE_CONFIG)["docs/trace/INDEX.md"]

    row = next(line for line in index.splitlines() if line.startswith("| [DEMO]"))
    cells = [cell.strip() for cell in row.strip("|").split("|")]
    assert cells == ["[DEMO](DEMO.md)", "시연 영역", "2", "DEMO-R2", "child, 메인"]


def test_trace_index_is_kept_when_stale_files_are_removed(traced_repo: Path) -> None:
    cover_all(traced_repo)
    harness.trace(traced_repo, TRACE_CONFIG, check=False)
    assert (traced_repo / "docs/trace/INDEX.md").is_file()
    assert harness.trace(traced_repo, TRACE_CONFIG, check=True) == []


# --- 하네스가 조용히 약해지지 않게 하는 장치 -------------------------------


def test_sync_includes_repo_specific_files(main_repo: Path) -> None:
    """레포 고유의 CI 워크플로도 원본을 메인에 두고 잠근다. 레포에서 검사 단계를 지우면 드러난다."""
    write(main_repo / "harness/repos/child/checks.yml", "name: checks\n")
    config = json.loads(json.dumps(CONFIG))
    config["repos"]["child"]["files"] = [
        "harness/repos/child/checks.yml => .github/workflows/checks.yml"
    ]

    assert harness.sync(main_repo, config, check=False) == []

    child = main_repo / "repos" / "child"
    assert (child / ".github/workflows/checks.yml").read_text(encoding="utf-8") == "name: checks\n"
    lock = json.loads((child / ".harness.lock").read_text(encoding="utf-8"))
    assert ".github/workflows/checks.yml" in lock["files"]


@pytest.mark.parametrize(
    ("addopts", "ok"),
    [
        (None, False),
        ("--cov=src --cov-fail-under=80 --cov-branch", False),
        ("--cov=src --cov-fail-under=90", False),
        ("--cov=src --cov-branch --cov-fail-under=90", True),
        ("--cov=src --cov-branch --cov-fail-under=95", True),
    ],
    ids=["설정 없음", "하한을 낮춤", "분기 측정을 뺌", "하한 그대로", "하한을 올림"],
)
def test_child_check_rejects_lowered_coverage_floor(
    main_repo: Path, addopts: str | None, ok: bool
) -> None:
    """커버리지 하한은 메인의 설정이 기준이다. 레포에서 낮추거나 분기 측정을 빼면 실패한다."""
    config = json.loads(json.dumps(CONFIG))
    config["repos"]["child"]["coverage_min"] = 90
    harness.sync(main_repo, config, check=False)
    child = main_repo / "repos" / "child"
    write(child / "CLAUDE.md", "# child\n")
    if addopts is not None:
        write(child / "pyproject.toml", f'[tool.pytest.ini_options]\naddopts = "{addopts}"\n')
    child_check = harness.load_module(child / ".claude/harness/check.py", "child_check")

    problems = child_check.check(child)

    assert (problems == []) == ok
    if not ok:
        assert any("커버리지" in p for p in problems)


def commit_all(repo: Path, message: str) -> str:
    git = ["git", "-C", str(repo), "-c", "user.name=t", "-c", "user.email=t@example.com"]
    subprocess.run([*git, "add", "."], check=True)  # noqa: S603
    subprocess.run([*git, "commit", "-qm", message], check=True)  # noqa: S603
    head = subprocess.run([*git, "rev-parse", "HEAD"], check=True, capture_output=True, text=True)  # noqa: S603
    return head.stdout.strip()


def test_trace_records_the_child_commits_it_was_built_from(traced_repo: Path) -> None:
    """색인을 만들 때 본 하위 레포 커밋을 적어 둔다. CI는 같은 커밋으로 검사한다."""
    cover_all(traced_repo)
    child = traced_repo / "repos" / "child"
    sources = traced_repo / "docs/trace/SOURCES.json"

    harness.trace(traced_repo, TRACE_CONFIG, check=False)
    assert json.loads(sources.read_text(encoding="utf-8")) == {"child": None}

    subprocess.run(["git", "init", "-q", str(child)], check=True)  # noqa: S603, S607
    first = commit_all(child, "first")
    harness.trace(traced_repo, TRACE_CONFIG, check=False)
    assert json.loads(sources.read_text(encoding="utf-8")) == {"child": first}

    write(child / "README.md", "색인과 무관한 변경\n")
    commit_all(child, "second")
    assert harness.trace(traced_repo, TRACE_CONFIG, check=True) == []


def test_bootstrap_pinned_checks_out_the_recorded_commit(cli_repo: Path, tmp_path: Path) -> None:
    origin = tmp_path / "origin"
    subprocess.run(["git", "init", "-q", str(origin)], check=True)  # noqa: S603, S607
    write(origin / "a.txt", "1\n")
    first = commit_all(origin, "first")
    write(origin / "a.txt", "2\n")
    commit_all(origin, "second")
    config = harness.load_config(cli_repo)
    config["repos"] = {"cloned": {"url": str(origin), "stacks": []}}
    write(cli_repo / "docs/trace/SOURCES.json", json.dumps({"cloned": first}))

    problems = harness.bootstrap(cli_repo, config, require_all=True, clone_only=True, pinned=True)

    assert problems == []
    assert (cli_repo / "repos/cloned/a.txt").read_text(encoding="utf-8") == "1\n"

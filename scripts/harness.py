#!/usr/bin/env python3
"""메인 레포의 하네스 도구. 표준 라이브러리만 쓴다.

    python3 scripts/harness.py bootstrap   # 하위 레포를 내려받고 설정을 배포한다
    python3 scripts/harness.py sync        # 하네스 설정을 하위 레포에 배포한다
    python3 scripts/harness.py trace       # 추적 색인(docs/trace/)을 다시 만든다
    python3 scripts/harness.py check       # 아래 네 가지를 모두 검사한다

check는 배포 어긋남, 문서 크기 상한, 예외 만료, 추적 색인 최신 여부를 본다.

설정은 `harness/config.toml`에 있다.
"""

import argparse
import datetime as dt
import hashlib
import importlib.util
import json
import re
import shutil
import subprocess
import sys
import tomllib
from pathlib import Path
from types import ModuleType
from typing import Any

Config = dict[str, Any]

LOCK_NAME = ".harness.lock"
FLOOR_KEYS = ("coverage_min",)
SOURCES_PATH = "docs/trace/SOURCES.json"
REQUIREMENT_ID = re.compile(r"\b[A-Z][A-Z0-9]*-R\d+\b")
REQUIREMENT_ROW = re.compile(r"^\|\s*([A-Z][A-Z0-9]*-R\d+)\s*\|\s*(.*?)\s*\|")
TEST_DIRS = {"tests", "test", "e2e"}
TEST_NAME = re.compile(r"^test_.*\.py$|_test\.py$|Tests?\.java$|\.(test|spec)\.tsx?$")
MAX_SCAN_BYTES = 1_000_000
GENERATED_NOTE = "<!-- scripts/harness.py trace가 생성한다. 직접 고치지 않는다. -->"


def load_config(root: Path) -> Config:
    with (root / "harness" / "config.toml").open("rb") as handle:
        return tomllib.load(handle)


def repos_dir(config: Config) -> str:
    """하위 레포를 모아 두는 디렉터리 이름(메인 레포 루트 기준)."""
    return str(config.get("repos_dir", "repos"))


def repo_path(root: Path, config: Config, repo: str) -> Path:
    return root / repos_dir(config) / repo


def load_module(path: Path, name: str) -> ModuleType:
    """파일 경로로 모듈을 불러온다(하위 레포에 배포된 검사 스크립트를 실행할 때 쓴다)."""
    spec = importlib.util.spec_from_file_location(name, path)
    if spec is None or spec.loader is None:
        raise ImportError(f"모듈을 불러올 수 없다: {path}")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


# --- 설정 배포 -------------------------------------------------------------


def sync_files(config: Config, repo: str) -> dict[str, str]:
    """레포에 배포할 파일(공통 + 스택별 + 레포 고유)을 {하위 레포 안 경로: 원본 경로}로 돌려준다.

    항목이 `원본 => 대상` 형식이면 경로가 다르고, 아니면 같은 경로로 복사한다.
    """
    sync_cfg = config.get("sync", {})
    entries = list(sync_cfg.get("common", []))
    for stack in config["repos"][repo].get("stacks", []):
        entries.extend(sync_cfg.get("stacks", {}).get(stack, []))
    entries.extend(config["repos"][repo].get("files", []))
    files: dict[str, str] = {}
    for entry in entries:
        source, _, target = (part.strip() for part in entry.partition("=>"))
        files[target or source] = source
    return dict(sorted(files.items()))


def sync(root: Path, config: Config, *, check: bool) -> list[str]:
    """메인 레포의 원본을 하위 레포에 복사한다. check면 고치지 않고 어긋난 곳만 알린다."""
    problems: list[str] = []
    for repo in config.get("repos", {}):
        repo_dir = repo_path(root, config, repo)
        label = repo_dir.relative_to(root).as_posix()
        if not repo_dir.is_dir():
            continue
        hashes: dict[str, str] = {}
        for rel, source_rel in sync_files(config, repo).items():
            source = root / source_rel
            if not source.is_file():
                problems.append(f"배포할 원본이 없다: {source_rel}")
                continue
            data = source.read_bytes()
            hashes[rel] = hashlib.sha256(data).hexdigest()
            target = repo_dir / rel
            if target.is_file() and target.read_bytes() == data:
                continue
            if check:
                problems.append(
                    f"{label}/{rel}이 원본과 다르다. `scripts/harness.py sync`를 돌린다."
                )
            else:
                target.parent.mkdir(parents=True, exist_ok=True)
                shutil.copyfile(source, target)
                shutil.copymode(source, target)

        # 레포가 스스로 낮출 수 없어야 하는 기준값. 하위 레포의 check.py가 자기 설정과 비교한다.
        floors = {
            key: config["repos"][repo][key] for key in FLOOR_KEYS if key in config["repos"][repo]
        }
        lock = {"files": hashes, "floors": floors}
        lock_text = json.dumps(lock, indent=2, sort_keys=True) + "\n"
        lock_path = repo_dir / LOCK_NAME
        current = lock_path.read_text(encoding="utf-8") if lock_path.is_file() else None
        if current != lock_text:
            if check:
                problems.append(f"{label}/{LOCK_NAME}이 최신이 아니다.")
            else:
                lock_path.write_text(lock_text, encoding="utf-8")
    return problems


# --- 문서 크기 상한 --------------------------------------------------------


def check_limits(root: Path, limits: list[Config]) -> list[str]:
    problems: list[str] = []
    for limit in limits:
        for path in sorted(root.glob(limit["glob"])):
            rel = path.relative_to(root)
            if "archive" in rel.parts or not path.is_file():
                continue
            data = path.read_bytes()
            max_bytes = limit.get("max_bytes")
            if max_bytes is not None and len(data) > max_bytes:
                problems.append(
                    f"{rel}: {len(data)}바이트(상한 {max_bytes}). 내용을 줄이거나 나눈다."
                )
            max_lines = limit.get("max_lines")
            lines = len(data.decode("utf-8").splitlines())
            if max_lines is not None and lines > max_lines:
                problems.append(f"{rel}: {lines}줄(상한 {max_lines}). 내용을 줄이거나 나눈다.")
    return problems


# --- 예외 만료 -------------------------------------------------------------


def check_exceptions(path: Path, *, today: dt.date) -> list[str]:
    if not path.is_file():
        return []
    with path.open("rb") as handle:
        entries = tomllib.load(handle).get("exception", [])
    problems: list[str] = []
    for entry in entries:
        name = entry.get("id", "(id 없음)")
        expires = entry.get("expires")
        if not isinstance(expires, dt.date):
            problems.append(f"예외 {name}: 만료일(expires)이 없다.")
        elif "closed" not in entry and expires < today:
            problems.append(
                f"예외 {name}: {expires}에 만료됐다. 정리하고 closed를 적거나 기간을 다시 정한다."
            )
    return problems


# --- 추적 색인 -------------------------------------------------------------


def parse_requirements(text: str) -> dict[str, str]:
    """현재 동작 문서의 요구사항 표에서 ID와 설명을 읽는다."""
    found: dict[str, str] = {}
    for line in text.splitlines():
        match = REQUIREMENT_ROW.match(line)
        if match:
            found[match.group(1)] = match.group(2)
    return found


def list_files(repo_dir: Path) -> list[Path]:
    """레포의 파일 목록(레포 기준 상대 경로). git 레포면 무시 규칙을 따른다."""
    if (repo_dir / ".git").exists():
        result = subprocess.run(  # noqa: S603  # 고정된 git 명령이다
            ["git", "-C", str(repo_dir), "ls-files", "-co", "--exclude-standard", "-z"],  # noqa: S607
            capture_output=True,
            check=True,
        )
        names = [name for name in result.stdout.decode("utf-8").split("\0") if name]
        return sorted(Path(name) for name in names)
    return sorted(p.relative_to(repo_dir) for p in repo_dir.rglob("*") if p.is_file())


def is_test_file(rel: Path) -> bool:
    return bool(TEST_DIRS & set(rel.parts[:-1])) or bool(TEST_NAME.search(rel.name))


def scan_references(root: Path, config: Config) -> dict[str, dict[str, set[str]]]:
    """요구사항 ID가 적힌 파일을 찾아 {ID: {"tests": 경로들, "impl": 경로들}}로 돌려준다.

    경로는 모두 메인 레포 루트 기준이다. 문서와 생성물은 세지 않는다.
    """
    trace_cfg = config.get("trace", {})
    exclude_dirs = set(trace_cfg.get("exclude_dirs", []))
    exclude_suffixes = tuple(trace_cfg.get("exclude_suffixes", []))
    exclude_paths = tuple(trace_cfg.get("exclude_paths", []))
    base = repos_dir(config)
    repos = [name for name in config.get("repos", {}) if repo_path(root, config, name).is_dir()]

    references: dict[str, dict[str, set[str]]] = {}
    for prefix, repo_dir, skip in [(Path(), root, {base})] + [
        (Path(base) / name, repo_path(root, config, name), set()) for name in repos
    ]:
        for rel in list_files(repo_dir):
            if rel.parts[0] in skip or exclude_dirs & set(rel.parts):
                continue
            label = (prefix / rel).as_posix()
            if rel.name.endswith(exclude_suffixes) or label.startswith(exclude_paths):
                continue
            path = repo_dir / rel
            if not path.is_file() or path.stat().st_size > MAX_SCAN_BYTES:
                continue
            try:
                text = path.read_text(encoding="utf-8")
            except UnicodeDecodeError:
                continue
            kind = "tests" if is_test_file(rel) else "impl"
            for req_id in set(REQUIREMENT_ID.findall(text)):
                references.setdefault(req_id, {"tests": set(), "impl": set()})[kind].add(label)
    return references


def render_trace(area: str, requirements: dict[str, str], references: dict[str, Any]) -> str:
    def cell(paths: set[str]) -> str:
        return "<br>".join(f"`{p}`" for p in sorted(paths)) if paths else "없음"

    lines = [
        GENERATED_NOTE,
        f"# {area} 추적 색인",
        "",
        "| ID | 요구사항 | 테스트 | 구현 |",
        "| --- | --- | --- | --- |",
    ]
    for req_id, description in requirements.items():
        refs = references.get(req_id, {"tests": set(), "impl": set()})
        lines.append(f"| {req_id} | {description} | {cell(refs['tests'])} | {cell(refs['impl'])} |")
    return "\n".join(lines) + "\n"


def collect_requirements(root: Path) -> dict[str, dict[str, str]]:
    """기능 영역별 요구사항. 영역 이름은 현재 동작 문서의 파일 이름이다."""
    areas: dict[str, dict[str, str]] = {}
    for doc in sorted((root / "docs" / "capabilities").glob("*.md")):
        if doc.stem == "README":
            continue
        areas[doc.stem] = parse_requirements(doc.read_text(encoding="utf-8"))
    return areas


def capability_title(text: str, area: str) -> str:
    """현재 동작 문서의 제목(`# 영역: 이름`)에서 이름 부분을 돌려준다."""
    for line in text.splitlines():
        if line.startswith("# "):
            title = line[2:].strip()
            return title.split(":", 1)[1].strip() if ":" in title else title
    return area


def render_index(
    root: Path, config: Config, areas: dict[str, dict[str, str]], references: dict[str, Any]
) -> str:
    """전체 영역을 한 장으로 보는 색인. 전체 검토나 분석을 시작할 때 이 파일부터 읽는다."""
    base = repos_dir(config)
    lines = [
        GENERATED_NOTE,
        "# 영역 색인",
        "",
        "| 영역 | 내용 | 요구사항 수 | 테스트 없는 요구사항 | 관련 레포 |",
        "| --- | --- | --- | --- | --- |",
    ]
    for area, requirements in areas.items():
        doc = root / "docs" / "capabilities" / f"{area}.md"
        title = capability_title(doc.read_text(encoding="utf-8"), area)
        untested: list[str] = []
        repos: set[str] = set()
        for req_id in requirements:
            refs = references.get(req_id, {"tests": set(), "impl": set()})
            if not refs["tests"]:
                untested.append(req_id)
            for label in refs["tests"] | refs["impl"]:
                parts = Path(label).parts
                repos.add(parts[1] if parts[0] == base and len(parts) > 1 else "메인")
        lines.append(
            f"| [{area}]({area}.md) | {title} | {len(requirements)} "
            f"| {', '.join(untested) or '-'} | {', '.join(sorted(repos)) or '-'} |"
        )
    return "\n".join(lines) + "\n"


def build_trace(root: Path, config: Config) -> dict[str, str]:
    references = scan_references(root, config)
    areas = collect_requirements(root)
    generated = {
        f"docs/trace/{area}.md": render_trace(area, requirements, references)
        for area, requirements in areas.items()
    }
    generated["docs/trace/INDEX.md"] = render_index(root, config, areas, references)
    return generated


def trace(root: Path, config: Config, *, check: bool) -> list[str]:
    """추적 색인을 만든다. check면 고치지 않고 최신이 아닌 색인만 알린다."""
    problems: list[str] = []
    areas = collect_requirements(root)
    defined = {req_id for requirements in areas.values() for req_id in requirements}
    for area, requirements in areas.items():
        for req_id in requirements:
            if not req_id.startswith(f"{area}-R"):
                problems.append(
                    f"docs/capabilities/{area}.md: {req_id}의 영역 이름이 파일과 다르다."
                )
    references = scan_references(root, config)
    for area, requirements in areas.items():
        for req_id in requirements:
            if not references.get(req_id, {}).get("tests"):
                problems.append(
                    f"{req_id}: 검증하는 테스트가 없다. 테스트 이름이나 설명에 [{req_id}]를 적는다."
                    f" (docs/capabilities/{area}.md)"
                )
    for req_id, refs in sorted(references.items()):
        if req_id not in defined:
            where = ", ".join(sorted(refs["tests"] | refs["impl"]))
            problems.append(f"현재 동작 문서에 없는 요구사항 ID {req_id}: {where}")

    generated = build_trace(root, config)
    trace_dir = root / "docs" / "trace"
    existing = (
        {f"docs/trace/{p.name}" for p in trace_dir.glob("*.md")} if trace_dir.is_dir() else set()
    )
    for rel, text in generated.items():
        path = root / rel
        if path.is_file() and path.read_text(encoding="utf-8") == text:
            continue
        if check:
            problems.append(f"{rel}이 최신이 아니다. `scripts/harness.py trace`를 돌린다.")
        else:
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(text, encoding="utf-8")
    for rel in sorted(existing - set(generated)):
        if check:
            problems.append(f"{rel}에 해당하는 현재 동작 문서가 없다.")
        else:
            (root / rel).unlink()
    if not check:
        # 색인을 만들 때 본 하위 레포 커밋. CI가 같은 커밋을 내려받아 검사하므로 하위 레포의
        # 새 머지 때문에 메인 CI가 깨지지 않는다. 최신 커밋과의 어긋남은 야간 검사가 본다.
        sources = {
            repo: head_commit(repo_path(root, config, repo))
            for repo in config.get("repos", {})
            if repo_path(root, config, repo).is_dir()
        }
        (root / SOURCES_PATH).write_text(
            json.dumps(sources, indent=2, sort_keys=True) + "\n", encoding="utf-8"
        )
    return problems


def head_commit(repo_dir: Path) -> str | None:
    """레포의 현재 커밋. git 레포가 아니거나 커밋이 없으면 None이다."""
    if not (repo_dir / ".git").exists():
        return None
    result = subprocess.run(  # noqa: S603  # 고정된 git 명령이다
        ["git", "-C", str(repo_dir), "rev-parse", "--verify", "--quiet", "HEAD"],  # noqa: S607
        capture_output=True,
        text=True,
        check=False,
    )
    return result.stdout.strip() or None


# --- 레포 내려받기 ---------------------------------------------------------


def bootstrap(
    root: Path,
    config: Config,
    *,
    require_all: bool,
    clone_only: bool = False,
    pinned: bool = False,
) -> list[str]:
    """하위 레포를 내려받는다. clone_only가 아니면 하네스 배포와 git hook 설치까지 한다.

    CI는 clone_only로 내려받기만 하고, 배포 어긋남은 뒤따르는 check가 잡게 둔다.
    pinned면 추적 색인을 만들 때 기록한 커밋으로 맞춘다.
    작업 폴더의 커밋을 옮기므로 CI에서만 쓴다.
    """
    problems: list[str] = []
    for repo, meta in config.get("repos", {}).items():
        repo_dir = repo_path(root, config, repo)
        if repo_dir.is_dir():
            print(f"[bootstrap] {repo}: 이미 있다")
        elif meta.get("url"):
            print(f"[bootstrap] {repo}: {meta['url']}에서 내려받는다")
            subprocess.run(["git", "clone", meta["url"], str(repo_dir)], check=True)  # noqa: S603, S607  # 주소는 harness/config.toml에서 온다
        else:
            message = f"{repo}: harness/config.toml에 원격 주소(url)가 없어 내려받지 못했다."
            print(f"[bootstrap] {message}")
            if require_all:
                problems.append(message)
    if pinned and (root / SOURCES_PATH).is_file():
        recorded = json.loads((root / SOURCES_PATH).read_text(encoding="utf-8"))
        for repo, commit in recorded.items():
            repo_dir = repo_path(root, config, repo)
            if commit and repo_dir.is_dir():
                result = subprocess.run(  # noqa: S603  # 커밋 값은 메인 레포가 기록한 것이다
                    ["git", "-C", str(repo_dir), "checkout", "--quiet", "--detach", commit],  # noqa: S607
                    check=False,
                )
                if result.returncode != 0:
                    problems.append(
                        f"{repo}: 기록된 커밋 {commit}으로 맞추지 못했다. push됐는지 확인한다."
                    )
    if clone_only:
        return problems
    problems.extend(sync(root, config, check=False))
    if shutil.which("lefthook"):
        children = [repo_path(root, config, repo) for repo in config.get("repos", {})]
        for repo_dir in [root, *children]:
            if (repo_dir / "lefthook.yml").is_file() and (repo_dir / ".git").exists():
                subprocess.run(["lefthook", "install"], cwd=repo_dir, check=False)  # noqa: S607  # 고정된 명령이다
    return problems


# --- 명령줄 ----------------------------------------------------------------


def run_all_checks(root: Path, config: Config) -> list[str]:
    return [
        *sync(root, config, check=True),
        *check_limits(root, config.get("limits", [])),
        # 만료일은 작업자 현지 날짜 기준이다.
        *check_exceptions(root / "harness" / "exceptions.toml", today=dt.date.today()),
        *trace(root, config, check=True),
    ]


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--root", type=Path, default=Path(__file__).resolve().parents[1])
    commands = parser.add_subparsers(dest="command", required=True)
    for name in ("sync", "trace"):
        commands.add_parser(name).add_argument("--check", action="store_true")
    commands.add_parser("check")
    boot = commands.add_parser("bootstrap")
    boot.add_argument("--require-all", action="store_true")
    boot.add_argument("--clone-only", action="store_true")
    boot.add_argument("--pinned", action="store_true")
    args = parser.parse_args(argv)

    config = load_config(args.root)
    if args.command == "sync":
        problems = sync(args.root, config, check=args.check)
    elif args.command == "trace":
        problems = trace(args.root, config, check=args.check)
    elif args.command == "bootstrap":
        problems = bootstrap(
            args.root,
            config,
            require_all=args.require_all,
            clone_only=args.clone_only,
            pinned=args.pinned,
        )
    else:
        problems = run_all_checks(args.root, config)

    for problem in problems:
        print(f"[harness] {problem}", file=sys.stderr)
    if not problems:
        print(f"[harness] {args.command}: 통과")
    return 1 if problems else 0


if __name__ == "__main__":
    sys.exit(main())

"""`just secret-scan` reports a planted credential when it runs with the tracked gitleaks config."""

import os
import shutil
import subprocess
from pathlib import Path

import pytest


ROOT = Path(__file__).resolve().parents[1]
# Made up, and joined at run time so that the scan of this repository does not report this file.
FAKE_CREDENTIAL = "_".join(("ghp", "a1B2c3D4e5F6g7H8i9J0k1L2m3N4o5P6q7R8"))
PLANTED = "settings.txt"


def run(repo: Path, *command: str) -> subprocess.CompletedProcess[str]:
    env = {name: value for name, value in os.environ.items() if not name.startswith(("GIT_", "GITLEAKS_"))}
    env |= {"GIT_CONFIG_GLOBAL": os.devnull, "GIT_CONFIG_SYSTEM": os.devnull}
    return subprocess.run(command, cwd=repo, env=env, capture_output=True, text=True, check=False)  # noqa: S603


def commit(repo: Path, message: str) -> None:
    identity = ("-c", "user.name=Test", "-c", "user.email=test@example.invalid")
    for command in (("git", "add", "--all"), ("git", *identity, "commit", "--quiet", "-m", message)):
        result = run(repo, *command)
        assert result.returncode == 0, result.stderr


def secret_scan(repo: Path) -> subprocess.CompletedProcess[str]:
    """Run this repository's own recipe against the throwaway repository."""
    return run(repo, "just", "--justfile", str(ROOT / "Justfile"), "--working-directory", str(repo), "secret-scan")


@pytest.fixture
def repo(tmp_path: Path) -> Path:
    """A throwaway repository whose one commit holds the tracked gitleaks config."""
    assert run(tmp_path, "git", "init", "--quiet").returncode == 0
    shutil.copy(ROOT / ".gitleaks.toml", tmp_path)
    commit(tmp_path, "initial")
    return tmp_path


def assert_reported(result: subprocess.CompletedProcess[str]) -> None:
    output = result.stdout + result.stderr
    assert result.returncode != 0, output
    assert "leaks found: 1" in output
    assert FAKE_CREDENTIAL not in output


def test_a_clean_repository_passes_and_the_scan_says_how_many_commits_it_read(repo: Path) -> None:
    result = secret_scan(repo)
    output = result.stdout + result.stderr
    assert result.returncode == 0, output
    assert "1 commits scanned" in output


def test_a_credential_in_the_working_tree_is_reported(repo: Path) -> None:
    (repo / PLANTED).write_text(f"{FAKE_CREDENTIAL}\n")
    assert_reported(secret_scan(repo))


def test_a_credential_that_only_history_holds_is_reported(repo: Path) -> None:
    (repo / PLANTED).write_text(f"{FAKE_CREDENTIAL}\n")
    commit(repo, "add")
    (repo / PLANTED).unlink()
    commit(repo, "remove")
    assert_reported(secret_scan(repo))


@pytest.mark.parametrize("config", ["\n", 'title = "no default rules"\n'], ids=["empty", "without-defaults"])
def test_a_config_without_the_default_rules_is_blind(repo: Path, config: str) -> None:
    """Why the tracked file must extend the defaults: these configs pass the same planted credential."""
    (repo / ".gitleaks.toml").write_text(config)
    (repo / PLANTED).write_text(f"{FAKE_CREDENTIAL}\n")
    commit(repo, "add")
    assert secret_scan(repo).returncode == 0

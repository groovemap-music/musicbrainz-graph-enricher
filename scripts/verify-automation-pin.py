#!/usr/bin/env python3
"""Verify that every groovemap-music/automation pin is the release its comment names.

A caller pins automation as ``@<40 lowercase hex> # vX.Y.Z``. Nothing in that shape binds the SHA
to the tag, and GitHub resolves fork-network SHAs through the parent repository, so a pin could
name an unreleased or impostor commit behind a plausible version comment. This script reads every
pin from ``.github/workflows/*.yml`` (failing closed on anything it cannot read as a pin) and asks
the automation repository's own refs which commit each tag peels to.

    python3 -I -B scripts/verify-automation-pin.py [--require SHA] [--offline]

``--offline`` only checks the pins' shape; without it the tags are read with ``git ls-remote``.
``--require SHA`` also fails unless SHA is one of the verified pins. Standard library only, so it
runs on the macOS dev host and on a bare Linux runner.
"""

from __future__ import annotations

import argparse
import os
import re
import subprocess
import sys
from pathlib import Path


AUTOMATION_URL = "https://github.com/groovemap-music/automation.git"
ROOT = Path(__file__).resolve().parent.parent
WORKFLOWS = ROOT / ".github" / "workflows"

_SEMVER = (
    r"(?:0|[1-9][0-9]*)\.(?:0|[1-9][0-9]*)\.(?:0|[1-9][0-9]*)"
    r"(?:-[0-9A-Za-z.-]+)?(?:\+[0-9A-Za-z.-]+)?"
)
# Whitespace is matched as [ \t] only: \s would also accept CR, VT and FF, which YAML does not
# treat as a plain space.
_PIN_LINE = re.compile(
    r"^[ \t]*(?:-[ \t]+)?uses:[ \t]+groovemap-music/automation/\.github/workflows/"
    r"[A-Za-z0-9._-]+\.ya?ml@(?P<sha>[0-9a-f]{40}) # (?P<tag>v" + _SEMVER + r")[ \t]*$"
)
_NAMES_AUTOMATION = re.compile(r"groovemap-music|automation/|/automation", re.IGNORECASE)
_USES_KEY = re.compile(r"""(?:^|[^A-Za-z0-9_-])["']?uses["']?[ \t]*:""", re.IGNORECASE)
_PLAIN_USES = re.compile(r"^(?P<indent>[ \t]*)(?:(?P<dash>-[ \t]+))?uses:[ \t]+(?P<value>[^ \t#].*)$")
_BAD_VALUE_START = re.compile(r"""^["'&*!|>{\[%@`?-]""")
_ANCHOR_OR_ALIAS = re.compile(r"(?:^|[ \t:,\[{-])[&*][A-Za-z0-9_-]")
_SHA = re.compile(r"[0-9a-f]{40}")
_TAG = re.compile(r"v" + _SEMVER)


class PinError(Exception):
    """A pin that is malformed, unreadable, or not the release it names."""


def scan_workflow(text: str, name: str) -> list[tuple[str, str]]:
    """Return the ``(sha, tag)`` pins in one workflow, or raise PinError on anything unreadable."""
    if "\\" in text:
        raise PinError(f"{name}: a backslash can hide a reference from line matching; remove it")
    if "\r" in text:
        raise PinError(f"{name}: a carriage return can hide a reference from line matching; use LF")
    lines = text.split("\n")
    pins: list[tuple[str, str]] = []
    for number, line in enumerate(lines, start=1):
        where = f"{name}:{number}"
        indent = line[: len(line) - len(line.lstrip(" \t"))]
        if "\t" in indent:
            raise PinError(f"{where}: tab indentation is not valid YAML and can hide a reference")
        if re.match(r"^[ \t]*\?[ \t]", line) or "<<:" in line:
            raise PinError(f"{where}: complex keys and merge keys can hide a reference")
        pin = _PIN_LINE.match(line)
        if pin is not None:
            _reject_continuation(lines, number - 1, where)
            pins.append((pin["sha"], pin["tag"]))
            continue
        if _NAMES_AUTOMATION.search(line):
            raise PinError(
                f"{where}: a line naming groovemap-music/automation must be exactly "
                f"'uses: groovemap-music/automation/.github/workflows/<file>@<40 hex> # vX.Y.Z'"
            )
        if _USES_KEY.search(line):
            plain = _PLAIN_USES.match(line)
            if plain is None or _BAD_VALUE_START.match(plain["value"]) or plain["value"].startswith(("*", "&")):
                raise PinError(f"{where}: quoted, flow, anchored or empty uses: syntax is not allowed")
            _reject_continuation(lines, number - 1, where)
        if _ANCHOR_OR_ALIAS.search(line):
            raise PinError(f"{where}: YAML anchors and aliases can hide a reference")
    return pins


def _reject_continuation(lines: list[str], index: int, where: str) -> None:
    """A plain scalar continues on a following, more indented line; that could split a reference."""
    match = re.match(r"^([ \t]*)(-[ \t]+)?", lines[index])
    assert match is not None
    key_column = len(match[1]) + len(match[2] or "")
    for following in lines[index + 1 :]:
        stripped = following.strip(" \t")
        if not stripped or stripped.startswith("#"):
            continue
        if len(following) - len(following.lstrip(" \t")) > key_column:
            raise PinError(f"{where}: a uses: value that continues on the next line can hide a reference")
        return


def scan_workflows(directory: Path = WORKFLOWS) -> list[tuple[str, str]]:
    """Return the sorted unique pins of every ``.yml``/``.yaml`` workflow, or raise PinError."""
    pins: set[tuple[str, str]] = set()
    # GitHub loads both suffixes, so a pin in a .yaml file must be scanned and verified too.
    for path in sorted(directory.iterdir()):
        if path.suffix.lower() not in {".yml", ".yaml"} or not path.is_file():
            continue
        # Decode the raw bytes: read_text() would turn a bare CR into LF before scan_workflow sees it.
        pins.update(scan_workflow(path.read_bytes().decode("utf-8"), path.name))
    return sorted(pins)


def peeled_commit(output: str, tag: str) -> str:
    """Return the commit ``tag`` peels to from ``git ls-remote`` output, or raise PinError.

    An annotated tag lists the tag object on ``refs/tags/<tag>`` and the commit on the
    ``refs/tags/<tag>^{}`` line; a lightweight tag lists the commit directly. Anything else fails.
    """
    ref = f"refs/tags/{tag}"
    direct: str | None = None
    peeled: str | None = None
    for line in output.split("\n"):
        if not line:
            continue
        parts = line.split("\t")
        if len(parts) != 2 or not _SHA.fullmatch(parts[0]):
            raise PinError(f"unreadable ls-remote line for {tag}: {line!r}")
        sha, name = parts
        if name == ref:
            if direct is not None:
                raise PinError(f"ls-remote listed {ref} twice")
            direct = sha
        elif name == f"{ref}^{{}}":
            if peeled is not None:
                raise PinError(f"ls-remote listed {ref}^{{}} twice")
            peeled = sha
        else:
            raise PinError(f"ls-remote returned an unexpected ref for {tag}: {name!r}")
    if peeled is not None and direct is None:
        raise PinError(f"ls-remote listed a peeled line without the tag for {tag}")
    commit = peeled if peeled is not None else direct
    if commit is None:
        raise PinError(f"tag {tag} does not exist in groovemap-music/automation")
    return commit


def verify_pin(sha: str, tag: str, output: str) -> None:
    """Raise PinError unless ``sha`` is the commit that ``tag`` peels to in ``output``."""
    commit = peeled_commit(output, tag)
    if commit != sha:
        raise PinError(f"pin {sha} is not {tag}: that tag peels to {commit} in groovemap-music/automation")


def ls_remote(tag: str) -> str:
    """Read the automation repository's own ref for ``tag`` (never resolves a bare SHA)."""
    if not _TAG.fullmatch(tag):
        raise PinError(f"not a release tag: {tag!r}")
    ref = f"refs/tags/{tag}"
    env = {**os.environ, "GIT_TERMINAL_PROMPT": "0"}
    try:
        result = subprocess.run(  # noqa: S603
            ["git", "ls-remote", AUTOMATION_URL, ref, f"{ref}^{{}}"],  # noqa: S607
            capture_output=True,
            text=True,
            check=False,
            timeout=60,
            env=env,
        )
    except (OSError, subprocess.TimeoutExpired) as error:
        raise PinError(f"could not run git ls-remote for {tag}: {error}") from error
    if result.returncode != 0:
        raise PinError(f"git ls-remote failed for {tag}: {result.stderr.strip()}")
    return result.stdout


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--require", metavar="SHA", help="also fail unless SHA is one of the verified pins")
    parser.add_argument("--offline", action="store_true", help="check the pins' shape only, without the network")
    args = parser.parse_args(argv)
    try:
        pins = scan_workflows()
        if not pins:
            raise PinError("no groovemap-music/automation pin found in .github/workflows/*.yml")
        if args.require is not None and args.require not in {sha for sha, _ in pins}:
            raise PinError(f"{args.require} is not one of the pins in .github/workflows/*.yml")
        if not args.offline:
            for sha, tag in pins:
                verify_pin(sha, tag, ls_remote(tag))
                print(f"ok {sha} # {tag}")
    except PinError as error:
        print(f"ERROR automation pin: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())

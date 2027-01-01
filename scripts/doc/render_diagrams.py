"""Render the diagrams of `docs/assets/diagrams/` and check that they are current.

    python3 scripts/doc/render_diagrams.py              # check, exit 1 on findings
    python3 scripts/doc/render_diagrams.py --fix        # render what is stale
    python3 scripts/doc/render_diagrams.py --fix --all  # render every diagram

A diagram is a source and the SVG made from it, side by side with one name:

    <name>.d2    the source (D2, https://d2lang.com); every source shares `_style.d2`
    <name>.svg   what a document embeds; never edited by hand

The last line of an SVG is a stamp with two digests: one of everything the
diagram is made from (its source, the style and the icons it names) and one of
the SVG itself. The check compares digests, so it needs no D2, and a change to
the style or to an icon makes every diagram that uses it stale. A byte
comparison of two renders would fail on a new D2 version alone.

The check also requires that every icon is one that
`docs/assets/icons/icons.json` lists, with the bytes it lists.

Only the standard library is used: any Python 3.9 or later runs it.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import re
import subprocess
import sys
import tempfile
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

_REPO_ROOT = Path(__file__).resolve().parents[2]
DIAGRAMS = Path("docs/assets/diagrams")
ICONS = Path("docs/assets/icons")
REGISTER = "icons.json"
_REQUIRED = ("shows", "sha256", "source", "terms")
_RENDER_TIMEOUT_SECONDS = 120
_WORKERS = 4

_STAMP = re.compile(
    r"\n?<!-- render_diagrams source=([0-9a-f]{64}) svg=([0-9a-f]{64}) -->\n\Z")
# `...@_style` and `x: @other`, but not the @ProcessElement of a label or a comment.
_D2_IMPORT = re.compile(r"^[^#\"\n]*?(?:\.\.\.|:\s*)@([\w./-]+)", re.MULTILINE)
_D2_ICON = re.compile(r"^[^#\n]*?\bicon:\s*([^\s;{}]+)", re.MULTILINE)


class RenderError(RuntimeError):
  """D2 is missing or refused a diagram."""


def _sha256(data: bytes) -> str:
  return hashlib.sha256(data).hexdigest()


def sources(root: Path) -> list[Path]:
  """The diagram sources; a leading underscore marks a shared D2 file."""
  return sorted(
      path for path in (root / DIAGRAMS).glob("*.d2")
      if not path.name.startswith("_"))


def inputs(source: Path) -> list[Path]:
  """`source`, the D2 files it imports and the icons they name, in order."""
  found: list[Path] = []
  queue = [source.resolve()]
  while queue:
    current = queue.pop(0)
    if current in found:
      continue
    found.append(current)
    if current.suffix != ".d2" or not current.is_file():
      continue
    text = current.read_text(encoding="utf-8")
    for name in _D2_IMPORT.findall(text):
      queue.append((current.parent / name).with_suffix(".d2").resolve())
    for name in _D2_ICON.findall(text):
      queue.append((current.parent / name).resolve())
  return found


def source_digest(source: Path) -> str:
  """One digest of the names and bytes of the diagram's inputs."""
  digest = hashlib.sha256()
  for path in inputs(source):
    data = path.read_bytes()
    digest.update(f"{path.name}\0{len(data)}\0".encode())
    digest.update(data)
  return digest.hexdigest()


def stamp(svg: str, digest: str) -> str:
  """`svg` with its stamp as the last line, in place of an older one."""
  body = _STAMP.sub("", svg).rstrip("\n") + "\n"
  own = _sha256(body.encode())
  return f"{body}<!-- render_diagrams source={digest} svg={own} -->\n"


def svg_problem(source: Path) -> str | None:
  """Why the SVG beside `source` is not its current render, or None."""
  svg = source.with_suffix(".svg")
  if not svg.is_file():
    return "not rendered"
  text = svg.read_text(encoding="utf-8")
  found = _STAMP.search(text)
  if not found:
    return "the SVG has no stamp"
  body = text[:found.start()].rstrip("\n") + "\n"
  if _sha256(body.encode()) != found.group(2):
    return "the SVG was edited by hand"
  if source_digest(source) != found.group(1):
    return "the source, the style or an icon changed after the render"
  return None


def load_register(root: Path) -> dict[str, dict[str, str]]:
  path = root / ICONS / REGISTER
  if not path.is_file():
    return {}
  return json.loads(path.read_text(encoding="utf-8")).get("icons") or {}


def check_icons(root: Path, register: dict[str, dict[str, str]]) -> list[str]:
  """Findings on the icon folder itself: unlisted, changed or missing."""
  findings = []
  folder = root / ICONS
  present = {
      path.name for path in folder.glob("*") if path.suffix in (".svg", ".png")
  }
  for name in sorted(present - set(register)):
    findings.append(f"{ICONS / name}: not listed in {REGISTER}")
  for name, entry in sorted(register.items()):
    lacks = [key for key in _REQUIRED if not entry.get(key)]
    if lacks:
      findings.append(f"{ICONS / REGISTER}: {name} lacks {', '.join(lacks)}")
    if name not in present:
      findings.append(f"{ICONS / REGISTER}: {name} is listed but missing")
    elif _sha256((folder / name).read_bytes()) != entry.get("sha256"):
      findings.append(f"{ICONS / name}: its bytes are not the listed ones")
  return findings


def check_used_icons(root: Path, source: Path, digests: set[str]) -> list[str]:
  """Icons a diagram names that the register does not hold."""
  rel = source.relative_to(root)
  findings = []
  for path in inputs(source):
    if not path.is_file():
      findings.append(f"{rel}: names a missing file, {path.name}")
    elif path.suffix != ".d2" and _sha256(path.read_bytes()) not in digests:
      findings.append(f"{rel}: {path.name} is not an icon of {ICONS}")
  return findings


def check(root: Path) -> list[str]:
  """One line per problem; an empty list when every diagram is current."""
  register = load_register(root)
  findings = check_icons(root, register)
  digests = {entry.get("sha256", "") for entry in register.values()}
  names = set()
  for source in sources(root):
    rel = source.relative_to(root)
    names.add(source.stem)
    used = check_used_icons(root, source, digests)
    findings.extend(used)
    if any("missing file" in line for line in used):
      continue
    problem = svg_problem(source)
    if problem:
      findings.append(f"{rel}: {problem}")
  for svg in sorted((root / DIAGRAMS).glob("*.svg")):
    if svg.stem not in names:
      findings.append(f"{svg.relative_to(root)}: has no source beside it")
  return findings


def render(source: Path) -> None:
  """Write the stamped SVG beside `source`."""
  digest = source_digest(source)
  with tempfile.TemporaryDirectory(prefix="scio-db-diagram-") as scratch:
    out = Path(scratch) / (source.stem + ".svg")
    try:
      done = subprocess.run(["d2", str(source), str(out)],
                            capture_output=True,
                            text=True,
                            timeout=_RENDER_TIMEOUT_SECONDS,
                            check=False)
    except FileNotFoundError as error:
      raise RenderError("d2 is not installed: brew install d2") from error
    except subprocess.TimeoutExpired as error:
      raise RenderError(f"{source.name}: d2 did not end in "
                        f"{_RENDER_TIMEOUT_SECONDS} s") from error
    if done.returncode or not out.is_file():
      raise RenderError(f"{source.name}: {(done.stderr or done.stdout)[-600:]}")
    svg = out.read_text(encoding="utf-8")
  source.with_suffix(".svg").write_text(stamp(svg, digest), encoding="utf-8")


def render_all(chosen: list[Path]) -> list[str]:
  """Render `chosen` side by side; one line per diagram that failed."""

  def attempt(source: Path) -> str | None:
    try:
      render(source)
    except RenderError as error:
      return str(error)
    print(f"rendered {source.stem}.svg", flush=True)
    return None

  with ThreadPoolExecutor(_WORKERS) as pool:
    return [error for error in pool.map(attempt, chosen) if error]


def main(argv: list[str] | None = None) -> int:
  parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
  parser.add_argument(
      "--fix", action="store_true", help="render the diagrams that are stale")
  parser.add_argument(
      "--all", action="store_true", help="with --fix, render every diagram")
  parser.add_argument("--root", type=Path, default=_REPO_ROOT)
  args = parser.parse_args(argv)
  root = args.root.resolve()
  if args.fix:
    errors = render_all(
        [s for s in sources(root) if args.all or svg_problem(s)])
    for error in errors:
      print(error, file=sys.stderr)
    if errors:
      return 1
  findings = check(root)
  for finding in findings:
    print(finding)
  print(f"diagrams: {len(sources(root))} checked, {len(findings)} finding(s)")
  return 1 if findings else 0


if __name__ == "__main__":
  sys.exit(main())

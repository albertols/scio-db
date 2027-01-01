"""Check the Markdown of this repository: links, anchors and figures.

    python3 scripts/doc/check_docs.py    # exit 1 on findings

What fails:

    links     a relative link or image whose target git does not hold
    anchors   a link to a heading that its target does not have
    figures   an SVG of docs/assets/ that no document shows, or a figure
              without an alt text

Links to the web are not fetched: a check must not fail because a site is down.
Only the standard library is used: any Python 3.9 or later runs it.
"""

from __future__ import annotations

import argparse
import posixpath
import re
import subprocess
import sys
from pathlib import Path
from urllib.parse import unquote

_REPO_ROOT = Path(__file__).resolve().parents[2]
_FIGURES = ("docs/assets/diagrams/", "docs/assets/timelines/")

_FENCE = re.compile(r"^\s*(`{3,}|~{3,}).*?^\s*\1\s*$", re.MULTILINE | re.DOTALL)
_CODE_SPAN = re.compile(r"`[^`\n]*`")
_LINK = re.compile(r"(!?)\[((?:[^\[\]]|\[[^\]]*\])*)\]\(<?([^)\s>]+)>?[^)]*\)")
_HEADING = re.compile(r"^#{1,6}\s+(.*?)\s*#*\s*$", re.MULTILINE)
_ANCHOR = re.compile(r"<a\s[^>]*?\b(?:id|name)=\"([^\"]+)\"")
_SCHEME = re.compile(r"^(?:[a-z][a-z0-9+.-]*:|//)", re.IGNORECASE)


def list_files(root: Path) -> set[str]:
  """What git holds or would hold: a link to an ignored file is broken."""
  command = ["git", "-C", str(root), "ls-files", "-z", "-c", "-o"]
  listed = subprocess.run(command + ["--exclude-standard"],
                          capture_output=True,
                          text=True,
                          check=True).stdout
  return {name for name in listed.split("\0") if (root / name).is_file()}


def anchors(text: str) -> set[str]:
  """The anchors GitHub makes: one per heading, and the explicit ones."""
  found: set[str] = set()
  for heading in _HEADING.findall(_FENCE.sub("", text)):
    plain = _LINK.sub(r"\2", heading).replace("`", "").lower()
    slug = re.sub(r"[^\w\- ]", "", plain).replace(" ", "-")
    unique, n = slug, 0
    while unique in found:
      n += 1
      unique = f"{slug}-{n}"
    found.add(unique)
  return found | set(_ANCHOR.findall(text))


def check(root: Path) -> tuple[int, list[str]]:
  """The number of documents, and one line per problem."""
  files = list_files(root)
  folders = {posixpath.dirname(name) for name in files}
  folders |= {str(parent) for f in folders for parent in Path(f).parents}
  documents = sorted(name for name in files if name.endswith(".md"))
  texts = {name: (root / name).read_text(encoding="utf-8") for name in documents}
  findings, shown = [], set()
  for name, text in texts.items():
    prose = _CODE_SPAN.sub("``", _FENCE.sub("", text))
    for image, label, target in _LINK.findall(prose):
      # [![alt](image)](link): the image is inside the label of the link
      for inner in _LINK.findall(label):
        if inner[0] and not inner[1].strip():
          findings.append(f"{name}: {inner[2]} has no alt text")
      if image and not label.strip():
        findings.append(f"{name}: {target} has no alt text")
      if _SCHEME.match(target):
        continue
      path, _, anchor = unquote(target).partition("#")
      where = posixpath.normpath(
          posixpath.join(posixpath.dirname(name), path)) if path else name
      if where not in files and where not in folders:
        findings.append(f"{name}: {target} does not exist")
      elif anchor and where in texts and anchor not in anchors(texts[where]):
        findings.append(f"{name}: {target}, no heading makes that anchor")
      shown.add(where)
  for figure in sorted(files):
    if figure.startswith(_FIGURES) and figure.endswith(".svg"):
      if figure not in shown:
        findings.append(f"{figure}: no document shows it")
  return len(documents), findings


def main(argv: list[str] | None = None) -> int:
  parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
  parser.add_argument("--root", type=Path, default=_REPO_ROOT)
  documents, findings = check(parser.parse_args(argv).root.resolve())
  for finding in findings:
    print(finding)
  print(f"documents: {documents} checked, {len(findings)} finding(s)")
  return 1 if findings else 0


if __name__ == "__main__":
  sys.exit(main())

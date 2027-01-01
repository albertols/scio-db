"""Draw the timelines of `docs/assets/timelines/` from what the pipeline did.

    sbt "testOnly mediation.DuplicatesSpec"             # writes target/outcomes/<name>.json
    python3 scripts/doc/render_timelines.py             # check, exit 1 on findings
    python3 scripts/doc/render_timelines.py --fix       # redraw what is stale
    python3 scripts/doc/render_timelines.py <run>.json  # draw a local run, as <run>.svg

The JSON holds what became of each notification, and nothing about drawing:

    {"ttlSeconds": 10, "runs": [{"windowing": "...", "outcomes": [
        {"key": "tx-0-1", "timestamp": "...Z", "window": null, "outcome": "SENT"}]}]}

A lane is one State, that is one idempotent_key in one window. The marks are
the recorded outcomes. The bars are derived: a State lives from its request, or
its initial load, until its TTL or its window is over.

Only the standard library is used: any Python 3.9 or later runs it.
"""

from __future__ import annotations

import argparse
import json
import sys
from dataclasses import dataclass, field
from datetime import datetime
from decimal import ROUND_HALF_UP, Decimal
from pathlib import Path
from xml.sax.saxutils import escape

_REPO_ROOT = Path(__file__).resolve().parents[2]
TIMELINES = Path("docs/assets/timelines")
OUTCOMES = Path("target/outcomes")
_RUN_THE_SPEC = 'run sbt "testOnly mediation.DuplicatesSpec" first'

# A local run can be long: a figure that nobody can read is of no use.
_LOCAL_SECONDS = 60
_LOCAL_KEYS = 6
_LOCAL_TICK = 5

_WIDTH = 900
_PLOT_LEFT = 206
_PLOT_RIGHT = 764
_REQUESTS_X = 822
_PANEL_TOP = 72
_PANEL_GAP = 10
_LANE_HEIGHT = 42
_RADIUS = 11.0
_MAX_GUIDES = 5

_INK = "#1f2937"
_SECONDARY_INK = "#475569"
_HAIRLINE = "#e2e8f0"
_WHITE = "#ffffff"
# The colours of docs/assets/diagrams/_style.d2: orange is Beam, purple is HTTP.
_BEAM = "#eb6834"
_BEAM_FILL = "#fdeee6"
_HTTP = "#7a3fd1"
_WINDOW = "#94a3b8"
_FAILURE = "#dc3c3d"

_REQUESTS = ("SENT", "KO")
_CREATES_STATE = _REQUESTS + ("LOADED",)


@dataclass(frozen=True)
class Figure:
  """The words and the axis of a timeline of the docs."""
  title: str
  seconds: int
  tick: int
  runs: tuple[str, ...] = ()  # one title per run; without them, a panel per key
  notes: dict[str, str] = field(default_factory=dict)


FIGURES = {
    "state-and-ttl":
        Figure("Three notifications take turns, one per second. "
               "The TTL is {ttl} seconds",
               seconds=24,
               tick=4,
               notes={"tx-2-3": "its first request fails"}),
    "windows-and-state":
        Figure("The same notification arrives at seconds 7, 8 and 12",
               seconds=20,
               tick=5,
               runs=("GlobalWindow", "Fixed windows of 10 s",
                     "Sliding windows of 10 s, every 5 s")),
    "state-and-timer":
        Figure("Each key has its own State and Timer. The TTL is {ttl} seconds",
               seconds=240,
               tick=40,
               notes={"tx-3-3": "comes as an initial load"}),
}


@dataclass(frozen=True)
class Event:
  key: str
  second: float
  window: tuple[float, float] | None
  outcome: str


@dataclass(frozen=True)
class Lane:
  label: str
  window: tuple[float, float] | None
  events: list[Event]
  note: str = ""

  def states(self, ttl: int) -> list[tuple[float, float]]:
    end = self.window[1] if self.window else float("inf")
    return [(e.second, min(e.second + ttl, end))
            for e in self.events
            if e.outcome in _CREATES_STATE]

  def timers(self, ttl: int, seconds: int) -> list[float]:
    end = self.window[1] if self.window else float("inf")
    return [
        until for _, until in self.states(ttl) if until < end and until <= seconds
    ]


@dataclass(frozen=True)
class Panel:
  """Lanes whose HTTP requests are added up."""
  title: str
  lanes: list[Lane]

  @property
  def height(self) -> int:
    return (32 if self.title else 8) + len(self.lanes) * _LANE_HEIGHT + 6


def _millis(instant: str) -> int:
  parsed = datetime.fromisoformat(instant.replace("Z", "+00:00"))
  return round(parsed.timestamp() * 1000)


def read_runs(data: dict) -> list[tuple[str, list[Event]]]:
  """The events of each run, in seconds since the first window or event."""
  outcomes = [o for run in data["runs"] for o in run["outcomes"]]
  if not outcomes:
    return []
  start = min(
      _millis(moment) for o in outcomes for moment in
      [o["timestamp"]] + ([o["window"]["start"]] if o["window"] else []))

  def second(instant: str) -> float:
    return (_millis(instant) - start) / 1000

  def event(o: dict) -> Event:
    window = o["window"]
    span = (second(window["start"]), second(window["end"])) if window else None
    return Event(o["key"], second(o["timestamp"]), span, o["outcome"])

  return [(run["windowing"], [event(o) for o in run["outcomes"]])
          for run in data["runs"]]


def _window_label(window: tuple[float, float] | None) -> str:
  return f"[{int(window[0])}s, {int(window[1])}s)" if window else "no end"


def lanes(events: list[Event], by_window: bool, notes: dict[str, str]) -> list[Lane]:
  """One lane per idempotent_key and window."""
  found: dict[tuple, list[Event]] = {}
  for e in events:
    found.setdefault((e.key, e.window or ()), []).append(e)
  return [
      Lane(_window_label(window or None) if by_window else key, window or None,
           sorted(group, key=lambda e: e.second), notes.get(key, ""))
      for (key, window), group in sorted(found.items())
  ]


def _decimal(value: float, places: str = "0.1") -> str:
  return str(Decimal(repr(float(value))).quantize(Decimal(places), ROUND_HALF_UP))


def _seconds_label(second: float) -> str:
  return f"{int(second) if second == int(second) else _decimal(second)} s"


class Canvas:
  """The few shapes that a timeline is made of."""

  def __init__(self, title: str, height: int):
    self._title = title
    self._height = height
    self._out: list[str] = []

  def _element(self, name: str, **attributes: object) -> None:
    written = " ".join(
        f'{key.replace("_", "-")}='
        f'"{_decimal(value) if isinstance(value, float) else value}"'
        for key, value in attributes.items())
    self._out.append(f"<{name} {written}/>\n")

  def text(self, x: float, y: float, value: str, size: int = 14,
           color: str = _INK, bold: bool = False, anchor: str = "start") -> None:
    self._out.append(
        f'<text x="{_decimal(x)}" y="{_decimal(y)}" font-size="{size}" '
        f'font-weight="{700 if bold else 400}" fill="{color}" '
        f'text-anchor="{anchor}">{escape(value)}</text>\n')

  def line(self, x1: float, y1: float, x2: float, y2: float, color: str) -> None:
    self._element("line", x1=float(x1), y1=float(y1), x2=float(x2),
                  y2=float(y2), stroke=color, stroke_width=1)

  def box(self, x: float, y: float, width: float, height: float, radius: int,
          fill: str, color: str, stroke: float) -> None:
    self._element("rect", x=float(x), y=float(y), width=float(width),
                  height=float(height), rx=radius, fill=fill, stroke=color,
                  stroke_width=float(stroke))

  def bar(self, start: float, end: float, middle: float, thickness: int,
          fill: str, color: str) -> None:
    """What goes on after the axis is clipped, with no border there."""
    self.box(start, middle - thickness / 2, min(end, _PLOT_RIGHT + 50) - start,
             thickness, 5, fill, color, 1.5)

  def open_clip(self) -> None:
    self._out.append('<g clip-path="url(#plot)">\n')

  def close_clip(self) -> None:
    self._out.append("</g>\n")

  def _disc(self, x: float, y: float, radius: float, fill: str,
            color: str) -> None:
    self._element("circle", cx=float(x), cy=float(y), r=float(radius),
                  fill=fill, stroke=color, stroke_width=2)

  def _icon(self, x: float, y: float, size: int, path: str, color: str) -> None:
    """Drawn on a grid of 24 x 24, with its centre in (x, y)."""
    scale = size / 24
    corner = f"{_decimal(x - size / 2)} {_decimal(y - size / 2)}"
    self._element("path",
                  transform=f"translate({corner}) scale({_decimal(scale, '0.001')})",
                  d=path, fill="none", stroke=color, stroke_width=2 / scale,
                  stroke_linecap="round", stroke_linejoin="round")

  def clock(self, x: float, y: float) -> None:
    self._disc(x, y, 8, _WHITE, _BEAM)
    self._icon(x, y, 16, "M12 5v7l4 3", _BEAM)

  def mark(self, x: float, y: float, outcome: str) -> None:
    if outcome == "SENT":  # a paper plane
      self._disc(x, y, _RADIUS, _HTTP, _WHITE)
      self._icon(x - 0.5, y + 0.5, 12, "M14 21 21 3 3 10l8 3zM21 3 11 13", _WHITE)
    elif outcome == "LOADED":  # an arrow into the State
      self._disc(x, y, _RADIUS, _BEAM, _WHITE)
      self._icon(x, y, 12, "M12 3v18M4 13l8 8 8-8", _WHITE)
    elif outcome == "DUPLICATE":
      self._disc(x, y, _RADIUS - 1, _WHITE, _SECONDARY_INK)
      self._icon(x, y, 14, "M2 22 22 2", _SECONDARY_INK)
    elif outcome == "KO":
      self._disc(x, y, _RADIUS, _FAILURE, _WHITE)
      self._icon(x, y, 12, "M4 4l16 16M20 4 4 20", _WHITE)
    else:
      raise ValueError(f"no mark for the outcome {outcome}")

  def svg(self) -> str:
    head = (
        f'<svg xmlns="http://www.w3.org/2000/svg" width="{_WIDTH}" '
        f'height="{self._height}" viewBox="0 0 {_WIDTH} {self._height}" role="img"\n'
        "  font-family=\"system-ui, -apple-system, 'Segoe UI', Roboto, "
        'sans-serif">\n'
        f"<title>{escape(self._title)}</title>\n"
        f'<clipPath id="plot"><rect x="{_PLOT_LEFT - 20}" y="0" '
        f'width="{_PLOT_RIGHT - _PLOT_LEFT + 20}" height="{self._height}"/>'
        "</clipPath>\n"
        f'<rect width="{_WIDTH}" height="{self._height}" fill="{_WHITE}"/>\n')
    return head + "".join(self._out) + "</svg>\n"


def draw(title: str, panels: list[Panel], ttl: int, seconds: int,
         tick: int) -> str:

  def x(second: float) -> float:
    return _PLOT_LEFT + second * (_PLOT_RIGHT - _PLOT_LEFT) / seconds

  every_lane = [lane for panel in panels for lane in panel.lanes]
  axis_y = _PANEL_TOP + sum(p.height + _PANEL_GAP for p in panels) + 4
  ticks = range(0, seconds + 1, tick)
  # A line per moment helps to compare the panels, while there are only a few.
  moments = sorted({e.second for lane in every_lane for e in lane.events})
  guides = moments if len(moments) <= _MAX_GUIDES else []

  canvas = Canvas(title, axis_y + 82)
  canvas.text(24, 32, title, size=17, bold=True)
  canvas.text(_REQUESTS_X, 60, "HTTP requests", 13, _SECONDARY_INK, anchor="middle")
  for second in guides:
    canvas.text(x(second), 60, _seconds_label(second), 13, _SECONDARY_INK,
                anchor="middle")

  top = _PANEL_TOP
  for panel in panels:
    bottom = top + panel.height
    canvas.box(16, top, _WIDTH - 32, panel.height, 8, "#fbfcfd", _HAIRLINE, 1)
    for second in ticks:
      canvas.line(x(second), top + 1, x(second), bottom - 1, _HAIRLINE)
    for second in guides:
      canvas.line(x(second), top + 1, x(second), bottom - 1, _WINDOW)
    if panel.title:
      canvas.text(28, top + 23, panel.title, bold=True)
    requests = sum(
        e.outcome in _REQUESTS for lane in panel.lanes for e in lane.events)
    canvas.text(_REQUESTS_X, (top + bottom) / 2 + 8, str(requests), 24,
                bold=True, anchor="middle")

    for i, lane in enumerate(panel.lanes):
      middle = bottom - 6 - (len(panel.lanes) - i - 0.5) * _LANE_HEIGHT
      canvas.text(28, middle - 2 if lane.note else middle + 5, lane.label)
      if lane.note:
        canvas.text(28, middle + 15, lane.note, 12, _SECONDARY_INK)
      canvas.open_clip()
      if lane.window:
        canvas.bar(x(lane.window[0]), x(lane.window[1]), middle, 34, _WHITE,
                   _WINDOW)
      for start, until in lane.states(ttl):
        canvas.bar(x(start), x(until), middle, 22, _BEAM_FILL, _BEAM)
      canvas.close_clip()
      for until in lane.timers(ttl, seconds):
        canvas.clock(x(until), middle)
      for e in lane.events:
        if e.second <= seconds:
          canvas.mark(x(e.second), middle, e.outcome)
    top = bottom + _PANEL_GAP

  canvas.line(_PLOT_LEFT, axis_y, _PLOT_RIGHT, axis_y, _WINDOW)
  for second in ticks:
    canvas.line(x(second), axis_y, x(second), axis_y + 5, _WINDOW)
    canvas.text(x(second), axis_y + 20, _seconds_label(second), 13,
                _SECONDARY_INK, anchor="middle")
  _legend(canvas, every_lane, ttl, seconds, axis_y + 54)
  return canvas.svg()


def _legend(canvas: Canvas, every_lane: list[Lane], ttl: int, seconds: int,
            y: int) -> None:
  outcomes = {e.outcome for lane in every_lane for e in lane.events}

  def mark(outcome: str):
    return lambda at: canvas.mark(at, y, outcome)

  def swatch(fill: str, color: str):
    return lambda at: canvas.bar(at - _RADIUS, at + _RADIUS, y, 16, fill, color)

  entries = [
      ("SENT" in outcomes, "SENT: a request", mark("SENT")),
      ("KO" in outcomes, "KO: it failed", mark("KO")),
      ("LOADED" in outcomes, "LOADED: no request", mark("LOADED")),
      ("DUPLICATE" in outcomes, "DUPLICATE: no request", mark("DUPLICATE")),
      (True, "key in the State", swatch(_BEAM_FILL, _BEAM)),
      (any(lane.timers(ttl, seconds) for lane in every_lane),
       "Timer: State cleared", lambda at: canvas.clock(at, y)),
      (any(lane.window for lane in every_lane), "window",
       swatch(_WHITE, _WINDOW)),
  ]
  shown = [(label, symbol) for used, label, symbol in entries if used]
  # A text cannot be measured from here: 7 pixels per character are enough.
  widths = [42 + len(label) * 7 for label, _ in shown]
  left = (_WIDTH - sum(widths)) / 2 + 7
  for (label, symbol), width in zip(shown, widths):
    symbol(left + _RADIUS)
    canvas.text(left + 28, y + 5, label, 13, _SECONDARY_INK)
    left += width


def draw_figure(figure: Figure, data: dict) -> str:
  """A timeline of the docs."""
  runs = read_runs(data)
  if len(runs) != max(1, len(figure.runs)):
    raise ValueError(f"{len(runs)} run(s), not {max(1, len(figure.runs))}")
  if figure.runs:
    panels = [
        Panel(title, lanes(events, True, figure.notes))
        for title, (_, events) in zip(figure.runs, runs)
    ]
  else:
    panels = [Panel("", [lane]) for lane in lanes(runs[0][1], False, figure.notes)]
  ttl = data["ttlSeconds"]
  return draw(figure.title.format(ttl=ttl), panels, ttl, figure.seconds,
              figure.tick)


def draw_local(data: dict) -> str:
  """The first minute of the first keys of a local run."""
  runs = read_runs(data)
  if not runs:
    raise ValueError("nothing was recorded")
  windowing, events = runs[0]
  events = [e for e in events if e.second <= _LOCAL_SECONDS]
  last = int(max(e.second for e in events)) + 1
  seconds = min(-(-last // _LOCAL_TICK) * _LOCAL_TICK, _LOCAL_SECONDS)
  panels = []
  for key in sorted({e.key for e in events})[:_LOCAL_KEYS]:
    own = [e for e in events if e.key == key]
    windowed = any(e.window for e in own)
    panels.append(Panel(key if windowed else "", lanes(own, windowed, {})))
  ttl = data["ttlSeconds"]
  return draw(f"window={windowing}, ttl={ttl} seconds", panels, ttl, seconds,
              _LOCAL_TICK)


def check(root: Path, fix: bool) -> list[str]:
  """One line per timeline of the docs that is not what the pipeline did."""
  findings = []
  for name, figure in FIGURES.items():
    source = root / OUTCOMES / f"{name}.json"
    shown = root / TIMELINES / f"{name}.svg"
    if not source.is_file():
      findings.append(f"{OUTCOMES / source.name}: missing, {_RUN_THE_SPEC}")
      continue
    svg = draw_figure(figure, json.loads(source.read_text(encoding="utf-8")))
    if shown.is_file() and shown.read_text(encoding="utf-8") == svg:
      continue
    if fix:
      shown.write_text(svg, encoding="utf-8")
      print(f"drew {shown.relative_to(root)}: look at it")
    else:
      findings.append(f"{shown.relative_to(root)}: not what the pipeline did")
  return findings


def main(argv: list[str] | None = None) -> int:
  parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
  parser.add_argument("run", type=Path, nargs="?",
                      help="the outcomes of a local run: draws them beside it")
  parser.add_argument("--fix", action="store_true",
                      help="redraw the timelines of the docs that are stale")
  parser.add_argument("--root", type=Path, default=_REPO_ROOT)
  args = parser.parse_args(argv)
  if args.run:
    svg = args.run.with_suffix(".svg")
    svg.write_text(draw_local(json.loads(args.run.read_text(encoding="utf-8"))),
                   encoding="utf-8")
    print(f"drew {svg}")
    return 0
  findings = check(args.root.resolve(), args.fix)
  for finding in findings:
    print(finding)
  print(f"timelines: {len(FIGURES)} checked, {len(findings)} finding(s)")
  return 1 if findings else 0


if __name__ == "__main__":
  sys.exit(main())

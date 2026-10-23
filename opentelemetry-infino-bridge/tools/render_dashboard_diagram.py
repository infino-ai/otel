"""Render the bridge's data-plane diagram into the Grafana dashboard template.

Reads ``docs/otel-bridge-diagram.dot`` (graphviz DOT), renders it to SVG with
graphviz's ``dot``, and injects the SVG as a full-width text panel inside the
dashboard's "Message flow" section — directly below the section row — giving
dashboard users an at-a-glance picture of the data plane:

    Application metrics -> OTel Collector -> NATS JetStream
                         -> Infino-OTel Daemon -> Infino Cloud

Idempotent: re-running removes the old diagram panel (closing the gap it
left), then re-inserts it below the target row and shifts the panels below
down — so the panel always sits in the same place at the same size.

Also writes the raw SVG next to the DOT source
(``docs/otel-bridge-diagram.svg``) so ``README.md`` can embed the same
picture with an image reference — one ``dot`` run keeps the README, the
dashboard, and the DOT source in sync.

Requires graphviz at build time (``apt install graphviz`` or ``brew install
graphviz``); the committed template carries the rendered SVG, so dashboard
users need nothing.

Usage:
    python3 tools/render_dashboard_diagram.py [--dot FILE] [--dashboard FILE]
        [--panel-id ID] [--height N] [--after-row-id ID] [--max-width-px PX]
        [--render-cmd CMD]
"""
from __future__ import annotations

import argparse
import base64
import json
import re
import subprocess
import sys
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_DOT = REPO_ROOT / "docs" / "otel-bridge-diagram.dot"
DEFAULT_DASHBOARD = REPO_ROOT / "grafana" / "otel-infino-bridge.json"


def render_svg(dot_file: Path, render_cmd: str) -> str:
    """Run graphviz and return its raw SVG output."""
    try:
        result = subprocess.run(
            render_cmd.split(), input=dot_file.read_text(encoding="utf-8"),
            capture_output=True, text=True, check=True,
        )
    except FileNotFoundError:
        sys.exit(
            f"graphviz's '{render_cmd.split()[0]}' is not installed — "
            "this script needs it at build time (apt install graphviz / "
            "brew install graphviz)."
        )
    except subprocess.CalledProcessError as e:
        sys.exit(f"{render_cmd} failed:\n{e.stderr}")
    return result.stdout


def responsive_svg(svg: str, max_width_px: int) -> str:
    """Wrap raw graphviz SVG in an <img> with a base64 data URI.

    Inline <svg> markup does not survive the text panel's HTML sanitizer
    (svg/path/g/text are not on its tag allowlist and get escaped into
    literal text), but <img> is allowed — and a data URI keeps the dashboard
    free of external URL dependencies.

    The image is capped at ``max_width_px`` and never upscales beyond its
    intrinsic size, so it neither fills the width on large monitors nor
    overflows the fixed-height text panel (no scrollbar).
    """
    # Prolog, DOCTYPE and graphviz comments are noise inside an HTML <img>.
    svg = re.sub(r"<\?xml[^>]*\?>\s*", "", svg)
    svg = re.sub(r"<!DOCTYPE[^>]*>\s*", "", svg)
    svg = re.sub(r"<!--.*?-->\s*", "", svg, flags=re.S)
    # Swap the fixed pt dimensions for a percentage width capped at the
    # diagram's intrinsic size in px (pt ≈ px × 96/72); the viewBox carries
    # the aspect ratio and max-height clamps to the panel's height.
    tag = re.search(r"<svg[^>]*>", svg)
    if not tag or "viewBox" not in svg:
        sys.exit("graphviz output has no usable <svg viewBox>; cannot scale")
    w_pt = re.search(r'width="([\d.]+)pt"', tag.group(0))
    max_px = round(float(w_pt.group(1)) * 96 / 72) if w_pt else max_width_px
    max_px = min(max_px, max_width_px)
    clean = re.sub(r"\swidth=\"[^\"]*\"", "", tag.group(0))
    clean = re.sub(r"\sheight=\"[^\"]*\"", "", clean)
    clean = clean.replace(
        "<svg", '<svg width="100%" preserveAspectRatio="xMidYMid meet"', 1
    )
    svg = svg.replace(tag.group(0), clean, 1).lstrip()
    b64 = base64.b64encode(svg.encode("utf-8")).decode("ascii")
    return (
        f'<img src="data:image/svg+xml;base64,{b64}" '
        'alt="OpenTelemetry to Infino Bridge data plane" '
        f'style="width:100%;max-width:{max_px}px;max-height:100%;'
        'display:block;margin:0 auto" />'
    )


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--dot", type=Path, default=DEFAULT_DOT)
    ap.add_argument("--dashboard", type=Path, default=DEFAULT_DASHBOARD)
    ap.add_argument("--panel-id", type=int, default=60)
    ap.add_argument("--height", type=int, default=2,
                    help="panel height in grid units (1 unit ≈ 30 px)")
    ap.add_argument("--after-row-id", type=int, default=10,
                    help="insert the diagram directly below this row id "
                    "(10 = the 'Message flow' row)")
    ap.add_argument("--max-width-px", type=int, default=1024,
                    help="cap the rendered diagram width")
    ap.add_argument("--render-cmd", default="dot -Tsvg",
                    help="graphviz command to pipe the DOT through")
    ap.add_argument("--out-svg", type=Path,
                    default=REPO_ROOT / "docs" / "otel-bridge-diagram.svg",
                    help="standalone SVG for README.md embedding")
    args = ap.parse_args()

    raw_svg = render_svg(args.dot, args.render_cmd)
    args.out_svg.parent.mkdir(parents=True, exist_ok=True)
    args.out_svg.write_text(raw_svg, encoding="utf-8")
    print(f"wrote {args.out_svg}")

    with args.dashboard.open(encoding="utf-8") as f:
        dashboard = json.load(f)

    panels = dashboard["panels"]

    # Remove any previous diagram panel and close the gap it left.
    old_idx = next(
        (i for i, p in enumerate(panels) if p.get("id") == args.panel_id), None)
    if old_idx is not None:
        old = panels.pop(old_idx)
        old_y, old_h = old["gridPos"]["y"], old["gridPos"]["h"]
        for p in panels:
            if p["gridPos"]["y"] >= old_y:
                p["gridPos"]["y"] -= old_h
        print(f"removed previous diagram panel at y={old_y} (h={old_h})")

    # Insert directly below the anchor row, shifting the panels below down
    # by just enough for the diagram to fit between the row and them.
    anchor_idx = next(
        (i for i, p in enumerate(panels) if p.get("id") == args.after_row_id),
        None)
    if anchor_idx is None:
        sys.exit(f"anchor row id {args.after_row_id} not found")
    anchor = panels[anchor_idx]
    y_after = anchor["gridPos"]["y"] + anchor["gridPos"]["h"]

    first_below = min(
        (p["gridPos"]["y"] for p in panels
         if p["gridPos"]["y"] >= y_after and p is not anchor),
        default=y_after,
    )
    shift = max(0, y_after + args.height - first_below)
    for p in panels:
        if p["gridPos"]["y"] >= y_after and p is not anchor:
            p["gridPos"]["y"] += shift

    panel = {
        "id": args.panel_id,
        "title": "",
        "type": "text",
        "gridPos": {"h": args.height, "w": 24, "x": 0, "y": y_after},
        "options": {
            "mode": "html",
            "content": responsive_svg(raw_svg, args.max_width_px),
        },
    }
    panels.insert(anchor_idx + 1, panel)
    print(f"inserted diagram panel {args.panel_id} at y={y_after} "
          f"(below row {args.after_row_id}); shifted {shift} units")

    with args.dashboard.open("w", encoding="utf-8") as f:
        json.dump(dashboard, f, indent=2, ensure_ascii=False)
        f.write("\n")


if __name__ == "__main__":
    main()

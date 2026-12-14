"""Render docs/demo/dataflow.html to frames, then to docs/demo/dataflow.gif.

uv run --with playwright python docs/demo/src/render_dataflow.py <frames dir>
"""

import pathlib
import subprocess
import sys

from playwright.sync_api import sync_playwright

DEMO = pathlib.Path(__file__).resolve().parents[1]
MOVE = [0.2, 0.4, 0.6, 0.8, 1.0]  # token positions while it moves, 0.08 s each
HOLD_S = 2.6

frames = pathlib.Path(sys.argv[1])
frames.mkdir(parents=True, exist_ok=True)
lines = []
with sync_playwright() as p:
    b = p.chromium.launch(executable_path="/usr/bin/google-chrome", args=["--no-sandbox"])
    pg = b.new_page(viewport={"width": 1200, "height": 680})
    errs = []
    pg.on("console", lambda m: errs.append(m.text) if m.type == "error" else None)
    pg.on("pageerror", lambda e: errs.append(str(e)))
    pg.goto(f"file://{DEMO}/dataflow.html?step=0&t=1")
    pg.evaluate("document.fonts.ready")
    steps = pg.evaluate("window.STEPS")
    for i in range(steps):
        for k, t in enumerate(MOVE):
            pg.evaluate(f"render({i}, {t})")
            pg.wait_for_timeout(60)
            f = frames / f"s{i:02d}-{k}.png"
            pg.locator("#stage").screenshot(path=str(f))
            lines += [f"file '{f}'", f"duration {HOLD_S if t == 1.0 else 0.08}"]
    b.close()
lines.append(lines[-2])  # concat demuxer: repeat the last file so its duration counts
(frames / "list.txt").write_text("\n".join(lines) + "\n")
print("console_errors=", errs)
subprocess.run(
    [
        "ffmpeg",
        "-y",
        "-loglevel",
        "error",
        "-f",
        "concat",
        "-safe",
        "0",
        "-i",
        str(frames / "list.txt"),
        "-vf",
        "split[a][b];[a]palettegen=max_colors=96:stats_mode=full[p];[b][p]paletteuse=dither=none",
        "-fps_mode",
        "vfr",
        "-loop",
        "0",
        str(DEMO / "dataflow.gif"),
    ],
    check=True,
)

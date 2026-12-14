# ruff: noqa: E501  (embedded HTML template lines)
"""Replay the captured run in docs/demo/transcript.md as a terminal GIF (docs/demo/demo.gif). Nothing is re-run.

uv run --no-project --with playwright==1.65.2 python docs/demo/src/render_terminal.py <frames dir>
"""

import base64
import html
import pathlib
import re
import subprocess
import sys

from playwright.sync_api import sync_playwright

DEMO = pathlib.Path(__file__).resolve().parents[1]
FONTS = DEMO / "src/fonts"
ROWS, COLS = 28, 136
KEY = ("gate exit=", "reconcile [", "reconcile exit=", "dqkit exit=", "DEMO OK")

md = (DEMO / "transcript.md").read_text()
cmd = re.search(r"```bash\n(.+?)\n```", md, re.DOTALL).group(1).strip()
out = (
    re.search(r"Full output, unedited[^\n]*:\n\n```text\n(.+?)\n```", md, re.DOTALL)
    .group(1)
    .split("\n")
)
rev = re.search(r"\| Revision \| `(\w+)`", md).group(1)
start = re.search(r"\| Start \(UTC\) \| (\S+) \|", md).group(1)
end = re.search(r"\| End \(UTC\) \| (\S+) \|", md).group(1)
dur = re.search(r"\| Total run time \| (.+?) \|", md).group(1)


def trim(s):
    s = s.rstrip()
    return s if len(s) <= COLS else s[: COLS - 3] + "..."


def cls(s):
    if s.startswith("=="):
        return "h"
    return "k" if any(s.lstrip().startswith(k) for k in KEY) else ""


def b64(name):
    return base64.b64encode((FONTS / name).read_bytes()).decode()


PAGE = f"""<!doctype html><html><head><meta charset="utf-8"><style>
@font-face{{font-family:Geist;font-weight:100 900;src:url(data:font/woff2;base64,{b64("Geist.woff2")})}}
@font-face{{font-family:'JetBrains Mono';font-weight:100 800;src:url(data:font/woff2;base64,{b64("JetBrainsMono.woff2")})}}
html,body{{margin:0;background:#fff}}
#s{{width:1200px;height:680px;position:relative;font-family:Geist,sans-serif}}
#t{{position:absolute;left:24px;top:20px;width:1148px;height:596px;border:2px solid #000;background:#fbfbf8}}
#bar{{background:#000;color:#fff;font:700 15px 'JetBrains Mono',monospace;padding:8px 14px;display:flex;justify-content:space-between}}
#o{{padding:10px 14px;font:400 13.5px/19.5px 'JetBrains Mono',monospace;white-space:pre;color:#111;font-variant-ligatures:none;font-feature-settings:'liga' 0,'calt' 0}}
.h{{color:#5b6ac0;font-weight:700}} .k{{color:#aa52cd;font-weight:700}} .p{{color:#068e83;font-weight:700}}
.c{{background:#111;color:#fbfbf8}}
#f{{position:absolute;left:24px;right:24px;top:634px;font-size:16px;color:#666;line-height:1.4}}
</style></head><body><div id="s"><div id="t"><div id="bar"><span>bash</span><span>replay of docs/demo/transcript.md</span></div>
<div id="o"></div></div>
<div id="f">Replay of the captured run ({start[:10]} {start[11:19]} to {end[11:19]} UTC, revision {rev}). Output is verbatim; timing is re-timed to be readable
(the real run took {dur}); a line over {COLS} characters would end in ...</div></div></body></html>"""

frames = pathlib.Path(sys.argv[1])
frames.mkdir(parents=True, exist_ok=True)
for old in frames.glob("*.png"):
    old.unlink()
seq = []  # (typed chars, output lines shown, cursor, seconds)
for n in range(0, len(cmd) + 1, 2):
    seq.append((n, 0, True, 0.06))
seq.append((len(cmd), 0, True, 0.6))
for i in range(1, len(out) + 1):
    nxt = out[i] if i < len(out) else ""
    pause = 0.07
    if nxt.startswith("=="):
        pause = 1.6
    seq.append((len(cmd), i, False, pause))
seq.append((len(cmd), len(out), False, 3.5))

lines = []
with sync_playwright() as p:
    b = p.chromium.launch(executable_path="/usr/bin/google-chrome", args=["--no-sandbox"])
    pg = b.new_page(viewport={"width": 1200, "height": 680})
    pg.set_content(PAGE)
    pg.evaluate("document.fonts.ready")
    for k, (typed, shown, cursor, dur) in enumerate(seq):
        prompt = (
            '<span class="p">$</span> '
            + html.escape(cmd[:typed])
            + ('<span class="c"> </span>' if cursor else "")
        )
        body = [prompt] + [
            f'<span class="{cls(s)}">{html.escape(trim(s))}</span>' for s in out[:shown]
        ]
        body = body[-ROWS:]
        pg.evaluate("h => document.getElementById('o').innerHTML = h", "\n".join(body))
        f = frames / f"t{k:03d}.png"
        pg.locator("#s").screenshot(path=str(f))
        lines += [f"file '{f}'", f"duration {dur}"]
    b.close()
lines.append(lines[-2])
(frames / "list.txt").write_text("\n".join(lines) + "\n")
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
        "split[a][b];[a]palettegen=max_colors=32:stats_mode=full[p];[b][p]paletteuse=dither=none",
        "-fps_mode",
        "vfr",
        "-loop",
        "0",
        str(DEMO / "demo.gif"),
    ],
    check=True,
)
print("frames", len(seq), "seconds", round(sum(s[3] for s in seq), 2))

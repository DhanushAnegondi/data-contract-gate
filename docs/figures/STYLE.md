# Figure style for internal figures (M4.1 part B)
Studied: the figures of one public article on agent harnesses (4 figures measured from screenshots kept outside the
repo; nothing copied). Palette values below are the most frequent pixel colours, measured, at 1456 px wide.
## Palette (hex, measured)
- Ground: white `#ffffff` (whole figure, no grid, no tint, no shadow).
- Ink: black `#000000` for borders, arrows, titles; text grey `#666666` on white, grey `#4b4b4b` on lavender `#dee1f2`
  (6.7:1; `#666666` is 4.4:1 there and fails AA); chip grey `#4b4b4b`, near-black `#232323`.
- Fills, one per role: beige `#f2edde` (inputs), lavender `#dee1f2` with blue text `#5b6ac0` (the model/engine box),
  pale green `#eff9ef` (the system container), amber `#f0ca7d` (state/memory), red `#c13e3e` (tools/actions, dashed
  border, white text), purple `#8d3db0` (summaries/results; white text 6.1:1, the measured `#aa52cd` gave 4.4:1), teal `#068e83` (reasoning). Light panel `#f5f5f5`.
- Rule: a fill means a role and keeps it in every figure; at most 5 hues per figure.
## Type
- Sans: Inter-like grotesque. Title 700 about 40 px; column headings 700 about 28 px; box labels 600-700 24-30 px;
  notes 400 about 22 px in `#666666` or italic grey; bold inside a normal sentence for the key word.
- Mono: JetBrains Mono-like, bold 700 inside red/black chips and on file or call names (`MEMORY.md`, `bash("pytest")`).
## Lines and shapes
- Box border 3 px black (containers 4 px); no radius on boxes and containers; radius 6-10 px on chips and pills,
  14-16 px on callout panels and terminal windows. No shadow, no gradient.
- Arrows: 3 px black, solid filled triangle head, orthogonal with one right-angle bend; a long thin curved arrow with an
  open head points a free-text note at its target. Dashed black 2 px for separators and for leader lines to detail
  panels; leader lines start from a small open circle on the box edge. Dashed red border marks tool/action chips.
- Brackets: thin 2.5 px line with end ticks above or below a strip of chips, caption in bold under it, small grey
  unit under that. Chips: tall rounded bars in grey, one highlight colour for the counted ones, white outline for empty.
## Layout
- Title top-left: product logo (about 56 px) then bold name; no title border, no subtitle line. Group headings sit
  above their container, centered on it, bold. Container labels are bold with a regular-weight descriptor in the same line.
- Labels sit inside boxes; edge labels are rare and sit beside the arrow in grey italic. Tab chips (black, white
  bold text) sit flush under the box they belong to.
- Spacing: 40 px outer margin, about 40 px between box and container edge, 60-80 px between columns; roomy, 5-9 boxes.
- Icons: only logos of products, left of a title; no icons inside boxes. Never used: shadows, gradients, grid,
  glow, emoji, dark mode, thin hairlines under 2 px, more than one font family per role, numbered badges.
## Sample and what is still different
`sample-validator-batch.png` (source `.html`, 1456 px wide, same palette and line weights). Compared side by side with
the article figure on 2026-12-14. Differences left:
1. Fonts: Geist and JetBrains Mono (embedded) instead of the article's Inter-like sans; Geist letter shapes are a little narrower.
2. 100 chips at 10 px (true arithmetic: 1 chip = 10 records) are denser than the article's 14-20 chips with gaps.
3. No curved annotation arrow and no dotted leader circle used in the sample; no terminal-window chip.
4. `diagram-design` self_check fails the sample on `url()` (embedded base64 fonts); geometry check reports 0 findings.

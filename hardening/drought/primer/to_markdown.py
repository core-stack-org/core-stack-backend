#!/usr/bin/env python3
"""Make primer.md from primer.tex.

primer.tex is the source; primer.md is generated from it, so the two cannot drift. Run from anywhere:

    python3 hardening/drought/primer/to_markdown.py

Needs pandoc (3.x). What changes in the conversion:
  * the evidence tags become <sup>[code]</sup> and so on;
  * \\defterm{...} becomes bold and is collected into an index of terms at the end, with its section;
  * \\ref{s:...} becomes the section number (the guide is chapter 2: sections 2.1, 2.2, ...);
  * the 13 TikZ drawings are replaced by the Markdown in FIGURES below: Mermaid flowcharts (GitHub draws
    them), small tables, or a sentence. Edit FIGURES when a drawing in the .tex changes;
  * the PDF is not produced or kept in the repository (see README.md).
"""

import re
import subprocess
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
TEX, MD = HERE / "primer.tex", HERE / "primer.md"

TAGS = {"Tcode": "code", "Tbg": "background", "Tinf": "inferred", "Tunk": "unknown", "Tq": "QUESTION"}

FIGURES = [
    # 1. overview of the stages
    """```mermaid
flowchart LR
  chirps["Daily rain<br/>CHIRPS, about 5.5 km pixels, from 1981"] --> rain["<b>rain</b><br/>onset, dry spells, deviation, SPI"]
  lulc["Land cover<br/>LULC v4, 10 m, one file per year"] --> crop["<b>cropland</b><br/>kharif share, normal, mask"]
  mod9["MODIS surface reflectance MOD09A1<br/>+ cloud flags, 8-day"] --> veg["<b>vegetation</b><br/>VCI per window"]
  mod16["MODIS water use MOD16A2GF<br/>ET and PET, 8-day"] --> mai["<b>mai</b><br/>ET / PET per window"]
  rain --> cls["<b>classify</b><br/>the 2020 rule, per pixel"]
  crop --> cls
  veg --> cls
  mai --> cls
  cls --> o1(["Weekly classes and summary per pixel (GeoTIFF)"])
  cls --> mws["<b>mws</b><br/>same rule, per micro-watershed"]
  mwsin["Micro-watershed outlines<br/>(the hydrology layers)"] --> mws
  mws --> o2(["One row per micro-watershed (GeoPackage)"])
```

The rain, cropland, vegetation and mai outputs also feed the mws stage. Stages run in this order and each one skips what is already done (section 2.11).""",
    # 2. season weeks and windows
    """```text
week            19 20 21 22 23 24 25 ... 40 41 42 43
window 19       [-----------]
window 20          [-----------]
window 21             [-----------]
   ...
window 40                                [-----------]
season: weeks 19 to 43, 7 May to 28 October. 22 windows, starting in weeks 19 to 40.
```

A window counts only if it starts in or after the onset week (for example, week 24: windows 24 to 40 count; earlier ones are class *none*).""",
    # 3. composites and weights
    """A 28-day window (days 0 to 27) and the five 8-day composites around it, with the weight of each (the share of its 8 days inside the window):

| Composite | Starts (day) | Days inside the window | Weight |
| --- | --- | --- | --- |
| 1 | −3 | 5 | 5/8 |
| 2 | 5 | 8 | 8/8 |
| 3 | 13 | 8 | 8/8 |
| 4 | 21 | 7 | 7/8 |
| 5 | 29 | 0 | 0 |

The weights add up to 28/8 = 3.5.""",
    # 4. onset steps
    """```mermaid
flowchart LR
  a["<b>1. Kerala date</b><br/>one date for all India"] --> b["<b>2. Latitude limit</b><br/>Kerala date + (lat − 10)/speed"]
  b --> c["<b>3. Usual-lag floor</b><br/>Kerala date + usual lag − margin"]
  b --> d["<b>4. Earliest day</b><br/>the later of 2 and 3, rounded up"]
  c --> d
  d --> e["<b>5. Area rain, two days</b><br/>from the earliest day on"]
  e --> f(["<b>Onset</b><br/>the second of the two days; else the earliest day"])
```""",
    # 5. dry weeks
    """Eight weeks as an example (an orange week in the original drawing is a dry week):

| Week | 1 | 2 | 3 | 4 | 5 | 6 | 7 | 8 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| This week's rain, mm | 42 | 18 | 10 | 8 | 6 | 30 | 9 | 20 |
| Its normal, mm | 40 | 38 | 36 | 40 | 35 | 41 | 37 | 39 |
| Dry (less than half the normal) | no | **yes** | **yes** | **yes** | **yes** | no | **yes** | no |

Weeks 2 to 5 are four dry weeks in a row: a **dry spell**.""",
    # 6. SPI
    """> SPI, in a picture: a gamma curve is fitted to this window's totals in 1981 to *Y*−1. The share of those years that were drier than this window is the shaded area under the curve. SPI is the *z* score of that share; below −1.5 is a trigger.""",
    # 7. rain trigger
    """```mermaid
flowchart LR
  a["dry spell<br/>(4 dry weeks)"] -- or --> t(["<b>rain trigger</b><br/>for the window"])
  b["deviation ≤ −60%"] -- or --> t
  c["SPI below −1.5"] -- or --> t
```""",
    # 8. VCI scale
    """$$\\text{VCI}=\\frac{\\text{value}-\\text{lowest}}{\\text{highest}-\\text{lowest}}\\times100$$

where *value* is this window's best value, and *lowest* and *highest* are the lowest and highest value this window ever had from 2000 to the season *Y*.""",
    # 9. area sown pixel
    """> Each 10 m land-cover cell is counted in the 500 m pixel that holds its centre (roughly 2,100 cells per pixel)<sup>[code]</sup>. Kharif crop is land-cover classes 8, 10 and 11; the other classes are not<sup>[code]</sup>. Kharif share = kharif cells ÷ valid cells.""",
    # 10. the rule
    """```mermaid
flowchart LR
  trig{"Is the rain trigger on, and is the window at or after onset?"} -- no --> none(["<b>0 none</b>"])
  trig -- yes --> cnt["Count the three indicators:<br/>how many severe, how many at least moderate?"]
  cnt --> sev(["<b>3 severe</b><br/>2 or more severe and the third at least moderate (tried first)"])
  cnt --> mod(["<b>2 moderate</b><br/>2 or more at least moderate"])
  cnt --> mild(["<b>1 mild</b><br/>anything else"])
```""",
    # 11. windows to weeks
    """Windows starting in weeks 20 to 25, with example classes, and the class each week takes (the worst class of the windows that contain it):

| Week | 20 | 21 | 22 | 23 | 24 | 25 |
| --- | --- | --- | --- | --- | --- | --- |
| Window starting this week | 0 | 1 | 0 | 2 | 0 | 0 |
| **Class of the week** (worst of the windows from three weeks earlier to this week) | **0** | **1** | **1** | **2** | **2** | **2** |""",
    # 12. micro-watershed summary
    """> **Pixels whose centre lies inside** (if there is none, every pixel the polygon touches). **Rain:** each pixel takes its CHIRPS cell's value, then the mean. **Onset:** the median. **VCI:** mean over cropland pixels. **MAI:** ΣET ÷ ΣPET. **Area sown:** ratio of sums.""",
    # 13. pipeline
    """```mermaid
flowchart LR
  r["1. rain<br/>(all India, CHIRPS grid)"] --> c["2. cropland<br/>(500 m)"] --> v["3. vegetation<br/>(500 m)"] --> m["4. mai<br/>(500 m)"] --> k["5. classify<br/>labels, summary, EPSG:4326 copy"] --> w["6. mws<br/>GeoPackage per season"]
  st["status.json: what each stage finished<br/>.lock: one run at a time"] -.-> k
```""",
]

SECTION_FIRST_NUMBER = 1  # sections of chapter 2 are numbered 2.1, 2.2, ...


def strip_command(text, name):
    """Remove \\name{...} with balanced braces."""
    out, i = [], 0
    pat = "\\" + name + "{"
    while True:
        j = text.find(pat, i)
        if j < 0:
            out.append(text[i:])
            return "".join(out)
        out.append(text[i:j])
        depth, k = 1, j + len(pat)
        while depth:
            depth += {"{": 1, "}": -1}.get(text[k], 0)
            k += 1
        i = k


def main():
    tex = TEX.read_text()
    body = tex[tex.index("\\chapter*{Reading guide}"): tex.index("\\printindex")]
    body = re.sub(r"\\tableofcontents", "", body)
    body = re.sub(r"\\setcounter\{chapter\}\{1\}", "", body)

    # figures -> placeholders
    figs = re.findall(r"\\begin\{tikzpicture\}.*?\\end\{tikzpicture\}", body, re.S)
    assert len(figs) == len(FIGURES), f"{len(figs)} drawings in primer.tex, {len(FIGURES)} entries in FIGURES"
    fig_terms = {n: re.findall(r"\\defterm\{([^}]*)\}", fig) for n, fig in enumerate(figs)}
    for n, fig in enumerate(figs):
        body = body.replace(fig, f"\n\nFIGUREMARK{n}END\n\n", 1)

    # section numbers and labels
    labels, number = {}, SECTION_FIRST_NUMBER - 1

    def section(match):
        nonlocal number
        number += 1
        title, label = match.group(1), match.group(2)
        if label:
            labels[label] = f"2.{number}"
        return f"\n\\subsection*{{2.{number}\\ {title}}}\n"

    body = re.sub(r"\\section\{((?:[^{}]|\{[^{}]*\})*)\}(?:\\label\{(s:\w+)\})?(?:\\index\{(?:[^{}]|\{[^{}]*\})*\})*", section, body)
    body = re.sub(r"\\section\*\{Evidence tags\}", r"\\subsection*{Evidence tags}", body)
    body = re.sub(r"\\chapter\*\{([^}]*)\}\\addcontentsline\{toc\}\{chapter\}\{[^}]*\}", r"\\section*{\1}", body)
    body = re.sub(r"\\chapter\{([^}]*)\}", r"\\section*{2.\\ \1}", body)
    body = re.sub(r"\\ref\{(s:\w+)\}", lambda m: labels[m.group(1)], body)
    body = body.replace("section~", "section\u00a0")

    # terms for the index, with the section they are defined in
    terms, current = {}, "Reading guide"
    for line in body.split("\n"):
        m = re.match(r"\\subsection\*\{(2\.\d+)", line)
        if m:
            current = m.group(1)
        for n in re.findall(r"FIGUREMARK(\d+)END", line):
            for t in fig_terms[int(n)]:
                terms.setdefault(t, current)
        for t in re.findall(r"\\defterm\{([^}]*)\}", line):
            terms.setdefault(t, current)

    for name in ("index", "label"):
        body = strip_command(body, name)
    body = re.sub(r"\\defterm\{([^}]*)\}", r"\\textbf{\1}", body)
    body = re.sub(r"\\path\{([^}]*)\}", lambda m: "\\texttt{" + m.group(1).replace("_", "\\_") + "}", body)
    for macro, word in TAGS.items():
        body = re.sub(r"\\" + macro + r"(?![A-Za-z])", lambda m, w=word: "\\textsuperscript{[" + w + "]}", body)
    body = body.replace("\\allowbreak", "")
    body = re.sub(r"\\begin\{codeline\}", r"\n\\textbf{Code:} ", body)
    body = body.replace("\\end{codeline}", "\n")
    body = re.sub(r"\\begin\{checkbox\}\{(.*)\}\n", r"\\subsection*{\1}\n", body)
    body = body.replace("\\end{checkbox}", "")
    body = body.replace("\\begin{align*}", "\\[\\begin{aligned}").replace("\\end{align*}", "\\end{aligned}\\]")
    body = body.replace("\\begin{center}", "").replace("\\end{center}", "")
    body = re.sub(r"^\\small\s*$", "", body, flags=re.M)
    body = body.replace("\\small\n", "\n").replace("\\\\[3pt]", "\n\n")

    tmp = HERE / ".primer_body.tex"
    tmp.write_text(body)
    try:
        md = subprocess.run(
            ["pandoc", "-f", "latex", "-t", "gfm", "--wrap=none", "--top-level-division=section", "--shift-heading-level-by=1", str(tmp)],
            check=True, capture_output=True, text=True,
        ).stdout
    finally:
        tmp.unlink()

    # pandoc merges neighbouring tags into one <sup> and escapes their brackets: put the brackets back
    md = re.sub(r"<sup>(.*?)</sup>", lambda m: "<sup>" + m.group(1).replace("\\[", "[").replace("\\]", "]") + "</sup>", md)
    md = md.replace("\\[background\\]", "[background]")
    # headings: the guide and chapter 2 are level 2, everything below them level 3
    md = re.sub(
        r"^#+ (Reading guide|2\.\s.*)$", lambda m: "## " + m.group(1), md, flags=re.M)
    md = re.sub(r"^#{3,} (?!2\.\s)", "### ", md, flags=re.M)
    for n, text in enumerate(FIGURES):
        assert f"FIGUREMARK{n}END" in md, n
        md = md.replace(f"FIGUREMARK{n}END", text)

    head = (
        "# How the drought layer works\n\n"
        "*What is specific to the drought pipeline, for readers with no geospatial background.* Draft, 22 December 2026.\n\n"
        "> Generated from `primer.tex` by `to_markdown.py` in this folder. Edit the `.tex` and run the script again; do not edit this file.\n"
    )
    index = "\n## Index of terms\n\n" + "\n".join(
        f"- **{t}**: section {s}" for t, s in sorted(terms.items(), key=lambda kv: kv[0].lower())
    ) + "\n"
    MD.write_text(head + "\n" + md.strip() + "\n" + index)
    prose = re.sub(r"```.*?```", "", md, flags=re.S)
    prose = re.sub(r"\$\$.*?\$\$|\$[^$\n]*\$", "", prose, flags=re.S)
    left = re.findall(r"\\[A-Za-z]+", prose)
    print(f"wrote {MD.name}: {len(md.splitlines())} lines, {len(terms)} indexed terms, {len(labels)} section labels")
    if left:
        print("raw LaTeX commands left in the output:", sorted(set(left)))
        sys.exit(1)


if __name__ == "__main__":
    main()

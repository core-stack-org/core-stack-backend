# Drought primer

A guide to the **local** drought pipeline (`computing/drought/local/`) for readers with no geospatial background. It is
chapter 2 of the primer series; chapter 1 is the shared *Foundations* chapter.

| File | What it is |
| --- | --- |
| `primer.tex` | The source. Edit this one. |
| `primer.md` | The same text in Markdown, generated from `primer.tex` by `to_markdown.py`. Do not edit it by hand. |
| `to_markdown.py` | The converter (Python 3 and pandoc 3). |

**No PDF is committed**: PDFs are not allowed in the repository, and `*.pdf` is in this folder's `.gitignore`.
To read it as a PDF, build one locally (see below). The Markdown version draws its flowcharts with Mermaid, which GitHub shows.

## Rebuild

From this folder:

```
python3 to_markdown.py     # primer.tex -> primer.md (needs pandoc)
latexmk -pdf primer.tex    # optional, a local PDF only (needs pdflatex and latexmk)
```

`latexmk` needs the standard TeX Live packages: TikZ, tcolorbox, hyperref, enumitem, booktabs, makeidx. `latexmk -c` removes the
build files. All diagrams are TikZ inside `primer.tex`. In the Markdown they are replaced by the text in the `FIGURES` list in
`to_markdown.py`, so change both when you change a drawing (the script stops if the number of drawings differs).

## Foundations

The guide points to "Foundations section 1.x". That chapter is built from `hardening/baselines/foundations.tex`, which is on the
branch `hydrology-types-pbt` (pull request #1566), not on the branch that holds this guide.

## Code line numbers

Each section ends with a **Code** line giving files, line numbers and function names. The line numbers are those of
`computing/drought/local/` on `dev` at commit `acd58a75` (18 December 2026); they move when the code changes. The names are
the stable part.

## What the tags mean

Each claim carries a tag: `[code]` (the code or its comments say so), `[background]` (general knowledge, not from the
repository), `[inferred]`, `[unknown]`, `[QUESTION]` (for the maintainers). The last box of the chapter lists the `[background]`
claims to check against a primary source.

## Living document

The primer is meant to be refined. People with a background in geospatial work, hydrology, agriculture or climate computing
are welcome to correct the `[background]` and `[inferred]` claims and to answer the `[QUESTION]` items.

## Tests

The maintainers' unit tests sit beside the code (`computing/drought/local/test_*.py`). Property-based tests for this pipeline are
proposed in separate pull requests; the last section of the guide says what they are, without listing them.

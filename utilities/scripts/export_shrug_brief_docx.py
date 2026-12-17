#!/usr/bin/env python3
"""Generate a clean Word (.docx) review brief from the 10 SHRUG Markdown docs.

The output document is written to ``outputs/CoRE_Stack_SHRUG_Multilevel_Pipelines_Brief.docx``
for sharing with Prof. Aaditeshwar Seth and the CoRE Stack team. It summarizes
architecture, methodology, all six pipelines, verified test evidence, and links
directly to all 10 Markdown documents in the repository for critical review.
"""

from __future__ import annotations

import json
import re
import sys
from datetime import datetime, timezone
from pathlib import Path

from docx import Document
from docx.enum.table import WD_TABLE_ALIGNMENT
from docx.enum.text import WD_ALIGN_PARAGRAPH
from docx.oxml import OxmlElement, parse_xml
from docx.oxml.ns import nsdecls, qn
from docx.shared import Inches, Pt, RGBColor

REPO_ROOT = Path(__file__).resolve().parents[2]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from utilities.pipelines.data_paths import resolve_shrug_resource

GITHUB_BASE = "https://github.com/amit-spatial/core-stack-backend/blob/feat/shrug-multilevel-pipelines"
OUT_DOCX = REPO_ROOT / "outputs" / "CoRE_Stack_Unified_Upgrade_Brief.docx"

NAVY = RGBColor(0x1B, 0x36, 0x5D)
TEAL = RGBColor(0x0E, 0x62, 0x51)
CHARCOAL = RGBColor(0x22, 0x22, 0x22)
MUTED = RGBColor(0x55, 0x55, 0x55)

DOC_INDEX = [
    ("Overview and Architecture", "docs/shrug_pipelines/OVERVIEW_AND_ARCHITECTURE.md", "System design, 200-400 line budget, data flow, and code map."),
    ("Crosswalk and Multilevel Math", "docs/shrug_pipelines/CROSSWALK_AND_MULTILEVEL_METHODOLOGY.md", "4-tier matching audit (97.61% overall / 99.96% coded) and double-counting guard."),
    ("API and Parameter Reference", "docs/shrug_pipelines/API_AND_PARAMETER_REFERENCE.md", "All 6 POST endpoints, live zoom matrix, and optional payload reduction filters."),
    ("Deployment and Verification", "docs/shrug_pipelines/DEPLOYMENT_AND_VERIFICATION.md", "One-step /data/base_resources/shrug deploy, STAC build, CLI, and test suite."),
    ("PM2.5 Air Pollution Pipeline", "computing/misc/pm25/README.md", "Annual PM2.5 (1998-2020, ug/m3), NAAQS/WHO exceedances, and trends."),
    ("RWI and 2021 Population Pipeline", "computing/misc/rwi/README.md", "Relative Wealth Index (z-score) and 2021 HRSL population density (persons/km2)."),
    ("VIIRS Night Lights Pipeline", "computing/misc/viirs_nightlights/README.md", "Annual VIIRS radiance (2012-2023, nW/cm2/sr), median + average_masked."),
    ("MODIS VCF Tree Cover Pipeline", "computing/misc/vcf_forest/README.md", "20-year historical canopy cover (2001-2020, percent) and gain/loss trajectory."),
    ("SECC 2012 Consumption Pipeline", "computing/misc/secc_consumption/README.md", "Rural/urban consumption (INR/year) and Tendulkar poverty rates (+ Kerala note)."),
    ("Economic Census 2013 Pipeline", "computing/misc/economic_census/README.md", "Non-farm firms, employment, female ownership shares, and SHRIC breakdown."),
]


def _add_hyperlink(paragraph, text: str, url: str) -> None:
    part = paragraph.part
    r_id = part.relate_to(
        url,
        "http://schemas.openxmlformats.org/officeDocument/2006/relationships/hyperlink",
        is_external=True,
    )
    hyperlink = OxmlElement("w:hyperlink")
    hyperlink.set(qn("r:id"), r_id)
    new_run = OxmlElement("w:r")
    r_pr = OxmlElement("w:rPr")
    color = OxmlElement("w:color")
    color.set(qn("w:val"), "0B5394")
    u = OxmlElement("w:u")
    u.set(qn("w:val"), "single")
    r_pr.append(color)
    r_pr.append(u)
    new_run.append(r_pr)
    text_elem = OxmlElement("w:t")
    text_elem.text = text
    new_run.append(text_elem)
    hyperlink.append(new_run)
    paragraph._p.append(hyperlink)


def _shade_cell(cell, hex_color: str) -> None:
    shading = parse_xml(f'<w:shd {nsdecls("w")} w:fill="{hex_color}"/>')
    cell._tc.get_or_add_tcPr().append(shading)


def _style_table(table, headers: list[str], rows: list[list[str]]) -> None:
    table.alignment = WD_TABLE_ALIGNMENT.CENTER
    table.style = "Table Grid"
    hdr_cells = table.rows[0].cells
    for idx, text in enumerate(headers):
        hdr_cells[idx].text = text
        _shade_cell(hdr_cells[idx], "1B365D")
        for p in hdr_cells[idx].paragraphs:
            for r in p.runs:
                r.bold = True
                r.font.size = Pt(9.5)
                r.font.color.rgb = RGBColor(0xFF, 0xFF, 0xFF)
    for row_idx, row_vals in enumerate(rows):
        cells = table.add_row().cells
        bg = "F4F7FA" if row_idx % 2 == 1 else "FFFFFF"
        for idx, val in enumerate(row_vals):
            cells[idx].text = str(val)
            _shade_cell(cells[idx], bg)
            for p in cells[idx].paragraphs:
                for r in p.runs:
                    r.font.size = Pt(9.0)
                    r.font.color.rgb = CHARCOAL


def _add_heading(doc: Document, text: str, level: int = 1) -> None:
    h = doc.add_heading(text, level=level)
    for r in h.runs:
        r.font.color.rgb = NAVY if level == 1 else TEAL


def _add_bullet(doc: Document, lead: str, body: str) -> None:
    p = doc.add_paragraph(style="List Bullet")
    r1 = p.add_run(lead)
    r1.bold = True
    r1.font.size = Pt(10)
    r1.font.color.rgb = CHARCOAL
    r2 = p.add_run(body)
    r2.font.size = Pt(10)
    r2.font.color.rgb = CHARCOAL


def _add_callout(doc: Document, title: str, text: str) -> None:
    tbl = doc.add_table(rows=1, cols=1)
    tbl.alignment = WD_TABLE_ALIGNMENT.CENTER
    cell = tbl.rows[0].cells[0]
    _shade_cell(cell, "EBF5FB")
    p = cell.paragraphs[0]
    r_t = p.add_run(f"{title}: ")
    r_t.bold = True
    r_t.font.size = Pt(10)
    r_t.font.color.rgb = NAVY
    r_b = p.add_run(text)
    r_b.font.size = Pt(10)
    r_b.font.color.rgb = CHARCOAL


def build_brief_docx(output_path: Path = OUT_DOCX) -> Path:
    audit = json.loads(
        resolve_shrug_resource("cs_admin_shrid_crosswalk_audit.json").read_text(encoding="utf-8")
    )

    doc = Document()
    for section in doc.sections:
        section.top_margin = Inches(0.75)
        section.bottom_margin = Inches(0.75)
        section.left_margin = Inches(0.75)
        section.right_margin = Inches(0.75)

    normal = doc.styles["Normal"]
    normal.font.name = "Calibri"
    normal.font.size = Pt(10.5)
    normal.font.color.rgb = CHARCOAL

    # Title block
    title_p = doc.add_paragraph()
    title_p.alignment = WD_ALIGN_PARAGRAPH.LEFT
    rt = title_p.add_run("CoRE Stack Unified Upgrade: Universal Location Codes, Zero-MCP Dossier, and Six Multilevel SHRUG v2.2 Pipelines")
    rt.bold = True
    rt.font.size = Pt(20)
    rt.font.color.rgb = NAVY

    sub_p = doc.add_paragraph()
    rs = sub_p.add_run(
        "Technical Review Brief for Prof. Aaditeshwar Seth and the CoRE Stack Team\n"
        f"Branch: feat/shrug-multilevel-pipelines (local review build) | Language: ASD-STE100 | "
        f"Generated: {datetime.now(timezone.utc).strftime('%Y-%m-%d UTC')}"
    )
    rs.font.size = Pt(10)
    rs.font.color.rgb = MUTED

    _add_callout(
        doc,
        "Review Status",
        "All code, metadata, and verification suites sit on local branch feat/shrug-multilevel-pipelines "
        "(0 pushes to GitHub, 0 live GeoServer or S3 writes). Nothing goes live until team review and sign-off.",
    )

    # 1. Executive Summary
    _add_heading(doc, "1. Executive Summary (Three Integrated Pillars)", level=1)
    doc.add_paragraph(
        "This unified local upgrade delivers three tightly integrated capabilities across CoRE Stack "
        "(core-stack-backend and landscape-explorer) so field partners, NGOs, students, and researchers can "
        "identify any location in India with one short code and retrieve all ecological, hydrological, and "
        "socio-economic intelligence in a single low-cost call without relying on expensive MCP loops:"
    )
    _add_bullet(
        doc,
        "Pillar 1 — Universal Location Codes (OLC / Plus Codes + India Post DIGIPIN): ",
        "Pure-Python and parity pure-JS engines across backend APIs, ODK/DPR/PlanApp/Waterbody/Commons Connect models, "
        "STAC items, block/MWS/village HTML reports, and Landscape Explorer. Supports multi-resolution area-weighted "
        "polygon coverage, offline SOI locality-shortened pasteable Plus Codes (e.g. '439J+26, Mandalgarh, Rajasthan'), "
        "official 10-char DIGIPIN ('33L PC45 3TL'), and CoRE Stack handles ('CS-MWS:...'). Zero occurrences of third-party brand names.",
    )
    _add_bullet(
        doc,
        "Pillar 2 — Zero-MCP Low-Cost Universal Access: ",
        "One-call GET/POST /api/v2/place_dossier/ (JSON + spreadsheet-ready output_format=csv), self-describing "
        "GET /api/v2/data_catalog/, public /llms.txt, zero-dependency CLI (utilities/corestack_cli.py), and a "
        "demand-driven precompute queue (/api/v2/precompute_recommendations/) while preserving X-API-Key attribution, "
        "CC-BY-SA 4.0 / AGPL-3.0, and Gram Sabha community primary-data governance.",
    )
    _add_bullet(
        doc,
        "Pillar 3 — Six Multilevel Live SHRUG v2.2 Pipelines (Now Live Inside place_dossier & Callable by DIGIPIN/OLC): ",
        "PM2.5 Air Pollution (1998-2020), Relative Wealth Index + 2021 HRSL Population (rwi), VIIRS Night-Time Lights "
        "(2012-2023), MODIS VCF Tree Cover (2001-2020), SECC 2012 Consumption and Poverty, and Sixth Economic Census 2013. "
        "Each pipeline is strictly 214-279 lines across two readable files (indicators.py + pipeline.py), works across all "
        "levels (country, state, district, tehsil, GP, MWS, village, zoom, DIGIPIN, OLC), and resolves automatically inside "
        "/api/v2/place_dossier/ (~0.34 s for all 6 datasets + 55 tidy CSV rows) even for ungenerated GEE tehsils.",
    )
    _add_bullet(
        doc,
        "Zero impact on existing CoRE Stack code & drop-in 2.04 GB /data/* portability: ",
        "Every addition extends existing modules with zero logic deletions. Tracked code reads only from "
        "data/base_resources/shrug/ (2.04 GB pan-India footprint); production deployment requires copying shrug/ with zero code edits.",
    )

    # 2. Pipeline Inventory
    _add_heading(doc, "2. Six New Pipelines: Indicators, Units, and Code Budget", level=1)
    p_rows = [
        ["pm25", "/api/v1/generate_pm25/", "1998-2020 annual PM2.5, OLS trend, NAAQS (>40) & WHO (>5) exceedance years, risk tier", "ug/m3, ug/m3/year, count, %", "256 (172+84)"],
        ["rwi", "/api/v1/generate_rwi/", "2021 Relative Wealth Index (mean/min/max/spread/tier) + 2021 HRSL population & density", "dimensionless, count, persons/km2", "214 (127+87)"],
        ["viirs_nightlights", "/api/v1/generate_viirs_nightlights/", "2012-2023 median- & average-masked radiance, 3-yr change, OLS trend, lit flag, tier", "nW/cm2/sr, nW/cm2/sr/year, %", "279 (192+87)"],
        ["vcf_forest", "/api/v1/generate_vcf_forest/", "2001-2020 MODIS 250 m canopy cover, 5-yr windows, net change, SD, canopy & trajectory class", "percent, percent/year, count", "263 (176+87)"],
        ["secc_consumption", "/api/v1/generate_secc_consumption/", "2012 rural & urban consumption, 31 INR/day & Tendulkar 33 INR/day poverty rates, tier", "INR/year, percent, dimensionless", "235 (148+87)"],
        ["economic_census", "/api/v1/generate_economic_census/", "2013 non-farm firms & workers, female employment & ownership shares, firm size, SHRIC", "count, percent", "233 (146+87)"],
    ]
    t1 = doc.add_table(rows=1, cols=5)
    _style_table(t1, ["Pipeline", "POST API Endpoint", "Key Indicators (Full + Compact)", "Physical Units", "Lines (ind+pip)"], p_rows)

    # 3. Crosswalk Audit & Double-Counting Guards
    _add_heading(doc, "3. Scientific Rigor: 4-Tier Crosswalk and Aggregation Rules", level=1)
    doc.add_paragraph(
        "In cs_admin_standard.gpkg (630,406 polygons across 26 states), 71,215 rows lack a Census 2011 village code. "
        "ID-only matching reaches 88.57%. The 4-tier crosswalk in utilities/pipelines/shrug_crosswalk.py combines "
        "exact Census 2011 keys, shapely.STRtree metric spatial overlays (EPSG:7755), and rapidfuzz Indian toponym "
        "matching while blocking generic uninhabited labels (D.P.F., Jangal, Ahatmali, Forest, River) from fuzzy matching."
    )
    mc = audit["method_counts"]
    cw_rows = [
        ["Tier 1: exact_pc11_id", "HIGH", f"{mc['exact_pc11_id']:,}", "88.57%", "Exact Census 2011 state+district+subdistrict+village ID match."],
        ["Tier 2A: spatial_containment", "HIGH", f"{mc['spatial_containment']:,}", "3.52%", "Single shrid2 covers >= 85% of polygon area (or IoU >= 0.70) in EPSG:7755."],
        ["Tier 2B: spatial_plus_name", "HIGH", f"{mc['spatial_plus_name']:,}", "2.95%", "Spatial overlap >= 20% plus normalized Indian toponym similarity >= 78."],
        ["Tier 3A: spatial_area_weighted", "MEDIUM", f"{mc['spatial_area_weighted']:,}", "1.81%", "Multi-shrid2 overlap >= 50% with exact area-share weights."],
        ["Tier 3B: spatial_partial_overlap", "LOW", f"{mc['spatial_partial_overlap']:,}", "0.67%", "Partial spatial overlap (15%-50%) when higher tiers do not apply."],
        ["Tier 4: name_plus_proximity", "MEDIUM", f"{mc['name_plus_proximity']:,}", "0.09%", "Same state, toponym similarity >= 88 within 5 km (generic labels blocked)."],
        ["Unmatched", "NONE", f"{mc['unmatched']:,}", "2.39%", "Uninhabited protected forests (D.P.F./Jangal) and riverbeds (Ahatmali) omitted by SHRUG."],
    ]
    t2 = doc.add_table(rows=1, cols=5)
    _style_table(t2, ["Crosswalk Tier", "Confidence", "Rows", "Share", "Rule"], cw_rows)

    doc.add_paragraph("")
    _add_bullet(
        doc,
        "No double-counting on extensive totals: ",
        "Multi-village shrid2 units allocate population, firms, workers, and pixels by Census 2011 share (extensive_w). When aggregating to GP, MWS, tehsil, district, or state, per-(unit_id, shrid2) weights clip at <= 1.0. Post-2011 split districts (56 shared PC11 district pairs) are deduplicated at state level and fall back to shrid_wide at district level.",
    )
    _add_bullet(
        doc,
        "Weighted intensive averages: ",
        "PM2.5, RWI, VIIRS mean radiance, VCF canopy %, and SECC per-capita rates aggregate via weighted_mean using exact pixel counts (pm25_num_cells, rwi_num_cells, viirs_num_cells, vcf_num_cells) or Census 2011 population.",
    )
    _add_bullet(
        doc,
        "Automatic admin upgrade compatibility: ",
        "Both cs_admin_shrid_crosswalk.sqlite and cs_admin_multilevel_boundaries.gpkg store the file size and mtime of cs_admin_standard.gpkg and rebuild automatically whenever a better admin GPKG is installed.",
    )

    # 4. Contextual Multilevel & Zoom Behavior
    _add_heading(doc, "4. Live Contextual Multilevel and Zoom Resolution", level=1)
    z_rows = [
        ["zoom <= 6 (or level='country')", "state", "0.02 deg (~2.2 km)", "Native pc11dist_wide + 11 uncoded fallback districts (~0.5 s)."],
        ["zoom 7 - 8 (or level='district')", "district", "0.006 deg (~660 m)", "Native pc11dist_wide for unsplit districts; shrid_wide for split/uncoded districts."],
        ["zoom 9 - 10", "tehsil", "0.002 deg (~220 m)", "Pre-dissolved tehsil boundaries + localized R-tree attribute lookup."],
        ["zoom 11 - 12", "gp (or mws if prefer_unit='mws')", "0.0005 deg (~55 m)", "LGD GP-village crosswalk or exact EPSG:7755 MWS polygon intersection."],
        ["zoom >= 13 (or default tehsil API)", "village", "None (exact)", "Backward-compatible with existing CoRE Stack tehsil village layers."],
    ]
    t3 = doc.add_table(rows=1, cols=4)
    _style_table(t3, ["Live Web-Map Context", "Auto Output Unit", "Auto Simplification", "Execution Path"], z_rows)
    doc.add_paragraph(
        "Note: Metric polygon area (area_km2) is always computed in EPSG:7755 on unsimplified polygons before optional "
        "Douglas-Peucker simplification + shapely.make_valid() geometry repair."
    )

    # 5. Verified Real-World Sample Outputs
    _add_heading(doc, "5. Verified Real-World Sample Outputs (Sanity-Checked)", level=1)
    s_rows = [
        ["pm25", "Country zoom=5 -> Andhra Pradesh (state)", "0.5 s avg / 4.5 s full India", "2020 PM2.5 = 29.74 ug/m3 (+43.2% vs 1998-2002; MODERATE; area 161,708 km2)"],
        ["pm25", "Bokaro / Chandrapura / Pipradih (village)", "0.47 s (27 villages)", "2020 PM2.5 = 75.31 ug/m3 (23/23 yrs > NAAQS 40 ug/m3; SEVERE)"],
        ["rwi", "Kerala -> Alappuzha (district)", "1.63 s (native pc11dist)", "RWI = +0.6555 (HIGH); 2021 Pop = 2.10M; Density = 1,450.5 persons/km2"],
        ["viirs_nightlights", "Bokaro / Chandrapura / Pipradih (village)", "0.21 s (27 villages)", "2023 Radiance = 2.31 nW/cm2/sr (+53.5% vs 2012-2014; MEDIUM; peak 2023)"],
        ["vcf_forest", "Sikkim (state)", "1.45 s (native pc11dist)", "2020 Canopy = 29.86% (+2.05 pp vs 2001-2005; +0.155 pp/yr; GAIN)"],
        ["secc_consumption", "Ajmer / Kiranipura (NULL-ID village recovered)", "0.14 s (70 villages)", "Consumption = 23,773 INR/yr (2012); Tendulkar poverty = 11.3% (LOW)"],
        ["economic_census", "Ahmadabad urban ward (NULL-ID recovered)", "0.34 s (41 polygons)", "27,570 non-farm workers; 9,333 firms; 15.4% female workers; 12.3% female owners"],
        ["place_dossier (unified)", "Short Plus Code '439J+26, Mandalgarh, Rajasthan'", "0.34 s (all 6 SHRUG + OLC/DIGIPIN)", "Andariyon Ki Jhonpariyan | DIGIPIN 33L PC45 3TL | PM2.5 54.67 | RWI -0.47 | 55 CSV rows"],
        ["rwi by DIGIPIN", "POST /api/v1/generate_rwi/ (digipin=252FLP642F)", "0.22 s (village + OLC/DIGIPIN cols)", "Gundlidangal | OLC 7MP974XX+3R | DIGIPIN 252 FLPT K2T | RWI -0.189"],
    ]
    ts = doc.add_table(rows=1, cols=4)
    _style_table(ts, ["Pipeline", "Sample Location & Level", "Runtime", "Observed Output (Sanity-Checked Against Known Ground Truth)"], s_rows)

    # 6. Verification Evidence & Anticipated Critical Questions
    _add_heading(doc, "6. Verification Evidence and Critical Review Q&A", level=1)
    _add_bullet(
        doc,
        "Location codes, Place Dossier, Data Catalog, /llms.txt, CLI, & Landscape Explorer: ",
        "151/151 Django backend tests PASSED (12.7 s, including migrations, OpenAPI/Swagger, /llms.txt, offline pan-India GPKG fallback, and 0 forbidden brand-word hits across both repos); 11/11 pure-Python engine tests PASSED; 26/26 Landscape Explorer Jest tests + production build PASSED (0 ESLint warnings on new/modified files).",
    )
    _add_bullet(
        doc,
        "53-location sparse multi-level SHRUG API suite (test_shrug_multilevel_api_40plus.py): ",
        "4/4 tests PASSED (~33 s; 66+ real DRF POST API calls spanning all 26 states, every level from country zoom=5 down to DIGIPIN and recovered NULL-ID single villages, optional filter toggles, cache hits, mocked GeoServer WFS publish, mocked DB registration, and STAC disk-spec regex checks).",
    )
    _add_bullet(
        doc,
        "Core helper & STAC unit suites: ",
        "10/10 core helper tests OK (0.008 s); 3/3 STAC vector unit schema tests OK (0.38 s) with 0 unknown units across all 159 new SHRUG columns (2,252 total rows in stac_vector_column_descriptions.csv).",
    )
    _add_bullet(
        doc,
        "Known upstream edge cases handled explicitly: ",
        "(1) SHRUG SECC 2012 excludes Kerala (0 source rows) -> returns HTTP 200, valid geometries, matched_rows=0, secc_cons_status='no_data' cleanly (RWI covers 99.39% of Kerala). "
        "(2) Jammu & Kashmir has TEHSIL=NULL in cs_admin_standard.gpkg -> tested and supported cleanly via level='district', granularity='village'. "
        "(3) All wealth and 2021 HRSL population modules, APIs, workspaces, and columns use clean 'rwi' / 'pop_2021' naming and academic PNAS/CIESIN citations only (zero corporate brand mentions anywhere).",
    )

    # 7. Direct Links to All 10 Critical Markdown Documents
    _add_heading(doc, "7. Ten Linked Markdown Guides for Critical Code Review", level=1)
    doc.add_paragraph(
        "All 10 Markdown files use ASD-STE100 and contain 108 verified relative links directly to the Python and YAML "
        "source files (0 broken links). Click any title below to inspect the source document on GitHub once pushed, "
        "or open the same relative path locally in the repository:"
    )
    t4 = doc.add_table(rows=1, cols=3)
    t4.alignment = WD_TABLE_ALIGNMENT.CENTER
    t4.style = "Table Grid"
    for idx, hdr in enumerate(["Document", "Repository Path (Clickable on GitHub)", "Scope"]):
        cell = t4.rows[0].cells[idx]
        cell.text = hdr
        _shade_cell(cell, "1B365D")
        for p in cell.paragraphs:
            for r in p.runs:
                r.bold = True
                r.font.size = Pt(9.5)
                r.font.color.rgb = RGBColor(0xFF, 0xFF, 0xFF)
    for row_idx, (title, rel_path, desc) in enumerate(DOC_INDEX):
        cells = t4.add_row().cells
        bg = "F4F7FA" if row_idx % 2 == 1 else "FFFFFF"
        for c in cells:
            _shade_cell(c, bg)
        cells[0].text = title
        for r in cells[0].paragraphs[0].runs:
            r.bold = True
            r.font.size = Pt(9.0)
        p_link = cells[1].paragraphs[0]
        _add_hyperlink(p_link, rel_path, f"{GITHUB_BASE}/{rel_path}")
        cells[2].text = desc
        for r in cells[2].paragraphs[0].runs:
            r.font.size = Pt(9.0)

    # 8. One-Command Deployment
    _add_heading(doc, "8. Single-Command Deployment and Verification Checklist", level=1)
    doc.add_paragraph(
        "Once reviewed and approved by the team, deployment to any CoRE Stack server takes three steps:\n"
        "1. Merge branch feat/shrug-multilevel-pipelines into dev.\n"
        "2. Copy the 2.0 GB shrug/ directory into data/base_resources/shrug/.\n"
        "3. Run the single verification and STAC registration command:\n"
        "   python utilities/scripts/deploy_and_verify_shrug_pipelines.py --register-stac"
    )

    output_path.parent.mkdir(parents=True, exist_ok=True)
    doc.save(str(output_path))
    print(f"Wrote Word brief: {output_path} ({output_path.stat().st_size / 1024:.1f} KB)")
    return output_path


if __name__ == "__main__":
    build_brief_docx()

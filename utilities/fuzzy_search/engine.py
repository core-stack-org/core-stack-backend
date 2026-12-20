"""Unified Pan-India fuzzy, phonetic, alias, geospatial, and pipeline search engine."""

from __future__ import annotations

import math
import re
import time
from pathlib import Path
from typing import Any, Iterable, Sequence
from urllib.parse import urlencode

from utilities.location_codes import (
    build_core_stack_code,
    encode_digipin,
    encode_olc,
    format_digipin_display,
    haversine_km_and_bearing,
    shorten_olc,
)

from .gazetteer import (
    CORE_IN_MEMORY_TYPES,
    PanIndiaGazetteer,
    _build_bundle_for_entity,
    get_gazetteer,
)
from .normalizer import (
    NormalizedNameBundle,
    canonical_state_key,
    normalize_name_bundle,
    to_ascii,
)
from .query_parser import ParsedQuery, normalize_entity_type, parse_universal_query
from .scorer import (
    StringSimilarityResult,
    assign_confidence_and_margins,
    score_hybrid_candidate,
    score_string_similarity,
)

_NON_ALNUM_RE = re.compile(r"[^a-z0-9]+")

try:
    from rapidfuzz import fuzz as _rf_fuzz, process as _rf_process
except ImportError:  # pragma: no cover
    _rf_fuzz = None
    _rf_process = None


_DEFAULT_NEARBY_TYPES = (
    "village",
    "gram_panchayat",
    "pincode",
    "mws",
    "waterbody",
    "tehsil",
    "district",
    "state",
    "basin",
    "sub_basin",
)

_MULTILEVEL_PIPELINE_KEYS = (
    "pm25",
    "rwi",
    "viirs_nightlights",
    "vcf_forest",
    "secc_consumption",
    "economic_census",
)

_CONTAINMENT_SPECIFICITY_BONUS: dict[str, float] = {
    "waterbody": 9.5,
    "village": 9.0,
    "facility": 8.5,
    "gram_panchayat": 8.0,
    "mws": 7.5,
    "pincode": 6.5,
    "tehsil": 5.5,
    "district": 4.0,
    "sub_basin": 3.0,
    "basin": 2.0,
    "state": 1.0,
}


class AmbiguousLocationError(ValueError):
    """Raised when a place or admin scope query matches multiple plausible locations."""

    def __init__(
        self,
        message: str,
        *,
        candidates: Sequence[dict[str, Any]] = (),
    ) -> None:
        super().__init__(message)
        self.candidates: list[dict[str, Any]] = list(candidates)


def _destination_point(
    lat_deg: float,
    lon_deg: float,
    distance_km: float,
    bearing_deg: float,
) -> tuple[float, float]:
    """Compute spherical destination point (lat, lon) given start, distance_km, and bearing_deg."""

    r_earth = 6371.0088
    ang = float(distance_km) / r_earth
    brg = math.radians(float(bearing_deg))
    lat1 = math.radians(float(lat_deg))
    lon1 = math.radians(float(lon_deg))
    sin_lat2 = math.sin(lat1) * math.cos(ang) + math.cos(lat1) * math.sin(ang) * math.cos(brg)
    lat2 = math.asin(max(-1.0, min(1.0, sin_lat2)))
    lon2 = lon1 + math.atan2(
        math.sin(brg) * math.sin(ang) * math.cos(lat1),
        math.cos(ang) - math.sin(lat1) * math.sin(lat2),
    )
    lon2_deg = (math.degrees(lon2) + 540.0) % 360.0 - 180.0
    return (round(math.degrees(lat2), 6), round(lon2_deg, 6))


def _build_match_explanation(
    ent: dict[str, Any],
    match_meta: dict[str, Any],
    pq: ParsedQuery,
) -> str:
    """Build a concise deterministic explanation of why this candidate matched."""

    etype = str(ent.get("entity_type") or "place").replace("_", " ")
    name = str(ent.get("name") or ent.get("entity_id") or "")
    h_parts = [
        p
        for p in (
            ent.get("tehsil_name") if etype not in {"tehsil", "district", "state"} else None,
            ent.get("district_name") if etype not in {"district", "state"} else None,
            ent.get("state_name") if etype != "state" else None,
        )
        if p
    ]
    loc_ctx = f" in {', '.join(h_parts)}" if h_parts else ""
    method = str(match_meta.get("method") or "")
    tier = str(match_meta.get("tier") or "")

    if tier == "id_exact" or method == "id_lookup":
        return f"Exact {etype} ID match for '{pq.id_value or ent.get('entity_id')}'{loc_ctx}"
    if method == "location_code_exact":
        code_lbl = (pq.location_code or {}).get("display_code") or (pq.location_code or {}).get("canonical_code") or pq.raw_query
        return f"Exact location-code match ({code_lbl}) for {etype} '{name}'{loc_ctx}"
    if method == "polygon_containment":
        return f"Polygon contains query point ({pq.lat:.5f}, {pq.lon:.5f}){loc_ctx}" if (pq.lat is not None and pq.lon is not None) else f"Polygon contains query point{loc_ctx}"
    if method in {"bbox_containment", "nearest_bbox"}:
        label = "Bounding box contains query point" if method == "bbox_containment" else "Nearest bounding box to query point"
        return f"{label}{loc_ctx}"
    if match_meta.get("relative_phrase") and not pq.text_query:
        return str(match_meta["relative_phrase"])
    if method == "exact":
        return f"Exact {etype} match '{name}'{loc_ctx}"
    if method in {"alias_exact", "alias_compact"}:
        alias = match_meta.get("matched_alias")
        return f"Alias match ({alias}) for {etype} '{name}'{loc_ctx}" if alias else f"Alias match for {etype} '{name}'{loc_ctx}"
    if method == "indic_phonetic":
        return f"Phonetic match ('{pq.text_query}') -> {etype} '{name}'{loc_ctx}"
    if method in {"token_subset", "indic_fuzzy"}:
        return f"Fuzzy {etype} match ('{pq.text_query}' -> '{name}', score {match_meta.get('score')}){loc_ctx}"
    if method == "pipeline_intent":
        return f"Matched dataset/pipeline '{name}' from query intent"
    return f"Matched {etype} '{name}' via {method or 'search'}{loc_ctx}"


def _km_to_deg_box(lat: float, lon: float, radius_km: float) -> tuple[float, float, float, float]:
    r = max(float(radius_km), 0.1)
    dlat = r / 111.32
    cos_lat = max(math.cos(math.radians(float(lat))), 0.15)
    dlon = r / (111.32 * cos_lat)
    return (lon - dlon, lat - dlat, lon + dlon, lat + dlat)


def _expand_bbox(
    bbox: Sequence[float],
    *,
    factor: float = 1.5,
    min_pad_deg: float = 0.04,
    max_span_deg: float = 1.5,
) -> tuple[float, float, float, float]:
    minx, miny, maxx, maxy = (float(bbox[0]), float(bbox[1]), float(bbox[2]), float(bbox[3]))
    cx = (minx + maxx) * 0.5
    cy = (miny + maxy) * 0.5
    half_w = min(max_span_deg * 0.5, max((maxx - minx) * 0.5 * factor, (maxx - minx) * 0.5 + min_pad_deg))
    half_h = min(max_span_deg * 0.5, max((maxy - miny) * 0.5 * factor, (maxy - miny) * 0.5 + min_pad_deg))
    return (
        max(-180.0, cx - half_w),
        max(-90.0, cy - half_h),
        min(180.0, cx + half_w),
        min(90.0, cy + half_h),
    )


def _viewport_radius_km(
    view_bbox: Sequence[float] | None,
    lat: float | None,
    lon: float | None,
    zoom: float | None,
) -> float:
    if view_bbox is not None and len(view_bbox) == 4:
        minx, miny, maxx, maxy = (float(view_bbox[0]), float(view_bbox[1]), float(view_bbox[2]), float(view_bbox[3]))
        diag_km, _ = haversine_km_and_bearing(miny, minx, maxy, maxx)
        return max(1.5, min(120.0, diag_km * 0.5))
    if zoom is not None:
        z = float(zoom)
        if z >= 15.0:
            return 4.0
        if z >= 13.0:
            return 10.0
        if z >= 11.0:
            return 22.0
        if z >= 9.0:
            return 45.0
        return 80.0
    return 12.0


def _bbox_intersects(a: Sequence[float] | None, b: Sequence[float] | None) -> bool:
    if not a or not b or len(a) != 4 or len(b) != 4:
        return False
    return (
        float(a[2]) >= float(b[0])
        and float(a[0]) <= float(b[2])
        and float(a[3]) >= float(b[1])
        and float(a[1]) <= float(b[3])
    )


def _entity_in_bbox(ent: dict[str, Any], bbox: Sequence[float] | None) -> bool:
    if not bbox or len(bbox) != 4:
        return False
    eb = _entity_bbox(ent)
    if eb is not None:
        return _bbox_intersects(eb, bbox)
    clat = ent.get("centroid_lat")
    clon = ent.get("centroid_lon")
    if clat is not None and clon is not None:
        return _bbox_contains(bbox, float(clat), float(clon))
    c = ent.get("centroid")
    if isinstance(c, dict) and c.get("lat") is not None and c.get("lon") is not None:
        return _bbox_contains(bbox, float(c["lat"]), float(c["lon"]))
    return False


def _result_in_bbox(item: dict[str, Any], bbox: Sequence[float] | None) -> bool:
    if not bbox or len(bbox) != 4:
        return False
    rb = item.get("bbox")
    if rb and len(rb) == 4:
        return _bbox_intersects(rb, bbox)
    c = item.get("centroid")
    if isinstance(c, dict) and c.get("lat") is not None and c.get("lon") is not None:
        return _bbox_contains(bbox, float(c["lat"]), float(c["lon"]))
    return False


def _bbox_contains(bbox: Sequence[float] | None, lat: float, lon: float) -> bool:
    if not bbox or len(bbox) != 4:
        return False
    return float(bbox[0]) <= lon <= float(bbox[2]) and float(bbox[1]) <= lat <= float(bbox[3])


def _entity_bbox(ent: dict[str, Any]) -> tuple[float, float, float, float] | None:
    minx, miny, maxx, maxy = ent.get("minx"), ent.get("miny"), ent.get("maxx"), ent.get("maxy")
    if minx is None or miny is None or maxx is None or maxy is None:
        return None
    return (float(minx), float(miny), float(maxx), float(maxy))


def _compute_location_codes(
    ent: dict[str, Any],
    *,
    include_codes: bool,
    ref_lat: float | None = None,
    ref_lon: float | None = None,
) -> dict[str, Any]:
    if not include_codes:
        return {}
    clat = ent.get("centroid_lat")
    clon = ent.get("centroid_lon")
    if clat is None or clon is None:
        return {}
    lat_f = float(clat)
    lon_f = float(clon)
    olc = str(ent.get("olc") or "").strip()
    if len(olc) < 10:
        try:
            olc = encode_olc(lat_f, lon_f, code_length=10)
        except Exception:
            olc = ""
    dp = str(ent.get("digipin") or "").strip()
    if not dp:
        try:
            dp = encode_digipin(lat_f, lon_f, level=10, strict=False) or ""
        except Exception:
            dp = ""
    dp_disp = format_digipin_display(dp) if dp else ""
    if olc:
        rlat = float(ref_lat) if ref_lat is not None else lat_f
        rlon = float(ref_lon) if ref_lon is not None else lon_f
        try:
            olc_short = shorten_olc(olc, rlat, rlon, max_trim=4)
        except Exception:
            olc_short = olc
        try:
            cs_code = build_core_stack_code(
                olc,
                entity_type=ent.get("entity_type"),
                entity_id=ent.get("entity_id"),
            )
        except Exception:
            cs_code = ""
    else:
        olc_short = ""
        cs_code = ""

    return {
        "olc": olc or None,
        "olc_short": olc_short or None,
        "digipin": dp_disp or dp or None,
        "digipin_raw": dp or None,
        "core_stack_code": cs_code or None,
    }


def _build_entity_links(
    ent: dict[str, Any],
    *,
    olc: str | None = None,
) -> dict[str, Any]:
    etype = str(ent.get("entity_type") or "")
    eid = str(ent.get("entity_id") or "")
    st = str(ent.get("state_name") or "").strip()
    dt = str(ent.get("district_name") or "").strip()
    th = str(ent.get("tehsil_name") or "").strip()
    meta = ent.get("metadata") or {}

    dossier_params: dict[str, str] = {}
    if st and dt and th:
        dossier_params = {"state": st, "district": dt, "tehsil": th}
        if etype == "mws" and eid:
            dossier_params["mws_id"] = eid
        elif etype == "village" and meta.get("village_id") is not None:
            dossier_params["village_id"] = str(meta["village_id"])
    elif etype in {"state", "district", "gram_panchayat", "pincode", "basin", "sub_basin", "village"}:
        dossier_params = {"q": eid if meta.get("primary_shrid2") or etype == "pincode" else (ent.get("name") or eid)}
        if st:
            dossier_params["state"] = st
        if dt:
            dossier_params["district"] = dt
    elif olc:
        dossier_params = {"code": olc}

    dossier_url = (
        f"/api/v2/place_dossier/?{urlencode(dossier_params)}"
        if dossier_params
        else "/api/v2/place_dossier/"
    )

    exp_params: dict[str, str] = {}
    if st:
        exp_params["state"] = st
    if dt:
        exp_params["district"] = dt
    if th:
        exp_params["tehsil"] = th
    if olc:
        exp_params["code"] = olc
    explore_url = (
        f"https://explorer.core-stack.org/explore_data?{urlencode(exp_params)}"
        if exp_params
        else "https://explorer.core-stack.org/explore_data"
    )

    kyl_params = dict(exp_params)
    if etype == "mws" and eid:
        kyl_params["mws_id"] = eid
    kyl_url = (
        f"https://explorer.core-stack.org/kyl?{urlencode(kyl_params)}"
        if kyl_params
        else "https://explorer.core-stack.org/kyl"
    )

    pipeline_urls = {
        key: f"/api/v1/generate_{key}/"
        for key in _MULTILEVEL_PIPELINE_KEYS
    }
    links_out: dict[str, Any] = {
        "place_dossier_url": dossier_url,
        "explore_data_url": explore_url,
        "kyl_dashboard_url": kyl_url,
        "pipeline_urls": pipeline_urls,
    }
    if etype == "waterbody" and st and dt and th and eid:
        wb_params = {"state": st, "district": dt, "tehsil": th, "uid": eid}
        links_out["waterbody_data_url"] = (
            f"/api/v2/get_waterbodies_data_by_admin/?{urlencode(wb_params)}"
        )
        links_out["waterbody_geometries_url"] = (
            f"/api/v2/get_waterbody_geometries/?{urlencode({**wb_params, 'include_codes': 'true'})}"
        )
    return links_out


def _format_entity_result(
    ent: dict[str, Any],
    *,
    match_meta: dict[str, Any],
    include_codes: bool,
    ref_lat: float | None = None,
    ref_lon: float | None = None,
) -> dict[str, Any]:
    etype = str(ent.get("entity_type") or "")
    clat = ent.get("centroid_lat")
    clon = ent.get("centroid_lon")
    bbox = _entity_bbox(ent)
    loc_codes = _compute_location_codes(
        ent,
        include_codes=include_codes,
        ref_lat=ref_lat,
        ref_lon=ref_lon,
    )
    olc = loc_codes.get("olc") if loc_codes else (ent.get("olc") or None)
    links = _build_entity_links(ent, olc=olc)
    return {
        "entity_type": etype,
        "entity_id": ent.get("entity_id"),
        "name": ent.get("name"),
        "display_title": ent.get("display_title") or ent.get("name"),
        "hierarchy": {
            "state": ent.get("state_name") or None,
            "district": ent.get("district_name") or None,
            "tehsil": ent.get("tehsil_name") or None,
            "gp": ent.get("gp_name") or None,
            "village": ent.get("name") if etype == "village" else None,
        },
        "centroid": (
            {"lat": round(float(clat), 6), "lon": round(float(clon), 6)}
            if clat is not None and clon is not None
            else None
        ),
        "bbox": [round(v, 6) for v in bbox] if bbox is not None else None,
        "location_codes": loc_codes,
        "match_meta": match_meta,
        "links": links,
        "metadata": ent.get("metadata") or {},
    }


def _prefilter_core_candidates(
    q_bundle: NormalizedNameBundle,
    core_pairs: Sequence[tuple[dict[str, Any], NormalizedNameBundle]],
    *,
    max_keep: int = 80,
) -> list[tuple[dict[str, Any], NormalizedNameBundle]]:
    """Fast 2-stage RAM screen over ~5.5k core admin/basin/pipeline entities."""

    if len(core_pairs) <= max_keep:
        return list(core_pairs)

    q_variants = set(q_bundle.variants) | ({q_bundle.norm_name} if q_bundle.norm_name else set())
    q_comp = q_bundle.compact_key
    q_comp_set = {_NON_ALNUM_RE.sub("", v) for v in q_variants if v}
    if q_comp:
        q_comp_set.add(q_comp)
    q_phon = q_bundle.phonetic_key
    q_phon_set = {q_phon} if q_phon else set()
    q_cons = q_bundle.consonant_key
    q_cons4 = q_cons[:4] if len(q_cons) >= 4 else ""
    q_tokens = set(q_bundle.norm_name.split())
    q_norm = q_bundle.norm_name
    q_len = len(q_comp)

    tier1: list[tuple[dict[str, Any], NormalizedNameBundle]] = []
    seen_ids: set[int] = set()
    remaining_indices: list[int] = []
    remaining_norms: list[str] = []

    for idx, (ent, bnd) in enumerate(core_pairs):
        if bnd.is_generic:
            continue
        if (
            bnd.compact_key in q_comp_set
            or bnd.phonetic_key in q_phon_set
            or (q_cons and bnd.consonant_key == q_cons)
            or (q_cons4 and bnd.consonant_key.startswith(q_cons4))
            or any(v in q_variants for v in bnd.variants)
        ):
            tier1.append((ent, bnd))
            seen_ids.add(id(ent))
            continue

        if q_tokens and any(tok in q_tokens for tok in bnd.norm_name.split()):
            tier1.append((ent, bnd))
            seen_ids.add(id(ent))
            continue

        c_len = len(bnd.compact_key)
        if q_len and abs(c_len - q_len) <= 4:
            remaining_indices.append(idx)
            remaining_norms.append(bnd.norm_name)

    out = list(tier1)
    if _rf_process is not None and _rf_fuzz is not None and q_norm and remaining_norms:
        hits = _rf_process.extract(
            q_norm,
            remaining_norms,
            scorer=_rf_fuzz.ratio,
            score_cutoff=60.0,
            limit=max_keep,
        )
        for _match_str, _sc, pos in hits:
            ent, bnd = core_pairs[remaining_indices[pos]]
            if id(ent) not in seen_ids:
                out.append((ent, bnd))
                seen_ids.add(id(ent))
    elif q_comp:
        q_pref = q_comp[:2]
        for pos in remaining_indices:
            ent, bnd = core_pairs[pos]
            if bnd.compact_key.startswith(q_pref) and id(ent) not in seen_ids:
                out.append((ent, bnd))
                seen_ids.add(id(ent))
                if len(out) >= len(tier1) + max_keep:
                    break
    return out


def _resolve_state_key_hint(gaz: PanIndiaGazetteer, state_hint: str | None) -> str | None:
    if not state_hint:
        return None
    ck = canonical_state_key(state_hint)
    qb = normalize_name_bundle(state_hint, include_state_abbreviations=True)
    for ent, bnd in gaz.core_candidates(types=("state",)):
        if ent.get("state_key") == ck:
            return ck
        if score_string_similarity(qb, bnd).score >= 88.0:
            return ent.get("state_key") or None
    return ck or None


_STOPWORDS = frozenset(
    {
        "in", "of", "the", "and", "for", "by", "with", "to", "a", "an", "per", "on", "at",
        "km", "from", "near", "within", "around", "not", "all", "are", "was", "has", "have",
        "map", "maps", "data", "layer", "layers", "index", "area", "areas", "site", "info",
        "name", "code", "type", "rate", "mean", "avg", "sum", "min", "max", "std", "pct",
        "year", "years", "total", "count", "ratio", "level", "value", "unit", "units",
        "state", "district", "block", "tehsil", "village", "http", "https", "www", "com",
        "org", "gov", "url", "link", "phc", "chc", "csc", "pds", "atm",
    }
)


def _match_pipelines(
    gaz: PanIndiaGazetteer,
    pq: ParsedQuery,
    *,
    resolved_top_entity: dict[str, Any] | None = None,
    include_codes: bool = False,
) -> list[dict[str, Any]]:
    """Return matching dataset/pipeline definitions with ready-to-run sample endpoints."""

    # Skip pipeline matching for pure ID / coordinate / spatial / postal address / URL lookups
    if pq.intent == "unsupported_url" or re.match(r"^\s*https?://", str(pq.raw_query or ""), re.IGNORECASE):
        return []
    if not pq.pipeline_hint and (
        pq.query_kind
        in {
            "coordinates",
            "location_code",
            "domain_id",
            "spatial_phrase",
            "short_map_url",
            "postal_address",
        }
        or ("facility" in pq.type_hints)
    ):
        if "pipeline" not in pq.explicit_types and "pipeline" not in pq.type_hints:
            return []

    pipe_pairs = gaz.core_candidates(types=("pipeline",))
    if not pipe_pairs:
        return []

    sample_scope: dict[str, Any] = {}
    if resolved_top_entity:
        h = resolved_top_entity.get("hierarchy") or {}
        if h.get("state"):
            sample_scope["state_name"] = h["state"]
        if h.get("district"):
            sample_scope["district_name"] = h["district"]
        if h.get("tehsil"):
            sample_scope["tehsil_name"] = h["tehsil"]

    scored: list[dict[str, Any]] = []
    q_text = pq.pipeline_hint or pq.text_query or pq.raw_query
    qb = normalize_name_bundle(q_text) if q_text else None
    q_tokens = {
        tok
        for tok in re.findall(r"[a-z0-9.]+", to_ascii(pq.text_query or pq.raw_query).lower())
        if len(tok) >= 3 and tok not in _STOPWORDS
    }

    for ent, bnd in pipe_pairs:
        meta = ent.get("metadata") or {}
        pipe_key = str(meta.get("pipeline_key") or ent.get("entity_id") or "")
        hint_match = bool(pq.pipeline_hint and pipe_key == pq.pipeline_hint)
        if hint_match:
            sim = StringSimilarityResult(100.0, "exact", "pipeline_intent", auto_eligible=True)
        elif qb is not None and qb.norm_name:
            aliases_low = str(ent.get("aliases_text") or "").lower()
            alias_tokens = {
                tok
                for tok in re.findall(r"[a-z0-9.]+", aliases_low)
                if len(tok) >= 3 and tok not in _STOPWORDS
            }
            name_low = str(ent.get("name") or "").lower()
            overlap = q_tokens & alias_tokens
            has_tok = bool(overlap) or (len(qb.norm_name) >= 3 and qb.norm_name in name_low)
            if not has_tok and "pipeline" not in pq.explicit_types:
                continue
            sim = score_string_similarity(qb, bnd)
            if overlap and sim.score < 85.0:
                kw_score = min(92.0, 68.0 + 8.0 * len(overlap))
                sim = StringSimilarityResult(
                    kw_score, "keyword", "keyword_overlap", auto_eligible=False
                )
        else:
            continue

        if not hint_match and sim.score < 70.0:
            continue

        ep = meta.get("endpoint") or (
            f"/api/v1/generate_{pipe_key}/"
            if meta.get("kind") in {"multilevel", "shrug_multilevel"}
            else "/api/v2/data_catalog/"
        )
        scored.append(
            {
                "pipeline_key": pipe_key,
                "entity_id": ent.get("entity_id"),
                "name": ent.get("name"),
                "display_title": ent.get("display_title"),
                "kind": meta.get("kind"),
                "endpoint": ep,
                "method": meta.get("method") or ("POST" if str(ep).startswith("/api/v1/generate_") else "GET"),
                "sample_payload": dict(sample_scope) if sample_scope else {},
                "score": round(sim.score, 3),
                "match_method": sim.method,
                "auto_eligible": bool(sim.auto_eligible),
            }
        )

    scored.sort(key=lambda r: (-float(r["score"]), str(r["name"])))
    return scored[:10]


def _resolve_point_containment(
    gaz: PanIndiaGazetteer,
    lat: float,
    lon: float,
    *,
    allowed_types: Sequence[str] | None,
    pq: ParsedQuery,
    limit: int,
    include_codes: bool,
) -> list[dict[str, Any]]:
    """Find containing admin polygons, basins, villages, GPs, MWS, waterbodies, pincodes at (lat, lon)."""

    type_set = set(allowed_types) if allowed_types else None
    candidates: list[dict[str, Any]] = []
    seen_keys: set[tuple[str, str]] = set()
    exact_code_keys: set[tuple[str, str]] = set()

    def _add(ent: dict[str, Any]) -> None:
        if type_set and ent["entity_type"] not in type_set:
            return
        k = (str(ent["entity_type"]), str(ent["entity_id"]))
        if k not in seen_keys:
            seen_keys.add(k)
            candidates.append(ent)

    code_bbox: tuple[float, float, float, float] | None = None
    is_coarse_code = False
    if pq.location_code:
        raw_cb = pq.location_code.get("bbox")
        if isinstance(raw_cb, (list, tuple)) and len(raw_cb) == 4:
            code_bbox = (float(raw_cb[0]), float(raw_cb[1]), float(raw_cb[2]), float(raw_cb[3]))
        is_coarse_code = bool(pq.location_code.get("is_coarse"))
        scheme = str(pq.location_code.get("scheme") or "").lower()
        canon_code = str(pq.location_code.get("canonical_code") or "").strip()
        if canon_code and scheme in {"olc", "digipin"}:
            code_hits = gaz.lookup_by_location_code(
                olc=canon_code if scheme == "olc" else None,
                digipin=canon_code if scheme == "digipin" else None,
                prefix=is_coarse_code,
                types=allowed_types,
                limit=max(limit * 2, 50),
            )
            for ch in code_hits:
                _add(ch)
                if not is_coarse_code:
                    exact_code_keys.add((str(ch["entity_type"]), str(ch["entity_id"])))

    # 1. Core admin + basins containing point (or intersecting coarse code cell)
    for ent, _bnd in gaz.core_candidates():
        if ent["entity_type"] == "pipeline":
            continue
        bbox = _entity_bbox(ent)
        if _bbox_contains(bbox, lat, lon) or (code_bbox is not None and _bbox_intersects(bbox, code_bbox)):
            _add(ent)

    # 2. Large SQLite / runtime entities touching decoded code cell (or exact point, expanding slightly if empty)
    large_types = [t for t in type_set if t not in CORE_IN_MEMORY_TYPES and t != "facility"] if type_set else None
    search_box = code_bbox if code_bbox is not None else (lon, lat, lon, lat)
    if large_types is None or large_types:
        for ent in gaz.query_spatial(search_box, types=large_types, limit=120, center=(lat, lon)):
            _add(ent)
        if not any(e["entity_type"] == "village" for e in candidates):
            eps = 0.015
            for ent in gaz.query_spatial(
                (lon - eps, lat - eps, lon + eps, lat + eps),
                types=large_types,
                limit=60,
                center=(lat, lon),
            ):
                _add(ent)

    # Disambiguate overlapping village bounding boxes with exact GPKG WKB covers() when >1
    village_cands = [e for e in candidates if e["entity_type"] == "village"]
    verified_fids: set[int] = set()
    if len(village_cands) > 1 or (
        len(village_cands) == 1 and not _bbox_contains(_entity_bbox(village_cands[0]), lat, lon)
    ):
        verified_fids = gaz.verify_point_village_fids(lat, lon)

    # Optional facilities inside coarse DIGIPIN / explicit facility request
    if (type_set and "facility" in type_set) or pq.facility_subtype_hint:
        qbox = pq.bbox if (pq.bbox is not None) else _km_to_deg_box(lat, lon, pq.radius_km or 2.0)
        for fac in gaz.query_facilities(
            bbox=qbox,
            subtype_hint=pq.facility_subtype_hint,
            limit=100,
        ):
            _add(fac)

    anchor_lbl = None
    if pq.location_code:
        anchor_lbl = pq.location_code.get("display_code") or pq.location_code.get("canonical_code")

    scored: list[dict[str, Any]] = []
    for ent in candidates:
        etype = ent["entity_type"]
        eid_s = str(ent.get("entity_id") or "")
        bbox = _entity_bbox(ent)
        inside_bbox = _bbox_contains(bbox, lat, lon)
        inside_cell = bool(code_bbox is not None and _entity_in_bbox(ent, code_bbox))
        is_exact_code = (etype, eid_s) in exact_code_keys
        meta = ent.get("metadata") or {}
        fid = meta.get("fid")
        is_verified_village = etype == "village" and fid is not None and int(fid) in verified_fids

        # Base containment score so exact code hits and verified smallest enclosing units rank first
        spec_bonus = _CONTAINMENT_SPECIFICITY_BONUS.get(etype, 2.0)
        if is_verified_village:
            spec_bonus += 6.0
        elif etype == "village" and verified_fids and not is_verified_village:
            spec_bonus -= 5.0
        if not inside_bbox and not inside_cell and not is_exact_code:
            spec_bonus -= 4.0

        if is_exact_code:
            # Fine-grained asset (waterbody, MWS, village, facility) whose exact OLC/DIGIPIN was queried
            code_base = 112.0 + spec_bonus if etype in {"waterbody", "mws", "village", "facility"} else 96.0 + spec_bonus
            sim_res = StringSimilarityResult(
                code_base,
                "exact",
                "location_code_exact",
                auto_eligible=True,
            )
        else:
            cell_boost = 5.0 if (inside_cell and not inside_bbox and etype == "waterbody") else 0.0
            sim_res = StringSimilarityResult(
                90.0 + spec_bonus + cell_boost,
                "exact" if is_verified_village else "spatial",
                "polygon_containment"
                if is_verified_village
                else ("bbox_containment" if (inside_bbox or inside_cell) else "nearest_bbox"),
                auto_eligible=True,
            )

        res_meta = score_hybrid_candidate(
            name_sim=sim_res,
            entity_type=etype,
            entity_name=str(ent.get("name") or ""),
            candidate_state=ent.get("state_name"),
            candidate_district=ent.get("district_name"),
            candidate_tehsil=ent.get("tehsil_name"),
            candidate_lat=ent.get("centroid_lat"),
            candidate_lon=ent.get("centroid_lon"),
            candidate_bbox=bbox,
            query_lat=lat,
            query_lon=lon,
            radius_km=pq.radius_km,
            anchor_label=anchor_lbl,
            pasteable_code=pq.location_code.get("canonical_code") if pq.location_code else None,
            digipin_display=pq.location_code.get("display_code") if (pq.location_code and pq.location_code.get("scheme") == "digipin") else None,
            typed_query=True,
        )
        scored.append(
            {
                "entity_type": etype,
                "entity_id": ent.get("entity_id"),
                "name": ent.get("name"),
                "match_meta": res_meta,
                "_ent": ent,
            }
        )

    assign_confidence_and_margins(scored)
    return [
        _format_entity_result(
            row["_ent"],
            match_meta=row["match_meta"],
            include_codes=include_codes,
            ref_lat=lat,
            ref_lon=lon,
        )
        for row in scored[:limit]
    ]


def search_nearby(
    lat: float,
    lon: float,
    *,
    radius_km: float = 10.0,
    q: str | None = None,
    types: Iterable[str] | str | None = None,
    limit: int = 25,
    include_codes: bool = True,
    gazetteer_path: str | Path | None = None,
    anchor_label: str | None = None,
    facility_subtype_hint: str | None = None,
) -> list[dict[str, Any]]:
    """Return geospatial entities within radius_km of (lat, lon), ordered by distance/relevance."""

    gaz = get_gazetteer(gazetteer_path)
    lat_f = float(lat)
    lon_f = float(lon)
    r_km = max(float(radius_km or 10.0), 0.1)
    qbox = _km_to_deg_box(lat_f, lon_f, r_km)

    req_types: tuple[str, ...] = ()
    if types:
        if isinstance(types, str):
            req_types = tuple(
                t for t in (normalize_entity_type(x) for x in types.split(",")) if t
            )
        else:
            req_types = tuple(
                t for t in (normalize_entity_type(str(x)) for x in types) if t
            )

    sub_hint = facility_subtype_hint
    text_filter = str(q or "").strip()
    if text_filter and not sub_hint:
        pq_tmp = parse_universal_query(text_filter, types=req_types or None)
        if not req_types and pq_tmp.type_hints:
            req_types = pq_tmp.type_hints
        sub_hint = pq_tmp.facility_subtype_hint
        text_filter = pq_tmp.text_query

    effective_types = req_types or _DEFAULT_NEARBY_TYPES
    type_set = set(effective_types)

    raw_cands: list[dict[str, Any]] = []
    seen: set[tuple[str, str]] = set()

    def _add_all(items: Sequence[dict[str, Any]]) -> None:
        for ent in items:
            k = (str(ent["entity_type"]), str(ent["entity_id"]))
            if k not in seen:
                seen.add(k)
                raw_cands.append(ent)

    if "facility" in type_set or sub_hint:
        _add_all(
            gaz.query_facilities(
                bbox=qbox,
                subtype_hint=sub_hint,
                name_filter=text_filter if len(text_filter) >= 3 else None,
                limit=600,
            )
        )

    non_fac = [t for t in effective_types if t != "facility"]
    if non_fac:
        _add_all(gaz.query_spatial(qbox, types=non_fac, limit=500, center=(lat_f, lon_f)))
        core_hits = []
        for ent, _bnd in gaz.core_candidates(types=non_fac):
            eb = _entity_bbox(ent)
            if eb is not None:
                if eb[2] >= qbox[0] and eb[0] <= qbox[2] and eb[3] >= qbox[1] and eb[1] <= qbox[3]:
                    core_hits.append(ent)
        _add_all(core_hits)

    qb = normalize_name_bundle(text_filter) if text_filter else None
    scored: list[dict[str, Any]] = []
    for ent in raw_cands:
        clat = ent.get("centroid_lat")
        clon = ent.get("centroid_lon")
        if clat is None or clon is None:
            continue
        dist_km, _brg = haversine_km_and_bearing(lat_f, lon_f, float(clat), float(clon))
        if dist_km > r_km:
            # Allow containing admin/basin if explicit center lies slightly farther
            bbox = _entity_bbox(ent)
            if not (ent["entity_type"] in {"state", "district", "tehsil", "basin", "sub_basin"} and _bbox_contains(bbox, lat_f, lon_f)):
                continue

        name_sim: StringSimilarityResult | None = None
        if qb is not None and qb.norm_name:
            eb = normalize_name_bundle(str(ent.get("name") or ""))
            name_sim = score_string_similarity(qb, eb)
            if name_sim.score < 70.0 and ent["entity_type"] != "facility":
                continue

        meta = score_hybrid_candidate(
            name_sim=name_sim,
            entity_type=ent["entity_type"],
            entity_name=str(ent.get("name") or ""),
            candidate_state=ent.get("state_name"),
            candidate_district=ent.get("district_name"),
            candidate_tehsil=ent.get("tehsil_name"),
            candidate_lat=float(clat),
            candidate_lon=float(clon),
            candidate_bbox=_entity_bbox(ent),
            query_lat=lat_f,
            query_lon=lon_f,
            radius_km=r_km,
            anchor_label=anchor_label,
            typed_query=True,
        )
        # Ensure score & proximity monotonically agree when pure radial search without text filter
        if qb is None or not qb.norm_name:
            meta["score"] = round(
                max(0.0, 100.0 - (dist_km / max(r_km, 1.0)) * 45.0),
                3,
            )
            meta["name_score"] = 100.0
            meta["auto_eligible"] = True
        scored.append(
            {
                "entity_type": ent.get("entity_type"),
                "entity_id": ent.get("entity_id"),
                "name": ent.get("name"),
                "match_meta": meta,
                "_ent": ent,
            }
        )

    assign_confidence_and_margins(scored)
    return [
        _format_entity_result(
            row["_ent"],
            match_meta=row["match_meta"],
            include_codes=include_codes,
            ref_lat=lat_f,
            ref_lon=lon_f,
        )
        for row in scored[:limit]
    ]


def _resolve_text_candidates(
    gaz: PanIndiaGazetteer,
    pq: ParsedQuery,
    *,
    allowed_types: Sequence[str] | None,
    limit: int,
    include_codes: bool,
    effective_clip_bbox: tuple[float, float, float, float] | None = None,
    effective_view_bbox: tuple[float, float, float, float] | None = None,
    effective_bias_lat: float | None = None,
    effective_bias_lon: float | None = None,
) -> list[dict[str, Any]]:
    """Score text/hierarchy/alias/phonetic candidates across core RAM + SQLite + runtime overlay."""

    type_set = set(allowed_types) if allowed_types else None
    qb = pq.name_bundle
    if qb is None or not qb.norm_name:
        return []

    use_soft_hier = bool(pq.soft_scope and not pq.has_inline_hierarchy)
    clip_box = effective_clip_bbox if effective_clip_bbox is not None else pq.bbox
    view_box = effective_view_bbox if effective_view_bbox is not None else pq.view_bbox
    b_lat = effective_bias_lat if effective_bias_lat is not None else pq.bias_lat
    b_lon = effective_bias_lon if effective_bias_lon is not None else pq.bias_lon
    if pq.search_scope == "india":
        view_box = None
        b_lat = None
        b_lon = None

    raw_pairs: list[tuple[dict[str, Any], NormalizedNameBundle]] = []
    seen_pk: set[tuple[str, str, int]] = set()

    # 1. Core admin / basin / pipeline entities in RAM
    core_wanted = [t for t in CORE_IN_MEMORY_TYPES if not type_set or t in type_set]
    if core_wanted:
        core_pool = gaz.core_candidates(types=core_wanted)
        for ent, bnd in _prefilter_core_candidates(qb, core_pool):
            k = (str(ent["entity_type"]), str(ent["entity_id"]), int(ent["pk"]))
            if k not in seen_pk:
                seen_pk.add(k)
                raw_pairs.append((ent, bnd))

    # 2. Large SQLite entities (GPs, villages, pincodes, MWS, waterbodies)
    state_filter_key = (
        None
        if use_soft_hier
        else (_resolve_state_key_hint(gaz, pq.state_hint) if pq.state_hint else None)
    )
    large_types = [t for t in type_set if t not in CORE_IN_MEMORY_TYPES and t != "facility"] if type_set else None
    if large_types is None or large_types:
        for ent in gaz.query_large_by_name(
            qb,
            types=large_types,
            state_key=state_filter_key,
            limit=240,
        ):
            k = (str(ent["entity_type"]), str(ent["entity_id"]), int(ent["pk"]))
            if k not in seen_pk:
                seen_pk.add(k)
                raw_pairs.append((ent, _build_bundle_for_entity(ent)))

    # 2b. R-tree viewport & nearby surroundings candidate union (guarantees 100% local recall for common names)
    local_recall_box: tuple[float, float, float, float] | None = None
    if clip_box is not None:
        local_recall_box = clip_box
    elif view_box is not None:
        local_recall_box = _expand_bbox(view_box, factor=1.5, min_pad_deg=0.05, max_span_deg=1.5)
    elif b_lat is not None and b_lon is not None and (
        (pq.zoom is not None and pq.zoom >= 9.0) or pq.search_scope in {"view", "nearby"}
    ):
        r_km = _viewport_radius_km(None, b_lat, b_lon, pq.zoom) * 1.5
        local_recall_box = _km_to_deg_box(b_lat, b_lon, min(r_km, 75.0))

    if local_recall_box is not None:
        span_lon = float(local_recall_box[2]) - float(local_recall_box[0])
        span_lat = float(local_recall_box[3]) - float(local_recall_box[1])
        if span_lon <= 1.6 and span_lat <= 1.6 and (large_types is None or large_types):
            for ent in gaz.query_spatial(local_recall_box, types=large_types, limit=600):
                k = (str(ent["entity_type"]), str(ent["entity_id"]), int(ent["pk"]))
                if k not in seen_pk:
                    seen_pk.add(k)
                    raw_pairs.append((ent, _build_bundle_for_entity(ent)))

    # 3. Runtime large overlay
    for ent, bnd in gaz.runtime_large_candidates(types=large_types):
        k = (str(ent["entity_type"]), str(ent["entity_id"]), int(ent["pk"]))
        if k not in seen_pk:
            seen_pk.add(k)
            raw_pairs.append((ent, bnd))

    # 4. Local facilities matching text query inside viewport / nearby / explicit facility request
    want_local_fac = (
        (type_set is not None and "facility" in type_set)
        or (
            type_set is None
            and local_recall_box is not None
            and (
                (pq.zoom is not None and pq.zoom >= 11.0)
                or pq.search_scope in {"view", "nearby"}
                or view_box is not None
            )
            and len(qb.compact_key) >= 3
        )
    )
    if want_local_fac:
        qbox = local_recall_box or clip_box
        if qbox is None and b_lat is not None and b_lon is not None:
            qbox = _km_to_deg_box(b_lat, b_lon, pq.radius_km or 20.0)
        if qbox is not None and (float(qbox[2]) - float(qbox[0])) <= 1.6 and (float(qbox[3]) - float(qbox[1])) <= 1.6:
            for fac in gaz.query_facilities(
                bbox=qbox,
                subtype_hint=pq.facility_subtype_hint,
                name_filter=pq.text_query,
                limit=150,
            ):
                k = (str(fac["entity_type"]), str(fac["entity_id"]), int(fac["pk"]))
                if k not in seen_pk:
                    seen_pk.add(k)
                    raw_pairs.append((fac, normalize_name_bundle(str(fac.get("name") or ""))))

    typed_query = bool(pq.explicit_types or pq.type_hints)
    scored: list[dict[str, Any]] = []
    for ent, merged in raw_pairs:
        sim = score_string_similarity(qb, merged)
        if sim.score < 58.0:
            continue
        if sim.method == "edit_distance_capped" and (
            view_box is not None or clip_box is not None or local_recall_box is not None
        ):
            continue

        boost = 0.0
        if ent["entity_type"] in pq.type_hints:
            boost += 1.5
        if pq.query_kind == "pipeline_intent" and ent["entity_type"] in {"district", "tehsil", "state"}:
            boost += 1.0
        if ent.get("centroid_lat") is not None and ent.get("centroid_lon") is not None:
            boost += 0.3

        meta = score_hybrid_candidate(
            name_sim=sim,
            entity_type=ent["entity_type"],
            entity_name=str(ent.get("name") or ""),
            candidate_state=ent.get("state_name"),
            candidate_district=ent.get("district_name"),
            candidate_tehsil=ent.get("tehsil_name"),
            candidate_lat=ent.get("centroid_lat"),
            candidate_lon=ent.get("centroid_lon"),
            candidate_bbox=_entity_bbox(ent),
            requested_state=pq.state_hint,
            requested_district=pq.district_hint,
            requested_tehsil=pq.tehsil_hint,
            hierarchy_parts=pq.hierarchy_parts,
            query_lat=pq.lat,
            query_lon=pq.lon,
            query_bbox=clip_box,
            view_bbox=view_box,
            radius_km=pq.radius_km,
            bias_lat=b_lat,
            bias_lon=b_lon,
            zoom=pq.zoom,
            soft_hierarchy=use_soft_hier,
            typed_query=typed_query,
            priority_boost=boost,
        )
        if clip_box is not None and not _entity_in_bbox(ent, clip_box):
            continue
        if meta["score"] < 55.0:
            continue
        scored.append(
            {
                "entity_type": ent.get("entity_type"),
                "entity_id": ent.get("entity_id"),
                "name": ent.get("name"),
                "match_meta": meta,
                "_ent": ent,
            }
        )

    assign_confidence_and_margins(scored)
    return [
        _format_entity_result(
            row["_ent"],
            match_meta=row["match_meta"],
            include_codes=include_codes,
            ref_lat=b_lat,
            ref_lon=b_lon,
        )
        for row in scored[:limit]
    ]


def _make_locality_resolver(gaz: PanIndiaGazetteer):
    def _resolver(locality_text: str) -> tuple[float, float, str] | None:
        sub_pq = parse_universal_query(locality_text)
        cands = _resolve_text_candidates(
            gaz,
            sub_pq,
            allowed_types=("state", "district", "tehsil", "gram_panchayat", "village", "pincode"),
            limit=3,
            include_codes=False,
        )
        for cand in cands:
            c = cand.get("centroid")
            if c and c.get("lat") is not None and c.get("lon") is not None:
                return float(c["lat"]), float(c["lon"]), str(cand.get("display_title") or cand.get("name") or locality_text)
        return None

    return _resolver


def search_anything(
    q: str = "",
    *,
    types: Iterable[str] | str | None = None,
    state: str | None = None,
    district: str | None = None,
    tehsil: str | None = None,
    near: str | None = None,
    lat: float | None = None,
    lon: float | None = None,
    radius_km: float | None = None,
    bbox: Any = None,
    view_bbox: Any = None,
    bias_lat: float | None = None,
    bias_lon: float | None = None,
    zoom: int | float | None = None,
    search_scope: str | None = None,
    soft_scope: bool = False,
    limit: int = 15,
    include_codes: bool = True,
    include_nearby: bool = True,
    gazetteer_path: str | Path | None = None,
) -> dict[str, Any]:
    """Universal CoRE Stack search across places, codes, coordinates, IDs, and pipelines."""

    t0 = time.perf_counter()
    limit_n = max(1, min(int(limit or 15), 200))
    gaz = get_gazetteer(gazetteer_path)
    loc_resolver = _make_locality_resolver(gaz)

    pq = parse_universal_query(
        q,
        lat=lat,
        lon=lon,
        near=near,
        radius_km=radius_km,
        bbox=bbox,
        view_bbox=view_bbox,
        state=state,
        district=district,
        tehsil=tehsil,
        types=types,
        bias_lat=bias_lat,
        bias_lon=bias_lon,
        zoom=zoom,
        search_scope=search_scope,
        soft_scope=soft_scope,
        locality_resolver=loc_resolver,
    )

    eff_view_bbox = None if pq.search_scope == "india" else pq.view_bbox
    eff_bias_lat = None if pq.search_scope == "india" else pq.bias_lat
    eff_bias_lon = None if pq.search_scope == "india" else pq.bias_lon

    effective_clip_bbox: tuple[float, float, float, float] | None = pq.bbox
    if effective_clip_bbox is None and pq.search_scope == "view":
        if eff_view_bbox is not None:
            effective_clip_bbox = eff_view_bbox
        elif eff_bias_lat is not None and eff_bias_lon is not None:
            effective_clip_bbox = _km_to_deg_box(
                eff_bias_lat,
                eff_bias_lon,
                _viewport_radius_km(None, eff_bias_lat, eff_bias_lon, pq.zoom),
            )
    elif effective_clip_bbox is None and pq.search_scope == "nearby":
        if eff_view_bbox is not None:
            effective_clip_bbox = _expand_bbox(eff_view_bbox, factor=1.75, min_pad_deg=0.08, max_span_deg=1.5)
        elif eff_bias_lat is not None and eff_bias_lon is not None:
            r_nb = max(8.0, min(35.0, _viewport_radius_km(None, eff_bias_lat, eff_bias_lon, pq.zoom) * 1.75))
            effective_clip_bbox = _km_to_deg_box(eff_bias_lat, eff_bias_lon, r_nb)

    # Determine type filter: explicit types strictly filter; implicit hints guide/narrow
    if pq.explicit_types:
        active_types: tuple[str, ...] | None = pq.explicit_types
    elif pq.type_hints and ("facility" in pq.type_hints or pq.near_query or pq.viewport_anchored):
        active_types = pq.type_hints
    elif pq.type_hints and pq.query_kind in {"name", "admin_hierarchy"}:
        active_types = pq.type_hints
    else:
        active_types = None

    results: list[dict[str, Any]] = []
    nearby: list[dict[str, Any]] = []
    resolved_anchor: dict[str, Any] | None = None
    offset_point: dict[str, Any] | None = None

    # 0. Shortened map URLs cannot be expanded offline — surface clear warning immediately
    if pq.query_kind == "short_map_url":
        parsed_dict = pq.to_dict()
        if zoom is not None:
            parsed_dict["zoom"] = zoom
        return {
            "parsed_query": parsed_dict,
            "results": [],
            "nearby": [],
            "pipeline_matches": [],
            "elapsed_ms": round((time.perf_counter() - t0) * 1000.0, 2),
        }

    # 1. Domain ID lookup
    if pq.query_kind == "domain_id" and pq.id_value:
        id_types = pq.explicit_types or (pq.type_hints if pq.type_hints else None)
        if pq.id_kind == "bare_6digit":
            id_types = pq.explicit_types or None
        hits = gaz.lookup_by_id(pq.candidate_id_kinds, pq.id_value, types=id_types)
        is_pin_like = bool(re.match(r"^[1-8]\d{5}$", pq.id_value))
        for ent in hits:
            boost = 1.5 if (pq.id_kind == "bare_6digit" and is_pin_like and ent["entity_type"] == "pincode") else 0.0
            meta = score_hybrid_candidate(
                name_sim=None,
                entity_type=ent["entity_type"],
                entity_name=str(ent.get("name") or ""),
                candidate_state=ent.get("state_name"),
                candidate_district=ent.get("district_name"),
                candidate_tehsil=ent.get("tehsil_name"),
                candidate_lat=ent.get("centroid_lat"),
                candidate_lon=ent.get("centroid_lon"),
                candidate_bbox=_entity_bbox(ent),
                requested_state=pq.state_hint,
                requested_district=pq.district_hint,
                requested_tehsil=pq.tehsil_hint,
                typed_query=bool(pq.explicit_types),
                id_matched=True,
                priority_boost=boost,
            )
            results.append(
                _format_entity_result(
                    ent,
                    match_meta=meta,
                    include_codes=include_codes,
                    ref_lat=pq.bias_lat,
                    ref_lon=pq.bias_lon,
                )
            )
        assign_confidence_and_margins(results)
        results = results[:limit_n]

        if include_nearby and results and results[0].get("centroid"):
            c0 = results[0]["centroid"]
            nearby = search_nearby(
                c0["lat"],
                c0["lon"],
                radius_km=pq.radius_km or 8.0,
                limit=min(limit_n, 15),
                include_codes=include_codes,
                gazetteer_path=gazetteer_path,
                anchor_label=str(results[0].get("name") or pq.id_value),
            )

    # 2. Coordinates or decoded location code
    if not results and pq.query_kind in {"coordinates", "location_code"} and pq.lat is not None and pq.lon is not None and not pq.near_query:
        # If location code carried a known CS entity ID, prioritize exact ID lookup first
        if pq.id_value and pq.candidate_id_kinds:
            for ent in gaz.lookup_by_id(pq.candidate_id_kinds, pq.id_value):
                meta = score_hybrid_candidate(
                    name_sim=None,
                    entity_type=ent["entity_type"],
                    entity_name=str(ent.get("name") or ""),
                    candidate_state=ent.get("state_name"),
                    candidate_district=ent.get("district_name"),
                    candidate_tehsil=ent.get("tehsil_name"),
                    candidate_lat=ent.get("centroid_lat"),
                    candidate_lon=ent.get("centroid_lon"),
                    candidate_bbox=_entity_bbox(ent),
                    query_lat=pq.lat,
                    query_lon=pq.lon,
                    typed_query=True,
                    id_matched=True,
                    priority_boost=1.5,
                )
                results.append(
                    _format_entity_result(
                        ent,
                        match_meta=meta,
                        include_codes=include_codes,
                        ref_lat=pq.lat,
                        ref_lon=pq.lon,
                    )
                )

        contain_res = _resolve_point_containment(
            gaz,
            pq.lat,
            pq.lon,
            allowed_types=active_types,
            pq=pq,
            limit=limit_n,
            include_codes=include_codes,
        )
        seen_e = {(r["entity_type"], str(r["entity_id"])) for r in results}
        for item in contain_res:
            if (item["entity_type"], str(item["entity_id"])) not in seen_e:
                results.append(item)
        results = results[:limit_n]

        if include_nearby:
            nearby = search_nearby(
                pq.lat,
                pq.lon,
                radius_km=pq.radius_km or 10.0,
                types=pq.explicit_types or None,
                limit=min(limit_n, 20),
                include_codes=include_codes,
                gazetteer_path=gazetteer_path,
                anchor_label=(pq.location_code or {}).get("display_code"),
                facility_subtype_hint=pq.facility_subtype_hint,
            )

    # 3. Spatial phrase ("schools within 5 km of Mandalgarh", "waterbodies near Masalia",
    #    viewport-anchored deictic / bare category queries like "schools", "PHC near here", near=..., bbox=...)
    elif not results and pq.query_kind == "spatial_phrase":
        anchor_lat = pq.lat
        anchor_lon = pq.lon
        anchor_lbl: str | None = None
        if pq.viewport_anchored and (anchor_lat is None or anchor_lon is None):
            if eff_bias_lat is not None and eff_bias_lon is not None:
                anchor_lat, anchor_lon = eff_bias_lat, eff_bias_lon
            elif eff_view_bbox is not None:
                anchor_lat = (eff_view_bbox[1] + eff_view_bbox[3]) * 0.5
                anchor_lon = (eff_view_bbox[0] + eff_view_bbox[2]) * 0.5
            elif effective_clip_bbox is not None:
                anchor_lat = (effective_clip_bbox[1] + effective_clip_bbox[3]) * 0.5
                anchor_lon = (effective_clip_bbox[0] + effective_clip_bbox[2]) * 0.5
        if pq.viewport_anchored:
            anchor_lbl = "current map view"
        if pq.near_query and (anchor_lat is None or anchor_lon is None):
            sub_pq = parse_universal_query(
                pq.near_query,
                state=pq.state_hint,
                district=pq.district_hint,
                tehsil=pq.tehsil_hint,
                bias_lat=pq.bias_lat,
                bias_lon=pq.bias_lon,
                locality_resolver=loc_resolver,
            )
            if sub_pq.lat is not None and sub_pq.lon is not None:
                anchor_lat, anchor_lon = sub_pq.lat, sub_pq.lon
                anchor_lbl = pq.near_query
                resolved_anchor = {
                    "entity_type": sub_pq.query_kind,
                    "entity_id": sub_pq.id_value,
                    "name": pq.near_query,
                    "display_title": pq.near_query,
                    "lat": anchor_lat,
                    "lon": anchor_lon,
                }
            elif sub_pq.query_kind == "domain_id" and sub_pq.id_value:
                id_hits = gaz.lookup_by_id(
                    sub_pq.candidate_id_kinds,
                    sub_pq.id_value,
                    types=sub_pq.explicit_types or sub_pq.type_hints or None,
                )
                for ih in id_hits:
                    if ih.get("centroid_lat") is not None and ih.get("centroid_lon") is not None:
                        anchor_lat = float(ih["centroid_lat"])
                        anchor_lon = float(ih["centroid_lon"])
                        anchor_lbl = str(ih.get("display_title") or ih.get("name") or sub_pq.id_value)
                        resolved_anchor = {
                            "entity_type": ih["entity_type"],
                            "entity_id": ih["entity_id"],
                            "name": ih["name"],
                            "display_title": ih["display_title"],
                            "lat": anchor_lat,
                            "lon": anchor_lon,
                        }
                        break
            else:
                anchor_cands = _resolve_text_candidates(
                    gaz,
                    sub_pq,
                    allowed_types=("state", "district", "tehsil", "gram_panchayat", "village", "pincode", "basin", "mws", "waterbody"),
                    limit=5,
                    include_codes=False,
                )
                for ac in anchor_cands:
                    c = ac.get("centroid")
                    if c and c.get("lat") is not None and c.get("lon") is not None:
                        anchor_lat, anchor_lon = float(c["lat"]), float(c["lon"])
                        anchor_lbl = str(ac.get("name") or pq.near_query)
                        resolved_anchor = {
                            "entity_type": ac["entity_type"],
                            "entity_id": ac["entity_id"],
                            "name": ac["name"],
                            "display_title": ac["display_title"],
                            "lat": anchor_lat,
                            "lon": anchor_lon,
                        }
                        break

        if anchor_lat is not None and anchor_lon is not None:
            search_lat, search_lon = anchor_lat, anchor_lon
            if pq.offset_km is not None and pq.offset_bearing_deg is not None:
                search_lat, search_lon = _destination_point(
                    anchor_lat,
                    anchor_lon,
                    pq.offset_km,
                    pq.offset_bearing_deg,
                )
                offset_point = {
                    "lat": search_lat,
                    "lon": search_lon,
                    "distance_km": round(pq.offset_km, 3),
                    "bearing_deg": pq.offset_bearing_deg,
                    "direction": pq.offset_direction,
                    "anchor_lat": round(anchor_lat, 6),
                    "anchor_lon": round(anchor_lon, 6),
                }
                anchor_lbl = f"{pq.offset_km:g} km {pq.offset_direction} of {anchor_lbl or pq.near_query}"
            if pq.radius_km is not None:
                r_km = pq.radius_km
            elif pq.viewport_anchored:
                vp_r = _viewport_radius_km(eff_view_bbox, search_lat, search_lon, pq.zoom)
                r_km = vp_r * (1.05 if pq.search_scope == "view" else 1.65)
            else:
                r_km = 10.0
            nearby = search_nearby(
                search_lat,
                search_lon,
                radius_km=r_km,
                q=pq.text_query or None,
                types=active_types,
                limit=limit_n * 2 if (pq.viewport_anchored and effective_clip_bbox is not None) else limit_n,
                include_codes=include_codes,
                gazetteer_path=gazetteer_path,
                anchor_label=anchor_lbl,
                facility_subtype_hint=pq.facility_subtype_hint,
            )
            if pq.viewport_anchored and eff_view_bbox is not None:
                for item in nearby:
                    mm = item.setdefault("match_meta", {})
                    mm["in_view"] = _result_in_bbox(item, eff_view_bbox)
            if pq.viewport_anchored and effective_clip_bbox is not None:
                nearby = [item for item in nearby if _result_in_bbox(item, effective_clip_bbox)]
            results = list(nearby[:limit_n])
        elif pq.bbox is not None:
            b_mid_lon = (pq.bbox[0] + pq.bbox[2]) * 0.5
            b_mid_lat = (pq.bbox[1] + pq.bbox[3]) * 0.5
            b_cands = gaz.query_spatial(pq.bbox, types=active_types, limit=limit_n * 2)
            if active_types and "facility" in active_types:
                b_cands.extend(
                    gaz.query_facilities(
                        bbox=pq.bbox,
                        subtype_hint=pq.facility_subtype_hint,
                        limit=limit_n * 2,
                    )
                )
            for ent in b_cands[:limit_n]:
                meta = score_hybrid_candidate(
                    name_sim=None,
                    entity_type=ent["entity_type"],
                    entity_name=str(ent.get("name") or ""),
                    candidate_state=ent.get("state_name"),
                    candidate_district=ent.get("district_name"),
                    candidate_tehsil=ent.get("tehsil_name"),
                    candidate_lat=ent.get("centroid_lat"),
                    candidate_lon=ent.get("centroid_lon"),
                    candidate_bbox=_entity_bbox(ent),
                    query_bbox=pq.bbox,
                    bias_lat=b_mid_lat,
                    bias_lon=b_mid_lon,
                    typed_query=bool(active_types),
                )
                results.append(
                    _format_entity_result(
                        ent,
                        match_meta=meta,
                        include_codes=include_codes,
                        ref_lat=b_mid_lat,
                        ref_lon=b_mid_lon,
                    )
                )
            assign_confidence_and_margins(results)

    # 4. Name, alias, phonetic, admin hierarchy, place-anchored facility, or pipeline-in-place search
    if not results and pq.name_bundle and pq.name_bundle.norm_name:
        wants_local_facility = bool(
            (pq.facility_subtype_hint or (active_types and "facility" in active_types))
            and pq.bbox is None
            and pq.bias_lat is None
            and pq.lat is None
        )
        if wants_local_facility:
            anchor_cands = _resolve_text_candidates(
                gaz,
                pq,
                allowed_types=("tehsil", "district", "gram_panchayat", "village", "pincode", "state"),
                limit=3,
                include_codes=False,
            )
            for ac in anchor_cands:
                c = ac.get("centroid")
                if not c or c.get("lat") is None or c.get("lon") is None:
                    continue
                alat, alon = float(c["lat"]), float(c["lon"])
                abbox = ac.get("bbox")
                if (
                    abbox
                    and len(abbox) == 4
                    and (float(abbox[2]) - float(abbox[0])) <= 1.2
                    and (float(abbox[3]) - float(abbox[1])) <= 1.2
                ):
                    qbox = (float(abbox[0]), float(abbox[1]), float(abbox[2]), float(abbox[3]))
                else:
                    qbox = _km_to_deg_box(alat, alon, pq.radius_km or 15.0)
                fac_hits = gaz.query_facilities(
                    bbox=qbox,
                    subtype_hint=pq.facility_subtype_hint,
                    limit=max(limit_n * 3, 60),
                )
                if fac_hits:
                    resolved_anchor = {
                        "entity_type": ac["entity_type"],
                        "entity_id": ac["entity_id"],
                        "name": ac["name"],
                        "display_title": ac["display_title"],
                        "lat": alat,
                        "lon": alon,
                    }
                    fac_scored: list[dict[str, Any]] = []
                    for fac in fac_hits:
                        meta = score_hybrid_candidate(
                            name_sim=StringSimilarityResult(
                                92.0, "spatial", "place_anchored_facility", auto_eligible=True
                            ),
                            entity_type="facility",
                            entity_name=str(fac.get("name") or ""),
                            candidate_state=fac.get("state_name") or (ac.get("hierarchy") or {}).get("state"),
                            candidate_district=fac.get("district_name") or (ac.get("hierarchy") or {}).get("district"),
                            candidate_tehsil=fac.get("tehsil_name") or (ac.get("hierarchy") or {}).get("tehsil"),
                            candidate_lat=fac.get("centroid_lat"),
                            candidate_lon=fac.get("centroid_lon"),
                            candidate_bbox=_entity_bbox(fac),
                            query_lat=alat,
                            query_lon=alon,
                            radius_km=pq.radius_km or 20.0,
                            anchor_label=str(ac.get("name") or pq.text_query),
                            typed_query=True,
                        )
                        fac_scored.append(
                            {
                                "entity_type": "facility",
                                "entity_id": fac.get("entity_id"),
                                "name": fac.get("name"),
                                "match_meta": meta,
                                "_ent": fac,
                            }
                        )
                    assign_confidence_and_margins(fac_scored)
                    results = [
                        _format_entity_result(
                            row["_ent"],
                            match_meta=row["match_meta"],
                            include_codes=include_codes,
                            ref_lat=alat,
                            ref_lon=alon,
                        )
                        for row in fac_scored[:limit_n]
                    ]
                    break
        if not results:
            results = _resolve_text_candidates(
                gaz,
                pq,
                allowed_types=active_types,
                limit=limit_n,
                include_codes=include_codes,
                effective_clip_bbox=effective_clip_bbox,
                effective_view_bbox=eff_view_bbox,
                effective_bias_lat=eff_bias_lat,
                effective_bias_lon=eff_bias_lon,
            )
        # If implicit type hint was too restrictive and yielded nothing, retry across all types
        if not results and active_types and not pq.explicit_types:
            results = _resolve_text_candidates(
                gaz,
                pq,
                allowed_types=None,
                limit=limit_n,
                include_codes=include_codes,
                effective_clip_bbox=effective_clip_bbox,
                effective_view_bbox=eff_view_bbox,
                effective_bias_lat=eff_bias_lat,
                effective_bias_lon=eff_bias_lon,
            )

    # 5. Pure admin hierarchy filter with empty query text (e.g. q="" & state=... & district=...)
    if not results and not pq.raw_query and (pq.tehsil_hint or pq.district_hint or pq.state_hint):
        target_name = pq.tehsil_hint or pq.district_hint or pq.state_hint or ""
        target_type = (
            ("tehsil",)
            if pq.tehsil_hint
            else (("district",) if pq.district_hint else ("state",))
        )
        sub_pq = parse_universal_query(
            target_name,
            state=pq.state_hint if target_type[0] != "state" else None,
            district=pq.district_hint if target_type[0] == "tehsil" else None,
            types=pq.explicit_types or target_type,
        )
        results = _resolve_text_candidates(
            gaz,
            sub_pq,
            allowed_types=pq.explicit_types or target_type,
            limit=limit_n,
            include_codes=include_codes,
        )

    top_loc = next(
        (r for r in results if r.get("entity_type") != "pipeline"),
        None,
    )
    pipeline_matches = _match_pipelines(
        gaz,
        pq,
        resolved_top_entity=top_loc,
        include_codes=include_codes,
    )
    # If caller searched explicitly for a pipeline name without location (e.g. "pm25" or "viirs"),
    # surface matching pipeline entities in results when results is empty and not excluded by types
    if (
        not results
        and pipeline_matches
        and (not pq.explicit_types or "pipeline" in pq.explicit_types)
        and not (pq.name_bundle and pq.name_bundle.is_generic)
    ):
        pipe_cands = [
            (ent, bnd)
            for ent, bnd in gaz.core_candidates(types=("pipeline",))
            if any(m["entity_id"] == ent["entity_id"] for m in pipeline_matches)
        ]
        for ent, _bnd in pipe_cands[:limit_n]:
            pm = next((m for m in pipeline_matches if m["entity_id"] == ent["entity_id"]), {})
            is_auto = bool(pm.get("auto_eligible", False))
            pm_score = float(pm.get("score", 0.0))
            pm_method = str(pm.get("match_method") or "pipeline_intent")
            pm_conf = (
                "exact"
                if (is_auto and pm_method == "pipeline_intent")
                else ("high" if (is_auto and pm_score >= 84.0) else ("medium" if pm_score >= 70.0 else "review"))
            )
            results.append(
                _format_entity_result(
                    ent,
                    match_meta={
                        "score": pm_score,
                        "name_score": pm_score,
                        "hierarchy_score": 0.0,
                        "spatial_score": 0.0,
                        "prior_score": 3.0 if is_auto else 0.0,
                        "tier": "exact" if pm_method == "pipeline_intent" else ("keyword" if not is_auto else "fuzzy"),
                        "method": pm_method,
                        "matched_alias": None,
                        "auto_eligible": is_auto,
                        "margin": 5.0 if is_auto else 0.0,
                        "confidence": pm_conf,
                        "distance_km": None,
                        "bearing": None,
                        "relative_phrase": None,
                    },
                    include_codes=False,
                )
            )

    # 5b. Fallback to extracted PIN code if structured postal address yielded no text match
    if not results and pq.pincode_hint and not pq.explicit_types:
        for ent in gaz.lookup_by_id(("pincode",), pq.pincode_hint, types=("pincode",)):
            meta = score_hybrid_candidate(
                name_sim=None,
                entity_type=ent["entity_type"],
                entity_name=str(ent.get("name") or ""),
                candidate_state=ent.get("state_name"),
                candidate_district=ent.get("district_name"),
                candidate_tehsil=ent.get("tehsil_name"),
                candidate_lat=ent.get("centroid_lat"),
                candidate_lon=ent.get("centroid_lon"),
                candidate_bbox=_entity_bbox(ent),
                id_matched=True,
            )
            results.append(
                _format_entity_result(
                    ent,
                    match_meta=meta,
                    include_codes=include_codes,
                    ref_lat=pq.bias_lat,
                    ref_lon=pq.bias_lon,
                )
            )
        assign_confidence_and_margins(results)

    # Populate concise deterministic explanation on every result
    for item in results:
        mm = item.setdefault("match_meta", {})
        if not mm.get("explanation"):
            h = item.get("hierarchy") or {}
            mm["explanation"] = _build_match_explanation(
                {
                    "entity_type": item.get("entity_type"),
                    "entity_id": item.get("entity_id"),
                    "name": item.get("name"),
                    "state_name": h.get("state"),
                    "district_name": h.get("district"),
                    "tehsil_name": h.get("tehsil"),
                },
                mm,
                pq,
            )

    parsed_dict = pq.to_dict()
    if resolved_anchor is not None:
        parsed_dict["resolved_anchor"] = resolved_anchor
    if offset_point is not None:
        parsed_dict["offset_point"] = offset_point
    if zoom is not None:
        parsed_dict["zoom"] = zoom

    return {
        "parsed_query": parsed_dict,
        "results": results,
        "nearby": nearby,
        "pipeline_matches": pipeline_matches,
        "elapsed_ms": round((time.perf_counter() - t0) * 1000.0, 2),
    }


def _extract_source_name(ent: dict[str, Any], field_base: str, source: str) -> str | None:
    meta = ent.get("metadata") or {}
    if source == "soi":
        if field_base == "state":
            return str(meta.get("soi_name") or ent.get("state_name") or "").strip() or None
        if field_base == "district":
            return str(meta.get("soi_name") or ent.get("district_name") or "").strip() or None
        if field_base == "tehsil":
            return str(meta.get("soi_name") or ent.get("tehsil_name") or "").strip() or None
    elif source == "cs_admin":
        if field_base == "district" and meta.get("cs_admin_district"):
            return str(meta["cs_admin_district"]).strip() or None
        if field_base == "tehsil" and meta.get("cs_admin_tehsil"):
            return str(meta["cs_admin_tehsil"]).strip() or None
    return str(ent.get(f"{field_base}_name") or ent.get("name") or "").strip() or None


def resolve_admin_hierarchy_fuzzy(
    *,
    state: str | None = None,
    district: str | None = None,
    tehsil: str | None = None,
    gp: str | None = None,
    village: str | None = None,
    mws_id: str | None = None,
    q: str | None = None,
    near: str | None = None,
    lat: float | None = None,
    lon: float | None = None,
    bbox: Any = None,
    source: str = "soi",
    min_confidence: Sequence[str] = ("exact", "high"),
    min_margin: float = 5.0,
    gazetteer_path: str | Path | None = None,
) -> dict[str, Any]:
    """Resolve partial or misspelled Indian administrative scope to canonical names & IDs."""

    gaz = get_gazetteer(gazetteer_path)
    src = str(source or "soi").strip().lower()
    allowed_conf = set(min_confidence)

    def _fail(suggestions: Sequence[dict[str, Any]] = (), method: str = "unresolved") -> dict[str, Any]:
        return {
            "resolved": False,
            "confidence": "review" if suggestions else "none",
            "method": method,
            "score": float((suggestions[0].get("match_meta") or {}).get("score", 0.0)) if suggestions else 0.0,
            "margin": float((suggestions[0].get("match_meta") or {}).get("margin", 0.0)) if suggestions else 0.0,
            "entity_type": None,
            "state": None,
            "district": None,
            "tehsil": None,
            "soi_state": None,
            "soi_district": None,
            "soi_tehsil": None,
            "gp_id": None,
            "gp_name": None,
            "village_id": None,
            "village_name": None,
            "shrid2": None,
            "mws_id": mws_id,
            "centroid": None,
            "bbox": None,
            "suggestions": [
                {
                    "entity_type": s.get("entity_type"),
                    "entity_id": s.get("entity_id"),
                    "display_title": s.get("display_title"),
                    "state": (s.get("hierarchy") or {}).get("state"),
                    "district": (s.get("hierarchy") or {}).get("district"),
                    "tehsil": (s.get("hierarchy") or {}).get("tehsil"),
                    "score": (s.get("match_meta") or {}).get("score"),
                }
                for s in suggestions[:5]
            ],
            "warnings": [],
        }

    # 1. Free-form q / lat,lon / near query
    if q or (lat is not None and lon is not None) or (near and not (village or gp or tehsil or district or state)):
        res = search_anything(
            q or "",
            near=near,
            lat=lat,
            lon=lon,
            bbox=bbox,
            state=state,
            district=district,
            tehsil=tehsil,
            types=("state", "district", "tehsil", "gram_panchayat", "village", "mws")
            if not mws_id
            else None,
            limit=8,
            include_codes=False,
            include_nearby=False,
            gazetteer_path=gazetteer_path,
        )
        cands = [r for r in res["results"] if r.get("entity_type") != "pipeline"]
        if not cands:
            return _fail()
        top = cands[0]
        mm = top.get("match_meta") or {}
        conf = str(mm.get("confidence") or "review")
        margin = float(mm.get("margin") or 0.0)
        same_margin = float(mm.get("same_type_margin") or margin)
        acceptable = (
            conf in allowed_conf
            and (
                len(cands) == 1
                or conf == "exact"
                or margin >= min_margin
                or same_margin >= min_margin
            )
        )
        # Allow explicit coordinate / location_code / id_exact resolutions immediately
        if mm.get("tier") == "id_exact" or mm.get("method") in {"polygon_containment", "bbox_containment"}:
            acceptable = True
        if not acceptable:
            return _fail(cands, method=str(mm.get("method") or "ambiguous"))

        h = top.get("hierarchy") or {}
        meta = top.get("metadata") or {}
        etype = top.get("entity_type")
        soi_st = _resolve_soi_display(gaz, "state", h.get("state"))
        soi_dt = _resolve_soi_display(gaz, "district", h.get("district"), parent_state=h.get("state"))
        soi_th = _resolve_soi_display(gaz, "tehsil", h.get("tehsil"), parent_state=h.get("state"), parent_district=h.get("district"))
        return {
            "resolved": True,
            "confidence": conf,
            "method": mm.get("method"),
            "score": mm.get("score"),
            "margin": margin,
            "entity_type": etype,
            "state": (soi_st or h.get("state")) if src == "soi" else h.get("state"),
            "district": (soi_dt or h.get("district")) if src == "soi" else h.get("district"),
            "tehsil": (soi_th or h.get("tehsil")) if src == "soi" else h.get("tehsil"),
            "soi_state": soi_st or h.get("state"),
            "soi_district": soi_dt or h.get("district"),
            "soi_tehsil": soi_th or h.get("tehsil"),
            "gp_id": str(top["entity_id"]) if etype == "gram_panchayat" else meta.get("gp_id"),
            "gp_name": h.get("gp") or (top.get("name") if etype == "gram_panchayat" else None),
            "village_id": meta.get("village_id") or (top.get("entity_id") if etype == "village" else None),
            "village_name": h.get("village"),
            "shrid2": meta.get("primary_shrid2"),
            "mws_id": str(top["entity_id"]) if etype == "mws" else mws_id,
            "centroid": top.get("centroid"),
            "bbox": top.get("bbox"),
            "suggestions": [],
            "warnings": list((res.get("parsed_query") or {}).get("warnings") or []),
        }

    # 2. Structured hierarchy resolution (supporting omitted parent state/district!)
    target_level: str | None = None
    target_name: str | None = None
    if village:
        target_level = "village"
        target_name = village
    elif gp:
        target_level = "gram_panchayat"
        target_name = gp
    elif tehsil:
        target_level = "tehsil"
        target_name = tehsil
    elif district:
        target_level = "district"
        target_name = district
    elif state:
        target_level = "state"
        target_name = state
    elif mws_id:
        res = search_anything(
            f"mws:{mws_id}",
            state=state,
            district=district,
            tehsil=tehsil,
            limit=5,
            include_codes=False,
            include_nearby=False,
            gazetteer_path=gazetteer_path,
        )
        cands = res["results"]
        if not cands:
            return _fail()
        top = cands[0]
        h = top.get("hierarchy") or {}
        return {
            "resolved": True,
            "confidence": "exact",
            "method": "id_lookup",
            "score": 100.0,
            "margin": 100.0,
            "entity_type": "mws",
            "state": h.get("state"),
            "district": h.get("district"),
            "tehsil": h.get("tehsil"),
            "soi_state": _resolve_soi_display(gaz, "state", h.get("state")) or h.get("state"),
            "soi_district": _resolve_soi_display(gaz, "district", h.get("district"), parent_state=h.get("state")) or h.get("district"),
            "soi_tehsil": _resolve_soi_display(gaz, "tehsil", h.get("tehsil"), parent_state=h.get("state"), parent_district=h.get("district")) or h.get("tehsil"),
            "gp_id": None,
            "gp_name": None,
            "village_id": None,
            "village_name": None,
            "shrid2": None,
            "mws_id": str(top["entity_id"]),
            "centroid": top.get("centroid"),
            "bbox": top.get("bbox"),
            "suggestions": [],
            "warnings": [],
        }
    else:
        return _fail()

    # Check if village or GP is passed as numeric ID
    if target_level in {"village", "gram_panchayat"} and str(target_name).strip().isdigit():
        id_kind = "gp_id" if target_level == "gram_panchayat" else "village_id"
        res = search_anything(
            f"{'gp' if id_kind == 'gp_id' else 'vil'}:{str(target_name).strip()}",
            state=state,
            district=district,
            tehsil=tehsil,
            limit=5,
            include_codes=False,
            include_nearby=False,
            gazetteer_path=gazetteer_path,
        )
    else:
        res = search_anything(
            str(target_name),
            types=(target_level,),
            state=state if target_level != "state" else None,
            district=district if target_level not in {"state", "district"} else None,
            tehsil=tehsil if target_level in {"gram_panchayat", "village"} else None,
            near=near,
            lat=lat,
            lon=lon,
            bbox=bbox,
            limit=8,
            include_codes=False,
            include_nearby=False,
            gazetteer_path=gazetteer_path,
        )

    cands = res["results"]
    if not cands:
        return _fail()

    # Drop any candidate with explicit hierarchy conflict
    valid = [c for c in cands if float((c.get("match_meta") or {}).get("hierarchy_score", 0.0)) >= 0.0]
    if not valid:
        return _fail(cands, method="hierarchy_conflict")

    top = valid[0]
    mm = top.get("match_meta") or {}
    conf = str(mm.get("confidence") or "review")
    margin = float(mm.get("margin") or 0.0)
    # Recompute margin cleanly if conflicts were pruned
    if len(valid) > 1:
        top_sc = float(mm.get("score") or 0.0)
        sec_sc = float((valid[1].get("match_meta") or {}).get("score") or 0.0)
        margin = round(top_sc - sec_sc, 3)

    acceptable = (
        conf in allowed_conf
        and (len(valid) == 1 or conf == "exact" or margin >= min_margin)
    )
    if not acceptable:
        return _fail(valid, method="ambiguous_admin")

    h = top.get("hierarchy") or {}
    meta = top.get("metadata") or {}
    st_disp = h.get("state")
    dt_disp = h.get("district")
    th_disp = h.get("tehsil")
    soi_st = _resolve_soi_display(gaz, "state", st_disp)
    soi_dt = _resolve_soi_display(gaz, "district", dt_disp, parent_state=st_disp)
    soi_th = _resolve_soi_display(gaz, "tehsil", th_disp, parent_state=st_disp, parent_district=dt_disp)
    cs_dt = meta.get("cs_admin_district") or dt_disp
    cs_th = meta.get("cs_admin_tehsil") or th_disp

    return {
        "resolved": True,
        "confidence": conf,
        "method": mm.get("method"),
        "score": mm.get("score"),
        "margin": margin,
        "entity_type": target_level,
        "state": (soi_st or st_disp) if src == "soi" else st_disp,
        "district": ((soi_dt or dt_disp) if src == "soi" else cs_dt) if target_level != "state" else None,
        "tehsil": ((soi_th or th_disp) if src == "soi" else cs_th) if target_level in {"tehsil", "gram_panchayat", "village"} else None,
        "soi_state": soi_st or st_disp,
        "soi_district": (soi_dt or dt_disp) if target_level != "state" else None,
        "soi_tehsil": (soi_th or th_disp) if target_level in {"tehsil", "gram_panchayat", "village"} else None,
        "gp_id": str(top["entity_id"]) if target_level == "gram_panchayat" else meta.get("gp_id"),
        "gp_name": h.get("gp") or (top.get("name") if target_level == "gram_panchayat" else None),
        "village_id": meta.get("village_id") or (top.get("entity_id") if target_level == "village" else None),
        "village_name": h.get("village"),
        "shrid2": meta.get("primary_shrid2"),
        "mws_id": mws_id,
        "centroid": top.get("centroid"),
        "bbox": top.get("bbox"),
        "suggestions": [],
        "warnings": [],
    }


def _resolve_soi_display(
    gaz: PanIndiaGazetteer,
    level: str,
    name: str | None,
    *,
    parent_state: str | None = None,
    parent_district: str | None = None,
) -> str | None:
    if not name:
        return None
    sk = canonical_state_key(parent_state) if parent_state else ""
    dk = normalize_name_bundle(parent_district).compact_key if parent_district else ""
    tk = normalize_name_bundle(name, include_state_abbreviations=(level == "state")).compact_key
    for ent, _bnd in gaz.core_candidates(types=(level,)):
        if level == "state":
            if ent.get("compact_key") == tk or ent.get("state_key") == canonical_state_key(name):
                meta = ent.get("metadata") or {}
                if meta.get("soi_name"):
                    return str(meta["soi_name"]).strip()
                return str(ent.get("name") or "").strip() or None
        elif level == "district":
            if sk and ent.get("state_key") != sk:
                continue
            if ent.get("compact_key") == tk or str(ent.get("district_name") or "").lower() == name.lower():
                meta = ent.get("metadata") or {}
                if meta.get("soi_name"):
                    return str(meta["soi_name"]).strip()
                return str(ent.get("district_name") or ent.get("name") or "").strip() or None
        elif level == "tehsil":
            if sk and ent.get("state_key") != sk:
                continue
            if dk and ent.get("district_key") != dk:
                continue
            if ent.get("compact_key") == tk or str(ent.get("tehsil_name") or "").lower() == name.lower():
                meta = ent.get("metadata") or {}
                if meta.get("soi_name"):
                    return str(meta["soi_name"]).strip()
                return str(ent.get("tehsil_name") or ent.get("name") or "").strip() or None
    return name

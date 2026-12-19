"""Hybrid Indic string, hierarchy, and geospatial scoring & confidence ranking."""

from __future__ import annotations

from dataclasses import asdict, dataclass
import difflib
import math
import re
from typing import Any, Iterable, Sequence

from utilities.location_codes import format_relative_phrase, haversine_km_and_bearing

from .normalizer import NormalizedNameBundle, canonical_state_key, normalize_name_bundle

_NON_ALNUM_RE = re.compile(r"[^a-z0-9]+")

try:
    from rapidfuzz import fuzz as _rf_fuzz
    from rapidfuzz.distance import DamerauLevenshtein as _rf_dl

    HAS_RAPIDFUZZ = True
except ImportError:  # pragma: no cover - stdlib fallback
    _rf_fuzz = None
    _rf_dl = None
    HAS_RAPIDFUZZ = False


ENTITY_LEVEL_PRIORS: dict[str, float] = {
    "state": 8.0,
    "district": 6.0,
    "tehsil": 4.5,
    "basin": 4.0,
    "sub_basin": 3.5,
    "pipeline": 3.0,
    "gram_panchayat": 2.5,
    "pincode": 2.0,
    "mws": 1.5,
    "village": 1.0,
    "waterbody": 0.5,
    "facility": 0.0,
}


def _seq_ratio(a: str, b: str) -> float:
    return difflib.SequenceMatcher(None, a, b).ratio() * 100.0


def _token_sort_ratio(a: str, b: str) -> float:
    ta = " ".join(sorted(a.split()))
    tb = " ".join(sorted(b.split()))
    return _seq_ratio(ta, tb)


def _token_set_ratio(a: str, b: str) -> float:
    sa = set(a.split())
    sb = set(b.split())
    inter = " ".join(sorted(sa & sb))
    if not inter:
        return _token_sort_ratio(a, b)
    diff_a = " ".join(sorted(sa - sb))
    diff_b = " ".join(sorted(sb - sa))
    comb_a = f"{inter} {diff_a}".strip()
    comb_b = f"{inter} {diff_b}".strip()
    return max(_seq_ratio(inter, comb_a), _seq_ratio(inter, comb_b), _seq_ratio(comb_a, comb_b))


def _damerau_levenshtein(a: str, b: str) -> int:
    if _rf_dl is not None:
        return int(_rf_dl.distance(a, b))
    la, lb = len(a), len(b)
    if a == b:
        return 0
    if la == 0:
        return lb
    if lb == 0:
        return la
    d = [[0] * (lb + 1) for _ in range(la + 1)]
    for i in range(la + 1):
        d[i][0] = i
    for j in range(lb + 1):
        d[0][j] = j
    for i in range(1, la + 1):
        for j in range(1, lb + 1):
            cost = 0 if a[i - 1] == b[j - 1] else 1
            d[i][j] = min(
                d[i - 1][j] + 1,
                d[i][j - 1] + 1,
                d[i - 1][j - 1] + cost,
            )
            if i > 1 and j > 1 and a[i - 1] == b[j - 2] and a[i - 2] == b[j - 1]:
                d[i][j] = min(d[i][j], d[i - 2][j - 2] + cost)
    return d[la][lb]


def _fuzzy_metrics(a: str, b: str) -> tuple[float, float, float]:
    if _rf_fuzz is not None:
        return (
            float(_rf_fuzz.ratio(a, b)),
            float(_rf_fuzz.token_sort_ratio(a, b)),
            float(_rf_fuzz.token_set_ratio(a, b)),
        )
    return _seq_ratio(a, b), _token_sort_ratio(a, b), _token_set_ratio(a, b)


def _max_allowed_edit_distance(length: int) -> int:
    if length < 7:
        return 1
    if length <= 12:
        return 2
    return 3


@dataclass(frozen=True)
class StringSimilarityResult:
    """Result of comparing a normalized query bundle against a candidate bundle."""

    score: float
    tier: str
    method: str
    matched_alias: str | None = None
    edit_distance: int | None = None
    auto_eligible: bool = False
    ordinal_conflict: bool = False

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


def score_string_similarity(
    q_bundle: NormalizedNameBundle,
    c_bundle: NormalizedNameBundle,
) -> StringSimilarityResult:
    """Compute Indic-aware string similarity with ordinal, short-string, and edit-distance guards."""

    if q_bundle.is_generic or c_bundle.is_generic:
        return StringSimilarityResult(
            score=0.0,
            tier="blocked",
            method="generic_blocked",
            auto_eligible=False,
        )

    q_nums = q_bundle.numeric_tokens
    c_nums = c_bundle.numeric_tokens
    both_nums_differ = bool(q_nums and c_nums and q_nums != c_nums)
    one_side_num = bool(q_nums) != bool(c_nums)
    ordinal_conflict = both_nums_differ or one_side_num

    def _apply_ordinal_guard(base_score: float, tier: str, method: str, alias: str | None, dist: int | None) -> StringSimilarityResult:
        if both_nums_differ:
            adj = max(0.0, base_score - 25.0)
            return StringSimilarityResult(
                score=round(adj, 3),
                tier=tier,
                method=method,
                matched_alias=alias,
                edit_distance=dist,
                auto_eligible=False,
                ordinal_conflict=True,
            )
        if one_side_num:
            adj = max(0.0, base_score - 12.0)
            return StringSimilarityResult(
                score=round(adj, 3),
                tier=tier,
                method=method,
                matched_alias=alias,
                edit_distance=dist,
                auto_eligible=False,
                ordinal_conflict=True,
            )
        return StringSimilarityResult(
            score=round(base_score, 3),
            tier=tier,
            method=method,
            matched_alias=alias,
            edit_distance=dist,
            auto_eligible=base_score >= 84.0,
            ordinal_conflict=False,
        )

    # 1. Exact normalized primary or compact match
    if q_bundle.norm_name and (
        q_bundle.norm_name == c_bundle.norm_name
        or (q_bundle.compact_key and q_bundle.compact_key == c_bundle.compact_key)
    ):
        return _apply_ordinal_guard(100.0, "exact", "exact", None, 0)

    # 2. Exact alias / variant match
    q_variants = list(dict.fromkeys([q_bundle.norm_name, *q_bundle.variants]))
    c_variants = list(dict.fromkeys([c_bundle.norm_name, *c_bundle.variants]))
    q_compact_map = {_NON_ALNUM_RE.sub("", v): v for v in q_variants if v}
    c_compact_map = {_NON_ALNUM_RE.sub("", v): v for v in c_variants if v}

    for qv in q_variants:
        if qv in c_variants:
            alias_label = c_variants[0] if qv != c_bundle.norm_name else None
            if qv != c_bundle.norm_name:
                alias_label = qv
            return _apply_ordinal_guard(99.0, "exact_alias", "alias_exact", alias_label, 0)
    for qc, qv in q_compact_map.items():
        if qc and qc in c_compact_map:
            return _apply_ordinal_guard(98.5, "exact_alias", "alias_compact", qv, 0)

    # 3. Short-string guard (< 4 chars compact key)
    q_clen = len(q_bundle.compact_key)
    c_clen = len(c_bundle.compact_key)
    if q_clen < 4 or c_clen < 4:
        # Allow clean whole-word prefix on >= 3 char tokens, never auto-eligible
        if q_clen >= 3 and c_bundle.norm_name.startswith(q_bundle.norm_name + " "):
            return StringSimilarityResult(
                score=78.0,
                tier="prefix",
                method="short_prefix",
                auto_eligible=False,
                ordinal_conflict=ordinal_conflict,
            )
        return StringSimilarityResult(
            score=0.0,
            tier="rejected",
            method="short_string_guard",
            auto_eligible=False,
            ordinal_conflict=ordinal_conflict,
        )

    # 4. Phonetic exact match
    if q_bundle.phonetic_key and q_bundle.phonetic_key == c_bundle.phonetic_key:
        dist = _damerau_levenshtein(q_bundle.compact_key, c_bundle.compact_key)
        return _apply_ordinal_guard(96.0, "phonetic", "indic_phonetic", None, dist)

    # 5. Blended fuzzy score across all variants
    phon_ratio, _, _ = _fuzzy_metrics(q_bundle.phonetic_key, c_bundle.phonetic_key) if (
        q_bundle.phonetic_key and c_bundle.phonetic_key
    ) else (0.0, 0.0, 0.0)

    best_score = 0.0
    best_dist = 999
    best_alias: str | None = None
    best_method = "rapidfuzz"
    best_is_subset = False

    q_prepared = [
        (qv, qv.split(), set(qv.split()), _NON_ALNUM_RE.sub("", qv))
        for qv in q_variants[:8]
    ]
    q_prepared = [item for item in q_prepared if item[3]]
    c_prepared = [
        (cv, cv.split(), set(cv.split()), _NON_ALNUM_RE.sub("", cv))
        for cv in c_variants[:8]
    ]
    c_prepared = [item for item in c_prepared if item[3]]

    for qv, q_toks, q_tok_set, q_comp in q_prepared:
        for cv, c_toks, c_tok_set, c_comp in c_prepared:
            ratio, t_sort, t_set = _fuzzy_metrics(qv, cv)
            comp_ratio, _, _ = _fuzzy_metrics(q_comp, c_comp)
            base = max(
                0.40 * ratio + 0.30 * t_sort + 0.15 * t_set + 0.15 * phon_ratio,
                0.82 * comp_ratio + 0.18 * phon_ratio,
            )

            is_subset = bool(
                q_toks
                and c_toks
                and q_tok_set.issubset(c_tok_set)
                and len(q_comp) >= 4
            )
            if cv.startswith(qv + " "):
                cov = len(q_comp) / max(len(c_comp), 1)
                base = max(base, 82.0 + 11.0 * cov)
                is_subset = True
            elif is_subset:
                cov = len(q_toks) / max(len(c_toks), 1)
                base = max(base, 80.0 + 11.0 * cov)

            dist = _damerau_levenshtein(q_comp, c_comp)
            if not is_subset:
                allowed = _max_allowed_edit_distance(max(len(q_comp), len(c_comp)))
                if dist > allowed:
                    base = min(base, 58.0)

            base = min(base, 95.0)
            if base > best_score:
                best_score = base
                best_dist = dist
                best_alias = cv if cv != c_bundle.norm_name else (qv if qv != q_bundle.norm_name else None)
                best_is_subset = is_subset
                best_method = "token_subset" if is_subset else "indic_fuzzy"

    # Check edit-distance auto-eligibility for non-subset matches
    result = _apply_ordinal_guard(best_score, "fuzzy", best_method, best_alias, best_dist)
    if not best_is_subset:
        allowed = _max_allowed_edit_distance(max(q_clen, c_clen))
        if best_dist > allowed:
            return StringSimilarityResult(
                score=round(min(result.score, 58.0), 3),
                tier="review",
                method="edit_distance_capped",
                matched_alias=result.matched_alias,
                edit_distance=best_dist,
                auto_eligible=False,
                ordinal_conflict=result.ordinal_conflict,
            )
    return result


def _bbox_contains_point(bbox: Sequence[float] | None, lat: float, lon: float) -> bool:
    if not bbox or len(bbox) != 4:
        return False
    minx, miny, maxx, maxy = (float(bbox[0]), float(bbox[1]), float(bbox[2]), float(bbox[3]))
    return minx <= lon <= maxx and miny <= lat <= maxy


def _bboxes_intersect(
    a: Sequence[float] | None,
    b: Sequence[float] | None,
) -> bool:
    if not a or not b or len(a) != 4 or len(b) != 4:
        return False
    return (
        float(a[2]) >= float(b[0])
        and float(a[0]) <= float(b[2])
        and float(a[3]) >= float(b[1])
        and float(a[1]) <= float(b[3])
    )


def _parent_matches(requested: str | None, candidate: str | None, *, is_state: bool = False) -> bool:
    if not requested or not candidate:
        return False
    if is_state:
        rk = canonical_state_key(requested)
        ck = canonical_state_key(candidate)
        if rk and ck and rk == ck:
            return True
    qb = normalize_name_bundle(requested, include_state_abbreviations=is_state)
    cb = normalize_name_bundle(candidate, include_state_abbreviations=is_state)
    sim = score_string_similarity(qb, cb)
    return sim.score >= 86.0


def score_hybrid_candidate(
    *,
    name_sim: StringSimilarityResult | None,
    entity_type: str,
    entity_name: str,
    candidate_state: str | None = None,
    candidate_district: str | None = None,
    candidate_tehsil: str | None = None,
    candidate_lat: float | None = None,
    candidate_lon: float | None = None,
    candidate_bbox: Sequence[float] | None = None,
    requested_state: str | None = None,
    requested_district: str | None = None,
    requested_tehsil: str | None = None,
    hierarchy_parts: Sequence[str] = (),
    query_lat: float | None = None,
    query_lon: float | None = None,
    query_bbox: Sequence[float] | None = None,
    view_bbox: Sequence[float] | None = None,
    radius_km: float | None = None,
    bias_lat: float | None = None,
    bias_lon: float | None = None,
    zoom: float | None = None,
    soft_hierarchy: bool = False,
    anchor_label: str | None = None,
    pasteable_code: str | None = None,
    digipin_display: str | None = None,
    typed_query: bool = False,
    id_matched: bool = False,
    priority_boost: float = 0.0,
) -> dict[str, Any]:
    """Combine S_str + S_hier + S_geo + S_prior and compute geodesic relative metadata."""

    s_str = 100.0 if id_matched else (name_sim.score if name_sim is not None else 0.0)

    # S_hier (+15 parent agreement / -30 conflict)
    s_hier = 0.0
    hier_checks = 0
    hier_hits = 0
    hier_conflicts = 0

    if requested_state:
        hier_checks += 1
        if candidate_state:
            if _parent_matches(requested_state, candidate_state, is_state=True):
                hier_hits += 1
            else:
                hier_conflicts += 1
    if requested_district:
        hier_checks += 1
        if candidate_district:
            if _parent_matches(requested_district, candidate_district, is_state=False):
                hier_hits += 1
            else:
                hier_conflicts += 1
    if requested_tehsil:
        hier_checks += 1
        if candidate_tehsil:
            if _parent_matches(requested_tehsil, candidate_tehsil, is_state=False):
                hier_hits += 1
            else:
                hier_conflicts += 1

    # Handle flexible 2-part comma hints (could match state, district, or tehsil)
    if hierarchy_parts and not (requested_state and requested_district):
        for hpart in hierarchy_parts:
            matched_any = any(
                [
                    candidate_state and _parent_matches(hpart, candidate_state, is_state=True),
                    candidate_district and _parent_matches(hpart, candidate_district, is_state=False),
                    candidate_tehsil and _parent_matches(hpart, candidate_tehsil, is_state=False),
                ]
            )
            if matched_any:
                hier_hits += 1
                hier_checks += 1
            elif candidate_state or candidate_district:
                hier_conflicts += 1
                hier_checks += 1

    if soft_hierarchy:
        s_hier = min(6.0, 2.0 * hier_hits)
    elif hier_conflicts > 0:
        s_hier = -30.0 * hier_conflicts
    elif hier_checks > 0 and hier_hits > 0:
        s_hier = 15.0 if hier_hits == hier_checks else 10.0

    # S_geo (+20 containment, up to +15 radial proximity, zoom-adaptive view_bbox & nearby bias)
    s_geo = 0.0
    distance_km: float | None = None
    bearing: str | None = None
    relative_phrase: str | None = None
    in_view = False
    if view_bbox is not None and len(view_bbox) == 4:
        if candidate_bbox is not None and _bboxes_intersect(view_bbox, candidate_bbox):
            in_view = True
        elif (
            candidate_lat is not None
            and candidate_lon is not None
            and _bbox_contains_point(view_bbox, float(candidate_lat), float(candidate_lon))
        ):
            in_view = True

    ref_lat = query_lat if query_lat is not None else bias_lat
    ref_lon = query_lon if query_lon is not None else bias_lon

    if (
        ref_lat is not None
        and ref_lon is not None
        and candidate_lat is not None
        and candidate_lon is not None
    ):
        dist, brg = haversine_km_and_bearing(ref_lat, ref_lon, float(candidate_lat), float(candidate_lon))
        distance_km = round(dist, 3)
        bearing = brg
        if pasteable_code or anchor_label:
            relative_phrase = format_relative_phrase(
                float(candidate_lat),
                float(candidate_lon),
                pasteable_code=pasteable_code or f"{float(candidate_lat):.5f},{float(candidate_lon):.5f}",
                digipin_display=digipin_display,
                entity_label=entity_name or None,
                tehsil=candidate_tehsil,
                district=candidate_district,
                state=candidate_state,
                ref_landmark_lat=ref_lat,
                ref_landmark_lon=ref_lon,
                ref_landmark_name=anchor_label or "query anchor",
            )
        else:
            relative_phrase = (
                "At query point"
                if dist < 0.15
                else f"{dist:.1f} km {brg} of query anchor"
            )

    contained = False
    if query_lat is not None and query_lon is not None:
        if _bbox_contains_point(candidate_bbox, query_lat, query_lon):
            s_geo += 20.0
            contained = True
        if distance_km is not None:
            scale = max(float(radius_km or 25.0), 1.0)
            if radius_km is not None:
                if distance_km <= scale:
                    s_geo += 15.0 * max(0.0, 1.0 - (distance_km / scale))
                else:
                    s_geo -= 15.0
            elif not contained:
                s_geo += 15.0 * math.exp(-distance_km / 25.0)
    elif query_bbox is not None and candidate_bbox is not None:
        if _bboxes_intersect(query_bbox, candidate_bbox):
            s_geo += 20.0
    elif in_view:
        if zoom is not None and zoom >= 13.0:
            s_geo += 18.0
            decay_km = 12.0
        elif zoom is not None and zoom >= 10.0:
            s_geo += 13.0
            decay_km = 30.0
        else:
            s_geo += 10.0
            decay_km = 60.0
        if distance_km is not None:
            s_geo += 4.0 * math.exp(-distance_km / decay_km)
    elif bias_lat is not None and bias_lon is not None and distance_km is not None:
        if zoom is not None and zoom >= 13.0:
            s_geo += 14.0 * math.exp(-distance_km / 18.0)
        elif zoom is not None and zoom >= 10.0:
            s_geo += 11.0 * math.exp(-distance_km / 40.0)
        else:
            s_geo += 8.0 * math.exp(-distance_km / 75.0)

    # S_prior (only when untyped and not pure coordinate/ID lookup)
    s_prior = 0.0 if typed_query else ENTITY_LEVEL_PRIORS.get(entity_type, 0.0)
    s_tie = min(max(float(priority_boost or 0.0), 0.0), 1.5)

    total_score = s_str + s_hier + s_geo + s_prior + s_tie
    return {
        "score": round(total_score, 3),
        "name_score": round(s_str, 3),
        "hierarchy_score": round(s_hier, 3),
        "spatial_score": round(s_geo, 3),
        "prior_score": round(s_prior, 3),
        "in_view": in_view,
        "tier": "id_exact" if id_matched else (name_sim.tier if name_sim else "spatial"),
        "method": "id_lookup" if id_matched else (name_sim.method if name_sim else "spatial"),
        "matched_alias": None if id_matched else (name_sim.matched_alias if name_sim else None),
        "auto_eligible": True if id_matched else (
            bool(name_sim.auto_eligible) and (soft_hierarchy or hier_conflicts == 0)
            if name_sim is not None
            else True
        ),
        "distance_km": distance_km,
        "bearing": bearing,
        "relative_phrase": relative_phrase,
    }


def assign_confidence_and_margins(
    scored_results: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    """Sort candidates by hybrid score and assign margin and confidence bands."""

    if not scored_results:
        return []

    scored_results.sort(
        key=lambda r: (
            -float((r.get("match_meta") or {}).get("score", 0.0)),
            -float((r.get("match_meta") or {}).get("name_score", 0.0)),
            -ENTITY_LEVEL_PRIORS.get(str(r.get("entity_type") or ""), 0.0),
            str(r.get("name") or ""),
            str(r.get("entity_id") or ""),
        )
    )

    top_score = float((scored_results[0].get("match_meta") or {}).get("score", 0.0))

    # Precompute top-1 and top-2 scores per entity_type in O(N) instead of O(N^2)
    by_type_top2: dict[str, tuple[float, float]] = {}
    for item in scored_results:
        et = str(item.get("entity_type") or "")
        sc = float((item.get("match_meta") or {}).get("score", 0.0))
        prev1, prev2 = by_type_top2.get(et, (-1e9, -1e9))
        if sc >= prev1:
            by_type_top2[et] = (sc, prev1)
        elif sc > prev2:
            by_type_top2[et] = (prev1, sc)

    for idx, item in enumerate(scored_results):
        meta = item.setdefault("match_meta", {})
        cur_score = float(meta.get("score", 0.0))
        if idx == 0:
            next_score = (
                float((scored_results[1].get("match_meta") or {}).get("score", 0.0))
                if len(scored_results) > 1
                else 0.0
            )
            margin = round(cur_score - next_score, 3) if len(scored_results) > 1 else round(cur_score, 3)
        else:
            margin = round(cur_score - top_score, 3)

        et = str(item.get("entity_type") or "")
        best_et, second_et = by_type_top2.get(et, (-1e9, -1e9))
        if second_et <= -1e8:
            same_type_margin = round(cur_score, 3)
        else:
            other_best = second_et if abs(cur_score - best_et) < 1e-9 else best_et
            same_type_margin = round(cur_score - other_best, 3)

        name_score = float(meta.get("name_score", 0.0))
        hier_score = float(meta.get("hierarchy_score", 0.0))
        auto_ok = bool(meta.get("auto_eligible", False))
        tier = str(meta.get("tier") or "")

        if tier == "id_exact" or (
            name_score >= 99.0 and hier_score >= 0.0 and auto_ok and (margin >= 2.0 or same_type_margin >= 3.0 or len(scored_results) == 1)
        ):
            confidence = "exact"
        elif auto_ok and hier_score >= 0.0 and name_score >= 84.0 and (
            margin >= 5.0 or same_type_margin >= 5.0 or len(scored_results) == 1 or name_score >= 96.0
        ):
            confidence = "high"
        elif cur_score >= 70.0 and hier_score >= 0.0:
            confidence = "medium"
        else:
            confidence = "review"

        meta["margin"] = margin
        meta["same_type_margin"] = same_type_margin
        meta["confidence"] = confidence

    return scored_results

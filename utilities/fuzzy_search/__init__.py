"""Pan-India Indic-aware fuzzy, phonetic, alias, location-code, ID, and geospatial search."""

from __future__ import annotations

from .engine import (
    AmbiguousLocationError,
    resolve_admin_hierarchy_fuzzy,
    search_anything,
    search_nearby,
)
from .gazetteer import (
    PanIndiaGazetteer,
    clear_gazetteer_caches,
    get_gazetteer,
    resolve_gazetteer_path,
)
from .normalizer import (
    INDIA_PLACE_ALIASES,
    NormalizedNameBundle,
    STATE_ALIAS_GROUPS,
    canonical_state_key,
    expand_name_variants,
    extract_numeric_tokens,
    fold_indic_digits,
    fold_indic_phonetic,
    is_generic_toponym,
    normalize_name_bundle,
    to_ascii,
    translate_indic_digits,
    transliterate_indic_script,
    transliterate_indic_scripts,
)
from .query_parser import (
    ENTITY_TYPE_ALIASES,
    FACILITY_SUBTYPE_KEYWORDS,
    PIPELINE_INTENT_ALIASES,
    ParsedQuery,
    geodesic_destination,
    normalize_entity_type,
    parse_universal_query,
)
from .scorer import (
    StringSimilarityResult,
    assign_confidence_and_margins,
    score_hybrid_candidate,
    score_string_similarity,
)

__all__ = [
    "AmbiguousLocationError",
    "ENTITY_TYPE_ALIASES",
    "FACILITY_SUBTYPE_KEYWORDS",
    "INDIA_PLACE_ALIASES",
    "NormalizedNameBundle",
    "PIPELINE_INTENT_ALIASES",
    "PanIndiaGazetteer",
    "ParsedQuery",
    "STATE_ALIAS_GROUPS",
    "StringSimilarityResult",
    "assign_confidence_and_margins",
    "canonical_state_key",
    "clear_gazetteer_caches",
    "expand_name_variants",
    "extract_numeric_tokens",
    "fold_indic_digits",
    "fold_indic_phonetic",
    "geodesic_destination",
    "get_gazetteer",
    "is_generic_toponym",
    "normalize_entity_type",
    "normalize_name_bundle",
    "parse_universal_query",
    "resolve_admin_hierarchy_fuzzy",
    "resolve_gazetteer_path",
    "score_hybrid_candidate",
    "score_string_similarity",
    "search_anything",
    "search_nearby",
    "to_ascii",
    "translate_indic_digits",
    "transliterate_indic_script",
    "transliterate_indic_scripts",
]

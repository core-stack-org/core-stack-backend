"""Admin-boundary selection helpers for local pipelines."""

from __future__ import annotations

import re
import sqlite3
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Sequence

import pandas as pd

try:
    from utilities.constants import ADMIN_BOUNDARY_GPKG
except ImportError:
    ADMIN_BOUNDARY_GPKG = "data/base_resources/cs_admin_standard.gpkg"

from .gpkg import (
    IndexSpec,
    column_expression,
    ensure_indexes,
    lower_key_expression,
    quote_identifier,
    read_features,
    read_table,
)


ADMIN_TABLE = "cs_admin_standard"
ADMIN_GEOMETRY_COLUMN = "geom"
ADMIN_DEFAULT_COLUMNS = (
    "fid",
    "state_name",
    "district_name",
    "TEHSIL",
    "pc11_state_id",
    "pc11_district_id",
    "pc11_subdistrict_id",
    "pc11_village_id",
    "village_id",
    "NAME",
)
ADMIN_PRESENTATION_COLUMNS = (
    "index",
    "state_id",
    "district_id",
    "tehsil_id",
    "village_id",
    "state_name",
    "district_name",
    "tehsil_name",
    "village_name",
)
#: Shared descriptions for the standard admin columns emitted by every local
#: pipeline output, used to build column dictionaries and README references.
ADMIN_COLUMN_DESCRIPTIONS = {
    "index": "Stable row index of the village in the Core Stack standard admin boundary.",
    "state_id": "Census 2011 (PC11) state code.",
    "district_id": "Census 2011 (PC11) district code.",
    "tehsil_id": "Census 2011 (PC11) sub-district (tehsil/block) code.",
    "village_id": "Core Stack village identifier used for keyed dataset joins.",
    "state_name": "State name.",
    "district_name": "District name.",
    "tehsil_name": "Tehsil/block name.",
    "village_name": "Village name.",
}

INTERNAL_ADMIN_COLUMNS = (
    "fid",
    "cs_feature_id",
    "cs_admin_uid",
    "core_admin_uid",
    "pc11_state_id",
    "pc11_district_id",
    "pc11_subdistrict_id",
    "pc11_village_id",
    "TEHSIL",
    "NAME",
)


class AdminScopeNotFound(ValueError):
    """The requested state/district/tehsil is absent from the admin boundary."""


def is_internal_admin_column(column: Any) -> bool:
    """Return true for fixed source admin fields that should not leak to outputs."""

    return str(column) in INTERNAL_ADMIN_COLUMNS


def normalize_scope_name(value: Any) -> str | None:
    """Normalize API-safe separators without changing an admin name."""

    if value is None:
        return None
    text = re.sub(r"_+", " ", str(value).strip())
    return " ".join(text.split()) or None


def normalize_key(value: Any) -> str:
    """Normalize an admin name for consistent lowercase lookup."""

    return (normalize_scope_name(value) or "").lower()


def admin_name_match_keys(value: Any) -> frozenset[str]:
    """Return conservative comparison keys for common admin-name spellings."""

    text = normalize_scope_name(value) or ""
    variants = [text]
    variants.extend(re.findall(r"\(([^()]*)\)", text))
    variants.append(re.sub(r"\([^()]*\)", " ", text))
    keys: set[str] = set()
    for variant in variants:
        words = re.sub(r"[^0-9a-z]+", " ", variant.lower()).split()
        if words:
            keys.add(" ".join(words))
            keys.add("".join(words))
    return frozenset(keys)


def _score_admin_candidates(
    candidates: Sequence[str],
    requested: str,
    *,
    is_state: bool = False,
) -> list[tuple[str, float, str, bool]]:
    """Score candidate admin names with Indic normalization, aliases, and phonetic similarity."""

    from utilities.fuzzy_search.normalizer import (
        INDIA_PLACE_ALIASES,
        canonical_state_key,
        normalize_name_bundle,
    )
    from utilities.fuzzy_search.scorer import score_string_similarity

    unique_cands: list[str] = []
    seen_c: set[str] = set()
    for c in candidates:
        s = str(c or "").strip()
        if s and s not in seen_c:
            seen_c.add(s)
            unique_cands.append(s)

    if not unique_cands or not str(requested or "").strip():
        return []

    req_bundle = normalize_name_bundle(requested, include_state_abbreviations=is_state)
    req_sk = canonical_state_key(requested) if is_state else ""
    req_aliases: set[str] = set(req_bundle.variants) | ({req_bundle.norm_name} if req_bundle.norm_name else set())

    scored: list[tuple[str, float, str, bool]] = []
    for cand in unique_cands:
        c_bundle = normalize_name_bundle(cand, include_state_abbreviations=is_state)
        sim = score_string_similarity(req_bundle, c_bundle)
        score = float(sim.score)
        tier = sim.tier
        auto_ok = bool(sim.auto_eligible)

        if is_state and req_sk:
            cand_sk = canonical_state_key(cand)
            # 1-to-1 historic state renames (Orissa<->Odisha, Uttaranchal<->Uttarakhand, Chhatisgarh<->Chhattisgarh, Pondicherry<->Puducherry)
            cand_aliases: set[str] = set(c_bundle.variants) | ({c_bundle.norm_name} if c_bundle.norm_name else set())
            alias_matched = any(
                alt in cand_aliases
                for v in req_aliases
                for alt in INDIA_PLACE_ALIASES.get(v, ())
            )
            if alias_matched:
                score = max(score, 99.0)
                tier = "exact_alias"
                auto_ok = True
            elif score < 95.0 and cand_sk == req_sk:
                # Combined legacy/split states (e.g. Telangana <-> Andhra Pradesh) only as tiebreak fallback
                score = max(score, 85.0)
                tier = "state_group"

        scored.append((cand, score, tier, auto_ok))

    scored.sort(key=lambda item: (-item[1], item[0]))
    return scored


def _unique_admin_name_match(
    candidates: Sequence[str],
    requested: str,
    label: str,
    *,
    is_state: bool = False,
) -> str:
    """Resolve one admin name cleanly: exact first, conservative keys second, Indic fuzzy fallback."""

    unique_cands = list(dict.fromkeys(str(c) for c in candidates if c and str(c).strip()))
    exact = [
        candidate
        for candidate in unique_cands
        if normalize_key(candidate) == normalize_key(requested)
    ]
    if len(exact) == 1:
        return exact[0]

    requested_keys = admin_name_match_keys(requested)
    matches = [
        candidate
        for candidate in unique_cands
        if requested_keys & admin_name_match_keys(candidate)
    ]
    if len(matches) == 1:
        return matches[0]
    if len(matches) > 1:
        raise AdminScopeNotFound(
            f"Could not uniquely resolve {label} {requested!r}. "
            f"Closest matches: {', '.join(matches[:5])}."
        )

    scored = _score_admin_candidates(unique_cands, requested, is_state=is_state)
    if scored:
        top_cand, top_score, _top_tier, auto_ok = scored[0]
        next_score = scored[1][1] if len(scored) > 1 else 0.0
        margin = top_score - next_score if len(scored) > 1 else top_score
        high_conf = auto_ok and (
            (top_score >= 99.0 and (len(scored) == 1 or margin >= 2.0))
            or (top_score >= 85.0 and (len(scored) == 1 or margin >= 5.0 or top_score >= 96.0 and margin >= 3.0))
        )
        if high_conf:
            return top_cand
        suggestions = [item[0] for item in scored[:5] if item[1] >= 55.0]
        if suggestions:
            raise AdminScopeNotFound(
                f"Could not uniquely resolve {label} {requested!r}. "
                f"Closest matches: {', '.join(suggestions)}."
            )

    raise AdminScopeNotFound(
        f"Could not uniquely resolve {label} {requested!r}."
    )


def resolve_registration_scope(scope: "AdminScope") -> "AdminScope":
    """Resolve a tehsil scope to the exact names stored in Django."""

    if not (scope.state_name and scope.district_name and scope.tehsil_name):
        raise ValueError(
            "Layer registration requires state, district, and tehsil names."
        )

    from geoadmin.models import DistrictSOI, StateSOI, TehsilSOI

    def unique_match(queryset, field: str, requested: str, label: str, *, is_state: bool = False):
        exact = list(queryset.filter(**{f"{field}__iexact": requested})[:2])
        if len(exact) == 1:
            return exact[0]
        rows = list(queryset)
        by_name: dict[str, Any] = {}
        names: list[str] = []
        for item in rows:
            val = getattr(item, field, None)
            if val and str(val).strip():
                s = str(val).strip()
                if s not in by_name:
                    by_name[s] = item
                    names.append(s)
        try:
            matched_name = _unique_admin_name_match(names, requested, label, is_state=is_state)
            return by_name[matched_name]
        except AdminScopeNotFound as exc:
            raise ValueError(
                str(exc).replace(".", " for layer registration.", 1)
                if str(exc).endswith(".")
                else f"Could not uniquely resolve {label} {requested!r} for layer registration."
            ) from exc

    state = unique_match(
        StateSOI.objects.all(),
        "state_name",
        scope.state_name,
        "state",
        is_state=True,
    )
    district = unique_match(
        DistrictSOI.objects.filter(state=state),
        "district_name",
        scope.district_name,
        "district",
    )
    tehsil = unique_match(
        TehsilSOI.objects.filter(district=district),
        "tehsil_name",
        scope.tehsil_name,
        "tehsil",
    )
    return AdminScope(
        level=scope.level,
        state_name=state.state_name,
        district_name=district.district_name,
        tehsil_name=tehsil.tehsil_name,
        village_ids=scope.village_ids,
    )


def format_admin_name(value: Any) -> str | None:
    """Return a readable title-case admin name without changing lookup keys."""

    if value is None or value != value:
        return None
    text = re.sub(r"\s+", " ", str(value).strip())
    if not text:
        return None
    text = re.sub(r"\s*-\s*", " - ", text)
    text = re.sub(r"(?<=\b[A-Za-z])\.(?=[A-Za-z]\b)", ". ", text)
    text = re.sub(r"(?<=\b[A-Za-z])\.(?=[A-Za-z]\.)", ". ", text)
    text = re.sub(r"\s+", " ", text)

    words: list[str] = []
    for word in text.split(" "):
        if word == "-":
            words.append(word)
            continue
        pieces = word.split(".")
        if len(pieces) > 1:
            formatted = ".".join(piece.upper() if len(piece) == 1 else piece.title() for piece in pieces)
            words.append(formatted)
            continue
        words.append(f"{word.upper()}." if len(word) == 1 and word.isalpha() else word.title())
    return " ".join(words)


def admin_presentation_frame(rows: Any, *, include_geometry: bool = False):
    """Return standard, compact admin columns for user-facing outputs."""

    frame = rows.copy()
    rename_map = {
        "fid": "index",
        "pc11_state_id": "state_id",
        "pc11_district_id": "district_id",
        "pc11_subdistrict_id": "tehsil_id",
        "TEHSIL": "tehsil_name",
        "NAME": "village_name",
    }
    frame = frame.rename(columns={src: dst for src, dst in rename_map.items() if src in frame.columns})
    for column in ("state_name", "district_name", "tehsil_name", "village_name"):
        if column in frame.columns:
            frame[column] = frame[column].map(format_admin_name)
    columns = [column for column in ADMIN_PRESENTATION_COLUMNS if column in frame.columns]
    if include_geometry and "geometry" in frame.columns:
        columns.append("geometry")
    return frame[columns].copy()


def admin_output_frame(
    rows: Any,
    *,
    value_columns: Sequence[str] = (),
    include_geometry: bool = False,
):
    """Return a user-facing frame with standard admin columns and configured values."""

    frame = rows.copy()
    presentation = admin_presentation_frame(frame, include_geometry=False)
    ordered = list(presentation.columns)
    for column in value_columns:
        if (
            column in frame.columns
            and column not in ordered
            and not is_internal_admin_column(column)
        ):
            ordered.append(column)
    output = frame.rename(
        columns={
            "fid": "index",
            "pc11_state_id": "state_id",
            "pc11_district_id": "district_id",
            "pc11_subdistrict_id": "tehsil_id",
            "TEHSIL": "tehsil_name",
            "NAME": "village_name",
        }
    )
    for column in ("state_name", "district_name", "tehsil_name", "village_name"):
        if column in output.columns:
            output[column] = output[column].map(format_admin_name)
    if include_geometry and "geometry" in frame.columns:
        ordered.append("geometry")
    return output.reindex(columns=ordered)


def _repo_path(path: str | Path, base_dir: str | Path | None = None) -> Path:
    path = Path(path)
    if path.is_absolute():
        return path
    return Path(base_dir or Path.cwd()) / path


def _as_tuple(value: Any) -> tuple[Any, ...]:
    if value is None:
        return ()
    if isinstance(value, (list, tuple, set)):
        return tuple(value)
    return (value,)


@dataclass(frozen=True)
class AdminScope:
    """Administrative selection requested by an API or CLI request."""

    level: str
    state_name: str | None = None
    district_name: str | None = None
    tehsil_name: str | None = None
    village_ids: tuple[Any, ...] = field(default_factory=tuple)

    @classmethod
    def from_mapping(cls, data: dict[str, Any]) -> "AdminScope":
        """Build a scope from common API/CLI key names."""

        return cls(
            level=str(data.get("level") or data.get("scope_level") or "tehsil").lower(),
            state_name=normalize_scope_name(data.get("state_name") or data.get("state")),
            district_name=normalize_scope_name(
                data.get("district_name") or data.get("district")
            ),
            tehsil_name=normalize_scope_name(
                data.get("tehsil_name") or data.get("block_name") or data.get("block")
            ),
            village_ids=_as_tuple(data.get("village_ids") or data.get("village_id")),
        )


@dataclass
class AdminSelection:
    """Rows and identifiers selected from the standard admin boundary."""

    scope: AdminScope
    rows: Any
    created_indexes: list[str]
    where_sql: str
    params: tuple[Any, ...]

    @property
    def village_ids(self) -> list[Any]:
        if "village_id" not in self.rows.columns:
            return []
        return self.rows["village_id"].dropna().drop_duplicates().tolist()

    @property
    def pc11_village_ids(self) -> list[Any]:
        if "pc11_village_id" not in self.rows.columns:
            return []
        return self.rows["pc11_village_id"].dropna().drop_duplicates().tolist()

    def id_frame(self) -> pd.DataFrame:
        """Return the standard identifier columns for joins and QA."""

        columns = [col for col in ADMIN_DEFAULT_COLUMNS if col in self.rows.columns]
        return pd.DataFrame(self.rows[columns]).copy()


class CSAdminSource:
    """Fast selector for `data/base_layers/admin-boundary/cs_admin_standard.gpkg`."""

    def __init__(
        self,
        path: str | Path = ADMIN_BOUNDARY_GPKG,
        *,
        table_name: str = ADMIN_TABLE,
        base_dir: str | Path | None = None,
    ) -> None:
        self.path = _repo_path(path, base_dir)
        if not self.path.exists() and str(path) == str(ADMIN_BOUNDARY_GPKG):
            try:
                from .data_paths import resolve_data_path

                for candidate_rel in (
                    str(ADMIN_BOUNDARY_GPKG),
                    "data/base_resources/cs_admin_standard.gpkg",
                ):
                    cand = resolve_data_path(candidate_rel, base_dir=base_dir)
                    if cand.exists():
                        self.path = cand
                        break
            except Exception:
                pass
        self.table_name = table_name

    @property
    def required_indexes(self) -> tuple[IndexSpec, ...]:
        """Indexes used by standard local admin lookups."""

        table = self.table_name
        return (
            IndexSpec(
                name=f"idx_{table}_lower_state_district_tehsil",
                table=table,
                expressions=(
                    lower_key_expression("state_name"),
                    lower_key_expression("district_name"),
                    lower_key_expression("TEHSIL"),
                ),
            ),
            IndexSpec(
                name=f"idx_{table}_village_id",
                table=table,
                expressions=(column_expression("village_id"),),
            ),
            IndexSpec(
                name=f"idx_{table}_pc11_village_id",
                table=table,
                expressions=(column_expression("pc11_village_id"),),
            ),
        )

    def ensure_indexes(self) -> list[str]:
        """Create missing admin lookup indexes once."""

        return ensure_indexes(self.path, self.required_indexes)

    def resolve_scope(self, scope: AdminScope) -> AdminScope:
        """Resolve exact, alias, fuzzy, or parent-inferred admin names in the GPKG."""

        level = scope.level.lower()
        if level == "village":
            return scope

        state_in = scope.state_name
        district_in = scope.district_name
        tehsil_in = scope.tehsil_name

        with sqlite3.connect(self.path) as connection:
            table = quote_identifier(self.table_name)
            st_col = quote_identifier("state_name")
            dt_col = quote_identifier("district_name")
            th_col = quote_identifier("TEHSIL")

            # Case 1: state_name omitted (e.g. district="Anantapur" or tehsil="Kurseong")
            if not state_in and (district_in or tehsil_in):
                if district_in and not (level in {"tehsil", "block"} and tehsil_in):
                    pairs = connection.execute(
                        f"SELECT DISTINCT {st_col}, {dt_col} FROM {table}"
                    ).fetchall()
                    valid_pairs = [(str(s), str(d)) for s, d in pairs if s and d]
                    exact_p = [
                        (s, d) for s, d in valid_pairs if normalize_key(d) == normalize_key(district_in)
                    ]
                    if len(exact_p) == 1:
                        return AdminScope(
                            level=scope.level,
                            state_name=exact_p[0][0],
                            district_name=exact_p[0][1],
                            tehsil_name=None,
                            village_ids=scope.village_ids,
                        )
                    if len(exact_p) > 1:
                        opts = [f"{d} ({s})" for s, d in exact_p[:5]]
                        raise AdminScopeNotFound(
                            f"Ambiguous district {district_in!r} across states. Closest matches: {', '.join(opts)}."
                        )
                    scored = _score_admin_candidates([d for _, d in valid_pairs], district_in)
                    top_name = _unique_admin_name_match([d for _, d in valid_pairs], district_in, "district") if scored else None
                    matched_p = [(s, d) for s, d in valid_pairs if d == top_name]
                    if len(matched_p) != 1:
                        opts = [f"{d} ({s})" for s, d in matched_p[:5]]
                        raise AdminScopeNotFound(
                            f"Could not uniquely resolve district {district_in!r}. Closest matches: {', '.join(opts)}."
                        )
                    return AdminScope(
                        level=scope.level,
                        state_name=matched_p[0][0],
                        district_name=matched_p[0][1],
                        tehsil_name=None,
                        village_ids=scope.village_ids,
                    )

                if tehsil_in:
                    triples = connection.execute(
                        f"SELECT DISTINCT {st_col}, {dt_col}, {th_col} FROM {table}"
                    ).fetchall()
                    valid_triples = [
                        (str(s), str(d), str(t)) for s, d, t in triples if s and d and t
                    ]
                    if district_in:
                        d_cands = [d for _, d, _ in valid_triples]
                        try:
                            d_match = _unique_admin_name_match(d_cands, district_in, "district")
                        except AdminScopeNotFound:
                            # Disambiguate using both district & tehsil
                            d_scored = {c: sc for c, sc, _, _ in _score_admin_candidates(d_cands, district_in)}
                            filtered_triples = [tr for tr in valid_triples if d_scored.get(tr[1], 0.0) >= 80.0]
                        else:
                            filtered_triples = [tr for tr in valid_triples if tr[1] == d_match]
                    else:
                        filtered_triples = valid_triples

                    exact_t = [
                        tr for tr in filtered_triples if normalize_key(tr[2]) == normalize_key(tehsil_in)
                    ]
                    if len(exact_t) == 1:
                        return AdminScope(
                            level=scope.level,
                            state_name=exact_t[0][0],
                            district_name=exact_t[0][1],
                            tehsil_name=exact_t[0][2],
                            village_ids=scope.village_ids,
                        )
                    if len(exact_t) > 1:
                        opts = [f"{t} ({d}, {s})" for s, d, t in exact_t[:5]]
                        raise AdminScopeNotFound(
                            f"Ambiguous tehsil {tehsil_in!r}. Closest matches: {', '.join(opts)}."
                        )
                    t_cands = [t for _, _, t in filtered_triples]
                    t_match = _unique_admin_name_match(t_cands, tehsil_in, "tehsil")
                    matched_tr = [tr for tr in filtered_triples if tr[2] == t_match]
                    if len(matched_tr) != 1:
                        opts = [f"{t} ({d}, {s})" for s, d, t in matched_tr[:5]]
                        raise AdminScopeNotFound(
                            f"Could not uniquely resolve tehsil {tehsil_in!r}. Closest matches: {', '.join(opts)}."
                        )
                    return AdminScope(
                        level=scope.level,
                        state_name=matched_tr[0][0],
                        district_name=matched_tr[0][1],
                        tehsil_name=matched_tr[0][2],
                        village_ids=scope.village_ids,
                    )

            # Case 2: state_name provided
            state_names = [
                row[0]
                for row in connection.execute(f"SELECT DISTINCT {st_col} FROM {table}")
                if row[0]
            ]
            state = _unique_admin_name_match(
                state_names, state_in or "", "state", is_state=True
            )
            district = district_in
            tehsil = tehsil_in

            # Case 2a: state + tehsil provided while district omitted
            if level in {"tehsil", "block"} and tehsil_in and not district_in:
                dt_pairs = [
                    (str(r[0]), str(r[1]))
                    for r in connection.execute(
                        f"SELECT DISTINCT {dt_col}, {th_col} FROM {table} "
                        f"WHERE {lower_key_expression('state_name')} = ?",
                        (normalize_key(state),),
                    )
                    if r[0] and r[1]
                ]
                exact_dt = [
                    (d, t) for d, t in dt_pairs if normalize_key(t) == normalize_key(tehsil_in)
                ]
                if len(exact_dt) == 1:
                    district, tehsil = exact_dt[0]
                elif len(exact_dt) > 1:
                    opts = [f"{t} ({d})" for d, t in exact_dt[:5]]
                    raise AdminScopeNotFound(
                        f"Ambiguous tehsil {tehsil_in!r} in {state}. Closest matches: {', '.join(opts)}."
                    )
                else:
                    t_match = _unique_admin_name_match([t for _, t in dt_pairs], tehsil_in, "tehsil")
                    m_pairs = [(d, t) for d, t in dt_pairs if t == t_match]
                    if len(m_pairs) != 1:
                        opts = [f"{t} ({d})" for d, t in m_pairs[:5]]
                        raise AdminScopeNotFound(
                            f"Could not uniquely resolve tehsil {tehsil_in!r} in {state}. Closest matches: {', '.join(opts)}."
                        )
                    district, tehsil = m_pairs[0]
                return AdminScope(
                    level=scope.level,
                    state_name=state,
                    district_name=district,
                    tehsil_name=tehsil,
                    village_ids=scope.village_ids,
                )

            if level in {"district", "tehsil", "block"}:
                district_names = [
                    row[0]
                    for row in connection.execute(
                        f"SELECT DISTINCT {dt_col} FROM {table} WHERE {lower_key_expression('state_name')} = ?",
                        (normalize_key(state),),
                    )
                    if row[0]
                ]
                district = _unique_admin_name_match(
                    district_names, district or "", "district"
                )
            if level in {"tehsil", "block"}:
                tehsil_names = [
                    row[0]
                    for row in connection.execute(
                        f"SELECT DISTINCT {th_col} "
                        f"FROM {table} "
                        f"WHERE {lower_key_expression('state_name')} = ? "
                        f"AND {lower_key_expression('district_name')} = ?",
                        (normalize_key(state), normalize_key(district)),
                    )
                    if row[0]
                ]
                tehsil = _unique_admin_name_match(
                    tehsil_names, tehsil or "", "tehsil"
                )
        return AdminScope(
            level=scope.level,
            state_name=state,
            district_name=district,
            tehsil_name=tehsil,
            village_ids=scope.village_ids,
        )

    def _resolve_scope_aliases(self, scope: AdminScope) -> AdminScope:
        """Backward-compatible alias resolving scope names in the GPKG."""

        return self.resolve_scope(scope)

    def _where_for_scope(self, scope: AdminScope) -> tuple[str, tuple[Any, ...]]:
        level = scope.level.lower()
        clauses: list[str] = []
        params: list[Any] = []

        if level in {"state", "district", "tehsil", "block"}:
            if not scope.state_name:
                raise ValueError("state_name is required for state/district/tehsil scopes")
            clauses.append(f"{lower_key_expression('state_name')} = ?")
            params.append(normalize_key(scope.state_name))

        if level in {"district", "tehsil", "block"}:
            if not scope.district_name:
                raise ValueError("district_name is required for district/tehsil scopes")
            clauses.append(f"{lower_key_expression('district_name')} = ?")
            params.append(normalize_key(scope.district_name))

        if level in {"tehsil", "block"}:
            if not scope.tehsil_name:
                raise ValueError("tehsil_name or block_name is required for tehsil scopes")
            clauses.append(f"{lower_key_expression('TEHSIL')} = ?")
            params.append(normalize_key(scope.tehsil_name))

        if level == "village":
            if not scope.village_ids:
                raise ValueError("village_ids are required for village scope")
            placeholders = ", ".join(["?"] * len(scope.village_ids))
            clauses.append(
                "("
                f"{quote_identifier('village_id')} IN ({placeholders}) OR "
                f"{quote_identifier('pc11_village_id')} IN ({placeholders})"
                ")"
            )
            values = list(scope.village_ids)
            params.extend(values)
            params.extend(values)

        if not clauses:
            raise ValueError(f"Unsupported admin scope level: {scope.level}")
        return " AND ".join(clauses), tuple(params)

    def read_scope(
        self,
        scope: AdminScope,
        *,
        columns: Sequence[str] | None = None,
        include_geometry: bool = True,
    ) -> AdminSelection:
        """Read only the admin rows required by a scope."""

        created_indexes = self.ensure_indexes()
        level = scope.level.lower()
        effective_scope = scope
        if level != "village" and (
            not scope.state_name
            or (level in {"tehsil", "block"} and not scope.district_name)
        ):
            effective_scope = self.resolve_scope(scope)

        where, params = self._where_for_scope(effective_scope)
        read_columns = list(columns or ADMIN_DEFAULT_COLUMNS)
        if include_geometry:
            if ADMIN_GEOMETRY_COLUMN not in read_columns:
                read_columns.append(ADMIN_GEOMETRY_COLUMN)
            rows = read_features(
                self.path,
                self.table_name,
                columns=read_columns,
                where=where,
                params=params,
                geometry_column_name=ADMIN_GEOMETRY_COLUMN,
            )
        else:
            rows = read_table(
                self.path,
                self.table_name,
                columns=read_columns,
                where=where,
                params=params,
            )
        if rows.empty:
            resolved_scope = self.resolve_scope(scope)
            resolved_where, resolved_params = self._where_for_scope(
                resolved_scope
            )
            if include_geometry:
                rows = read_features(
                    self.path,
                    self.table_name,
                    columns=read_columns,
                    where=resolved_where,
                    params=resolved_params,
                    geometry_column_name=ADMIN_GEOMETRY_COLUMN,
                )
            else:
                rows = read_table(
                    self.path,
                    self.table_name,
                    columns=read_columns,
                    where=resolved_where,
                    params=resolved_params,
                )
            if rows.empty:
                raise AdminScopeNotFound(f"No admin rows found for scope: {scope}")
            return AdminSelection(
                resolved_scope,
                rows,
                created_indexes,
                resolved_where,
                resolved_params,
            )
        return AdminSelection(effective_scope, rows, created_indexes, where, params)

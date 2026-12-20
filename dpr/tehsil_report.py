"""Data for the tehsil report, read from the Ask CoRE Stack API (see API.md)."""

import re

import requests
from django.conf import settings

from geoadmin.models import TehsilSOI
from utilities.gee_utils import valid_gee_text

READY = "ready"
PREPARING = "preparing"
FAILED = "failed"

SESSION_ID_PATTERN = re.compile(r"[0-9a-f]{32}")

# (connect, read) seconds. A session for a downloaded block takes about a second.
REQUEST_TIMEOUT = (5, 60)

# id -> (label, colour), as the API sends only ids for the land-use mix.
SYSTEMS = {
    "rainfed_rice_subhumid": ("Rainfed rice, sub-humid", "#8aa95c"),
    "tree_crops": ("Tree crops", "#2e6b1f"),
    "groundwater_irrigated": ("Groundwater irrigated", "#4b95b8"),
    "canal_irrigated": ("Canal irrigated", "#78c0d8"),
    "peri_urban": ("Peri-urban", "#988eaa"),
    "other": ("Other", "#c8c5d2"),
    "tank_irrigated": ("Tank irrigated", "#b5dde6"),
    "pastoral": ("Pastoral", "#d8c880"),
    "forest_fringe": ("Forest fringe", "#17690a"),
    "rainfed_dryland": ("Rainfed dryland", "#e2dfc8"),
}

CONTEXT_DIMENSIONS = {
    "rainfall": "Rainfall",
    "aquifer": "Aquifer",
    "terrain": "Terrain",
    "gw_category": "Groundwater category",
    "canal": "Canal",
    "cropping": "Cropping",
}

# Only the ids whose label is not simply the id in words.
CONTEXT_CLASSES = {
    "semi_arid": "Semi-arid",
    "dry_subhumid": "Dry sub-humid",
    "humid": "Moist sub-humid / humid",
    "saline": "Saline groundwater",
    "over_exploited": "Over-exploited",
    "semi_critical": "Semi-critical",
    "saline_gw": "Saline",
    "under_sown": "Under-sown kharif",
    "single_season": "Single-season",
}

# Shares are rounded by the API, so a smaller gap than this is not a real one.
MIN_UNCATEGORISED_SHARE = 0.005


class TehsilReportError(Exception):
    """The Ask CoRE Stack API could not serve the request."""


class TehsilNotFound(TehsilReportError):
    """The API has no such tehsil."""


class SessionNotFound(TehsilReportError):
    """The API no longer has the session, e.g. after a restart."""


# MARK: API calls
def _call_api(method, path, **kwargs):
    try:
        response = requests.request(
            method,
            f"{settings.ASK_CORESTACK_API_URL}{path}",
            headers={
                "X-API-Key": settings.ASK_CORESTACK_API_KEY,
                "X-User-Id": settings.ASK_CORESTACK_USER_ID,
            },
            timeout=REQUEST_TIMEOUT,
            **kwargs,
        )
        body = response.json()
    except (requests.RequestException, ValueError) as e:
        raise TehsilReportError(f"Ask CoRE Stack API request failed: {e}") from e

    if response.ok:
        return body

    error = body.get("error") if isinstance(body, dict) else None
    error = error if isinstance(error, dict) else {}
    message = error.get("message") or f"HTTP {response.status_code}"
    if error.get("code") == "entity_not_found":
        raise TehsilNotFound(message)
    if error.get("code") == "session_not_found":
        raise SessionNotFound(message)
    raise TehsilReportError(f"Ask CoRE Stack API error: {message}")


def resolve_location(state, district, block):
    """
    The official spelling of a location. Exact DB match first, then Pan-India
    fuzzy search fallback (handles typos, Indic scripts, renames, abbreviations).
    Names we don't know are returned unchanged, for the API to accept or reject.
    """

    def slug(name):
        return valid_gee_text(str(name or "").strip().lower())

    st_in = str(state or "").strip()
    dt_in = str(district or "").strip()
    bl_in = str(block or "").strip()

    wanted = (slug(st_in), slug(dt_in), slug(bl_in))
    if all(wanted):
        try:
            tehsils = TehsilSOI.objects.select_related("district__state").filter(
                district__state__state_name__istartswith=st_in[:1],
                tehsil_name__istartswith=bl_in[:1],
            )
            for tehsil in tehsils:
                names = (
                    tehsil.district.state.state_name,
                    tehsil.district.district_name,
                    tehsil.tehsil_name,
                )
                if tuple(slug(name) for name in names) == wanted:
                    return names
        except Exception:
            pass

    # Fuzzy / Indic / alias fallback
    try:
        from utilities.fuzzy_search import resolve_admin_hierarchy_fuzzy

        res = resolve_admin_hierarchy_fuzzy(
            state=st_in or None,
            district=dt_in or None,
            tehsil=bl_in or None,
            source="soi",
        )
        if res.get("resolved"):
            return (
                res.get("state") or st_in,
                res.get("district") or dt_in,
                res.get("tehsil") or bl_in,
            )
    except Exception:
        pass
    return state, district, block


def create_session(state, district, block, session_type):
    """session_type is "analysis" or "patterns"."""
    return _call_api(
        "POST",
        "/v1/sessions",
        json={
            "entity": {
                "kind": "tehsil",
                "state": state,
                "district": district,
                "block": block,
                "type": session_type,
            },
        },
    )


def get_session(session_id):
    return _call_api("GET", f"/v1/sessions/{session_id}")


def combined_status(sessions):
    """Status and error of the report, which needs all its sessions ready."""
    for session in sessions:
        if session["status"] == FAILED:
            return FAILED, session.get("error")
    if all(session["status"] == READY for session in sessions):
        return READY, None
    return PREPARING, None


# MARK: Report context
def _humanise(identifier):
    return identifier.replace("_", " ").capitalize()


def _percent(share):
    return round(share * 100, 2)


def _build_mix(mix):
    present = set(mix.get("present") or [])
    rows = []
    for system, share in sorted(mix["shares"].items(), key=lambda kv: -kv[1]):
        label, colour = SYSTEMS.get(system, (_humanise(system), "#c8c5d2"))
        rows.append(
            {
                "label": label,
                "colour": colour,
                "percent": _percent(share),
                "present": system in present,
            }
        )
    return rows


def _build_setting(context):
    rows = []
    for dimension, shares in context.items():
        classes = [
            {
                "label": CONTEXT_CLASSES.get(name, _humanise(name)),
                "percent": _percent(share),
            }
            for name, share in sorted(shares.items(), key=lambda kv: -kv[1])
        ]
        remainder = 1 - sum(shares.values())
        if remainder > MIN_UNCATEGORISED_SHARE:
            classes.append(
                {
                    "label": "Not categorised",
                    "percent": _percent(remainder),
                    "muted": True,
                }
            )
        rows.append(
            {
                "label": CONTEXT_DIMENSIONS.get(dimension, _humanise(dimension)),
                "classes": classes,
            }
        )
    return rows


def _iter_patterns(observed_stresses):
    for system in observed_stresses:
        for stress in system["stresses"]:
            for pathway in stress["pathways"]:
                yield from pathway["patterns"]


SIDE_ORDER = {"supply": 0, "demand": 1}


def _responses_by_pattern(entries):
    """
    Interventions and schemes list the patterns they respond to; turn that
    round to pattern id -> entries: supply-side before demand-side, then
    those reaching most micro-watersheds first.
    """
    by_pattern = {}
    for entry in entries:
        for pattern in entry["patterns"]:
            by_pattern.setdefault(pattern["id"], []).append((pattern["n_mws"], entry))

    def order(row):
        n_mws, entry = row
        side = SIDE_ORDER.get(entry.get("side"), len(SIDE_ORDER))
        return (side, -n_mws, entry["name"])

    return {
        pattern_id: [entry for _, entry in sorted(rows, key=order)]
        for pattern_id, rows in by_pattern.items()
    }


def _build_systems(analysis):
    interventions = _responses_by_pattern(
        [
            {**entry, "category": _humanise(entry.get("category") or "")}
            for entry in analysis["interventions"]
        ]
    )
    schemes = _responses_by_pattern(analysis["schemes"])

    def build_pattern(pattern):
        return {
            **pattern,
            "interventions": interventions.get(pattern["id"], []),
            "schemes": schemes.get(pattern["id"], []),
        }

    return [
        {
            **system,
            "stresses": [
                {
                    **stress,
                    "pathways": [
                        {
                            **pathway,
                            "patterns": [build_pattern(p) for p in pathway["patterns"]],
                        }
                        for pathway in stress["pathways"]
                    ],
                }
                for stress in system["stresses"]
            ],
        }
        for system in analysis["observed_stresses"]
    ]


def build_pattern_maps(block_patterns):
    """
    Data of the maps: per pattern, its intensity in each micro-watershed; and
    per micro-watershed, the labels of its stress patterns. A pattern can sit
    under several stresses but counts once. Opportunities are not stresses.
    """
    intensities = {}
    mws_stresses = {}
    for pattern in _iter_patterns(block_patterns["observed_stresses"]):
        if pattern["id"] in intensities:
            continue
        intensities[pattern["id"]] = {
            mws["id"]: mws["intensity"] for mws in pattern["mws"]
        }
        if pattern["type"] == "stress":
            for mws in pattern["mws"]:
                mws_stresses.setdefault(mws["id"], []).append(pattern["label"])
    return {"intensities": intensities, "mwsStresses": mws_stresses}


def build_report_context(analysis, block_patterns):
    identity = analysis["identity"]
    area_ha = identity.get("area_ha")
    location_codes = None
    try:
        from public_api.location_code_service import encode_entity_location_codes

        lc_payload, _, _, _ = encode_entity_location_codes(
            entity_type="tehsil",
            state=identity["state"],
            district=identity["district"],
            tehsil=identity["tehsil"],
            adaptive=False,
            max_cells=16,
        )
        if lc_payload:
            location_codes = lc_payload.get("location_codes")
    except Exception:
        location_codes = None

    return {
        "identity": identity,
        "area_km2": area_ha / 100 if area_ha is not None else None,
        "location_codes": location_codes,
        "intro_note": analysis.get("intro_note"),
        "mix": _build_mix(analysis["mix"]),
        "setting": _build_setting(analysis["context"]),
        "systems": _build_systems(analysis),
        "map_data": {
            **build_pattern_maps(block_patterns),
            "layer": "deltaG_well_depth_{}_{}".format(
                valid_gee_text(identity["district"].lower()),
                valid_gee_text(identity["tehsil"].lower()),
            ),
            "location": {
                "state": identity["state"],
                "district": identity["district"],
                "block": identity["tehsil"],
            },
        },
    }

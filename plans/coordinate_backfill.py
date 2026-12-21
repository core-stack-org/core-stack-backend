"""
4-tier cascade coordinate resolver for PlanApp (`latitude`, `longitude`, `coord_source`).

Tiers (in descending order of precision):
  1. `odk_gps`          — AVG(lat, lon) directly across all 12 ODK tables in Postgres
  2. `village_polygon`  — exact/fuzzy village name match against `panchayat_boundaries`
                          using Shapely `representative_point()`
  3. `gp_centroid`      — Gram Panchayat polygon match or sibling plan average in same GP
  4. `tehsil_centroid`  — Tehsil polygon centroid or sibling plan average in same tehsil
"""

import difflib
import logging
import re
from collections import defaultdict
from decimal import Decimal

from django.db import connection
from django.db.models import Avg, Q
from shapely.geometry import shape

from plans.models import PlanApp
from public_api.views import get_village_geometries_data
from utilities.gee_utils import valid_gee_text

logger = logging.getLogger(__name__)

# Geographic sanity bounds for India (filters out 0,0 and swapped coordinates).
INDIA_LAT_MIN = 6.0
INDIA_LAT_MAX = 38.0
INDIA_LON_MIN = 68.0
INDIA_LON_MAX = 98.0

APPROXIMATE_COORD_SOURCES = (
    "village_polygon",
    "gp_centroid",
    "tehsil_centroid",
)

_ODK_TABLES = (
    "odk_settlement",
    "odk_well",
    "odk_waterbody",
    "odk_crop",
    "odk_groundwater",
    "odk_irrigation",
    "odk_livelihood",
    "odk_agrohorticulture",
    "odk_gw_maintenance",
    "odk_agri_maintenance",
    "odk_swb_maintenance",
    "odk_swb_rs_maintenance",
)

FUZZY_MATCH_THRESHOLD = 0.85


def _is_valid_india_coord(lat, lon):
    if lat is None or lon is None:
        return False
    try:
        lat_f = float(lat)
        lon_f = float(lon)
    except (TypeError, ValueError):
        return False
    return (
        INDIA_LAT_MIN <= lat_f <= INDIA_LAT_MAX
        and INDIA_LON_MIN <= lon_f <= INDIA_LON_MAX
    )


def _to_decimal_pair(lat, lon):
    return (Decimal(str(round(float(lat), 8))), Decimal(str(round(float(lon), 8))))


def extract_candidate_village_name(plan):
    """
    Derive the village name for a PlanApp:
      1. `plan.village_name` when non-empty
      2. Otherwise strip leading 'Plan ' prefix from `plan.plan`
    Also strips trailing parenthetical annotations and year tokens.
    """
    raw = (plan.village_name or "").strip()
    if not raw:
        raw = (plan.plan or "").strip()
        raw = re.sub(r"^plan[\s:_-]+", "", raw, flags=re.IGNORECASE).strip()

    # Strip parenthetical notes like "(GP Rampur)" and trailing 4-digit years
    cleaned = re.sub(r"\s*\(.*?\)", "", raw)
    cleaned = re.sub(r"\b20\d{2}\b", "", cleaned)
    cleaned = re.sub(r"\s+", " ", cleaned).strip(" -_,")
    return cleaned


def normalize_place_name(name):
    """Lowercase alphanumeric-and-space normalization for exact comparisons."""
    if not name:
        return ""
    s = re.sub(r"\s*\(.*?\)", "", str(name)).lower()
    s = re.sub(r"[^a-z0-9]+", " ", s)
    return re.sub(r"\s+", " ", s).strip()


def phonetic_normalize(name):
    """Loose Indian place-name normalization for fuzzy matching."""
    s = normalize_place_name(name)
    if not s:
        return ""
    replacements = (
        ("ee", "i"),
        ("oo", "u"),
        ("aa", "a"),
        ("w", "v"),
        ("gadh", "garh"),
        ("gunj", "ganj"),
        ("pura", "pur"),
        ("nagar", "nagr"),
    )
    for src, dst in replacements:
        s = s.replace(src, dst)
    return s


def _geometry_representative_point(geom_dict):
    """Return (lat, lon) guaranteed to lie inside the geometry, or None."""
    if not geom_dict:
        return None
    try:
        geom = shape(geom_dict)
        if geom.is_empty:
            return None
        pt = geom.representative_point()
        if _is_valid_india_coord(pt.y, pt.x):
            return (pt.y, pt.x)
    except Exception:
        return None
    return None


def fetch_odk_db_centroids(plan_ids):
    """
    Tier 1: Single SQL query across all 12 ODK tables to compute AVG(lat, lon)
    for each plan_id that has valid field GPS submissions in Postgres.
    Returns {plan_id (int): (Decimal(lat), Decimal(lon))}.
    """
    plan_id_strs = [str(pid) for pid in plan_ids if pid is not None]
    if not plan_id_strs:
        return {}

    branches = [
        f"""
        SELECT plan_id, latitude, longitude
        FROM {table}
        WHERE plan_id = ANY(%s)
          AND NOT COALESCE(is_deleted, FALSE)
          AND latitude BETWEEN {INDIA_LAT_MIN} AND {INDIA_LAT_MAX}
          AND longitude BETWEEN {INDIA_LON_MIN} AND {INDIA_LON_MAX}
        """
        for table in _ODK_TABLES
    ]
    sql = (
        "SELECT plan_id, AVG(latitude), AVG(longitude) FROM ("
        + " UNION ALL ".join(branches)
        + ") pts GROUP BY plan_id"
    )
    params = [plan_id_strs] * len(_ODK_TABLES)

    results = {}
    with connection.cursor() as cur:
        cur.execute(sql, params)
        for pid_str, avg_lat, avg_lon in cur.fetchall():
            if _is_valid_india_coord(avg_lat, avg_lon):
                try:
                    results[int(pid_str)] = _to_decimal_pair(avg_lat, avg_lon)
                except (TypeError, ValueError):
                    continue
    return results


class _TehsilBoundaryIndex:
    """In-memory index of village polygons & GP/tehsil centroids for one tehsil."""

    def __init__(self, features):
        self.exact_villages = defaultdict(list)  # norm_name -> [(gp_norm, lat, lon)]
        self.fuzzy_entries = []  # [(phonetic_name, gp_norm, lat, lon)]
        self.gp_points = defaultdict(list)  # gp_norm -> [(lat, lon)]
        self.all_points = []

        for feat in features or []:
            props = feat.get("properties") or {}
            pt = _geometry_representative_point(feat.get("geometry"))
            if not pt:
                continue
            lat, lon = pt
            self.all_points.append((lat, lon))

            gp_raw = props.get("gp_name") or props.get("gram_panchayat") or ""
            gp_norm = normalize_place_name(gp_raw)
            if gp_norm:
                self.gp_points[gp_norm].append((lat, lon))

            vill_raw = (
                props.get("vill_name")
                or props.get("village_name")
                or props.get("name")
                or ""
            )
            vill_norm = normalize_place_name(vill_raw)
            if vill_norm:
                self.exact_villages[vill_norm].append((gp_norm, lat, lon))
                self.fuzzy_entries.append(
                    (phonetic_normalize(vill_raw), gp_norm, lat, lon)
                )

    def match_village(self, village_name, gp_name=""):
        vill_norm = normalize_place_name(village_name)
        if not vill_norm:
            return None
        gp_norm = normalize_place_name(gp_name)

        # Pass 2a: Exact normalized match
        exact = self.exact_villages.get(vill_norm)
        if exact:
            if gp_norm and len(exact) > 1:
                for cand_gp, lat, lon in exact:
                    if cand_gp == gp_norm:
                        return _to_decimal_pair(lat, lon)
            _, lat, lon = exact[0]
            return _to_decimal_pair(lat, lon)

        # Pass 2b: Fuzzy phonetic match
        target_ph = phonetic_normalize(village_name)
        if not target_ph or not self.fuzzy_entries:
            return None

        best_score = 0.0
        best_coords = None
        for cand_ph, cand_gp, lat, lon in self.fuzzy_entries:
            if not cand_ph:
                continue
            score = difflib.SequenceMatcher(None, target_ph, cand_ph).ratio()
            # Small tie-break bonus if GP matches
            if gp_norm and cand_gp and cand_gp == gp_norm:
                score += 0.03
            if score > best_score:
                best_score = score
                best_coords = (lat, lon)

        if best_coords and best_score >= FUZZY_MATCH_THRESHOLD:
            return _to_decimal_pair(*best_coords)
        return None

    def match_gp(self, gp_name):
        gp_norm = normalize_place_name(gp_name)
        if not gp_norm:
            return None
        pts = self.gp_points.get(gp_norm)
        if not pts:
            # Fuzzy fallback across GP names in the tehsil
            best_score = 0.0
            best_key = None
            target_ph = phonetic_normalize(gp_name)
            for key in self.gp_points:
                score = difflib.SequenceMatcher(
                    None, target_ph, phonetic_normalize(key)
                ).ratio()
                if score > best_score:
                    best_score = score
                    best_key = key
            if best_key and best_score >= FUZZY_MATCH_THRESHOLD:
                pts = self.gp_points[best_key]
        if not pts:
            return None
        avg_lat = sum(p[0] for p in pts) / len(pts)
        avg_lon = sum(p[1] for p in pts) / len(pts)
        return _to_decimal_pair(avg_lat, avg_lon)

    def tehsil_centroid(self):
        if not self.all_points:
            return None
        avg_lat = sum(p[0] for p in self.all_points) / len(self.all_points)
        avg_lon = sum(p[1] for p in self.all_points) / len(self.all_points)
        return _to_decimal_pair(avg_lat, avg_lon)


def _load_tehsil_index(state_name, district_name, tehsil_name, cache):
    key = (state_name, district_name, tehsil_name)
    if key in cache:
        return cache[key]

    if not all([state_name, district_name, tehsil_name]):
        cache[key] = None
        return None

    try:
        ok, geojson = get_village_geometries_data(
            valid_gee_text(state_name.lower()),
            valid_gee_text(district_name.lower()),
            valid_gee_text(tehsil_name.lower()),
        )
        if ok and isinstance(geojson, dict) and geojson.get("features"):
            idx = _TehsilBoundaryIndex(geojson["features"])
            cache[key] = idx
            return idx
    except Exception as exc:
        logger.warning(
            "Could not load panchayat_boundaries for %s/%s/%s: %s",
            state_name,
            district_name,
            tehsil_name,
            exc,
        )

    cache[key] = None
    return None


def _sibling_gp_centroid(plan):
    """Fallback Tier 3: average lat/lon of already-located plans in the same GP."""
    qs = PlanApp.objects.filter(
        enabled=True,
        tehsil_soi_id=plan.tehsil_soi_id,
        latitude__isnull=False,
        longitude__isnull=False,
    ).exclude(id=plan.id)

    if plan.gp_id:
        qs = qs.filter(gp_id=plan.gp_id)
    elif plan.gram_panchayat:
        qs = qs.filter(gram_panchayat__iexact=plan.gram_panchayat.strip())
    else:
        return None

    agg = qs.filter(
        latitude__gte=INDIA_LAT_MIN,
        latitude__lte=INDIA_LAT_MAX,
        longitude__gte=INDIA_LON_MIN,
        longitude__lte=INDIA_LON_MAX,
    ).aggregate(lat=Avg("latitude"), lon=Avg("longitude"))
    if _is_valid_india_coord(agg["lat"], agg["lon"]):
        return _to_decimal_pair(agg["lat"], agg["lon"])
    return None


def _sibling_tehsil_centroid(plan):
    """Fallback Tier 4: average lat/lon of already-located plans in the same tehsil."""
    if not plan.tehsil_soi_id:
        return None
    agg = (
        PlanApp.objects.filter(
            enabled=True,
            tehsil_soi_id=plan.tehsil_soi_id,
            latitude__gte=INDIA_LAT_MIN,
            latitude__lte=INDIA_LAT_MAX,
            longitude__gte=INDIA_LON_MIN,
            longitude__lte=INDIA_LON_MAX,
        )
        .exclude(id=plan.id)
        .aggregate(lat=Avg("latitude"), lon=Avg("longitude"))
    )
    if _is_valid_india_coord(agg["lat"], agg["lon"]):
        return _to_decimal_pair(agg["lat"], agg["lon"])
    return None


def resolve_plan_coordinates_from_boundaries(plan, tehsil_cache=None):
    """
    Resolve coordinates for a single plan through Tiers 2 -> 3 -> 4 (no ODK DB
    query — ideal for newly created plans or after Tier 1 misses).
    Returns (Decimal(lat), Decimal(lon), coord_source) or (None, None, None).
    """
    cache = tehsil_cache if tehsil_cache is not None else {}

    state_name = plan.state_soi.state_name if plan.state_soi_id else None
    district_name = plan.district_soi.district_name if plan.district_soi_id else None
    tehsil_name = plan.tehsil_soi.tehsil_name if plan.tehsil_soi_id else None

    tehsil_idx = _load_tehsil_index(state_name, district_name, tehsil_name, cache)

    gp_name = (
        plan.gp.gram_panchayat_name
        if getattr(plan, "gp_id", None) and plan.gp
        else (plan.gram_panchayat or "")
    )
    village_name = extract_candidate_village_name(plan)

    # Tier 2: Village polygon match
    if tehsil_idx is not None:
        coords = tehsil_idx.match_village(village_name, gp_name=gp_name)
        if coords:
            return coords[0], coords[1], "village_polygon"

        # Tier 3a: GP polygon match
        coords = tehsil_idx.match_gp(gp_name)
        if coords:
            return coords[0], coords[1], "gp_centroid"

    # Tier 3b: Sibling plans in the same GP
    coords = _sibling_gp_centroid(plan)
    if coords:
        return coords[0], coords[1], "gp_centroid"

    # Tier 4a: Tehsil polygon centroid
    if tehsil_idx is not None:
        coords = tehsil_idx.tehsil_centroid()
        if coords:
            return coords[0], coords[1], "tehsil_centroid"

    # Tier 4b: Sibling plans in the same tehsil
    coords = _sibling_tehsil_centroid(plan)
    if coords:
        return coords[0], coords[1], "tehsil_centroid"

    return None, None, None


def backfill_plan_coordinates(
    plan_id=None,
    dry_run=False,
    force=False,
    upgrade_approx=True,
):
    """
    Execute the 4-tier cascade backfill across PlanApp records.

    - Default mode (`upgrade_approx=True`, `force=False`):
        * Backfills plans with missing lat/lon through Tiers 1 -> 2 -> 3 -> 4.
        * Upgrades plans whose `coord_source` is approximate (`village_polygon`,
          `gp_centroid`, `tehsil_centroid`) to `odk_gps` if field GPS submissions
          now exist in Postgres.
        * Never overwrites `manual` or existing `odk_gps` pins.
    - `force=True`: re-resolves all enabled plans through Tiers 1 -> 4.

    Returns a summary stats dict.
    """
    qs = PlanApp.objects.filter(enabled=True).select_related(
        "state_soi", "district_soi", "tehsil_soi", "gp"
    )
    if plan_id is not None:
        qs = qs.filter(id=plan_id)

    missing_q = Q(latitude__isnull=True) | Q(longitude__isnull=True)
    if not force:
        if upgrade_approx:
            qs = qs.filter(
                missing_q | Q(coord_source__in=APPROXIMATE_COORD_SOURCES)
            )
        else:
            qs = qs.filter(missing_q)

    plans = list(qs)
    stats = {
        "scanned": len(plans),
        "updated": 0,
        "upgraded_to_odk_gps": 0,
        "by_source": {
            "odk_gps": 0,
            "village_polygon": 0,
            "gp_centroid": 0,
            "tehsil_centroid": 0,
        },
        "unresolved": 0,
    }
    if not plans:
        return stats

    # Tier 1: Batch-fetch ODK Postgres GPS centroids for all candidate plans in 1 query.
    odk_centroids = fetch_odk_db_centroids([p.id for p in plans])

    tehsil_cache = {}
    to_update = []

    for plan in plans:
        has_coords = plan.latitude is not None and plan.longitude is not None
        is_approx = plan.coord_source in APPROXIMATE_COORD_SOURCES

        # Tier 1 check (applies to missing, approx upgrades, and force)
        if plan.id in odk_centroids:
            lat, lon = odk_centroids[plan.id]
            source = "odk_gps"
            if has_coords and is_approx and not force:
                stats["upgraded_to_odk_gps"] += 1
            stats["by_source"][source] += 1
            plan.latitude = lat
            plan.longitude = lon
            plan.coord_source = source
            to_update.append(plan)
            continue

        # If this plan already has approximate coordinates and wasn't forced,
        # keep them until real ODK GPS arrives.
        if has_coords and not force:
            continue

        # Tiers 2 -> 3 -> 4
        lat, lon, source = resolve_plan_coordinates_from_boundaries(
            plan, tehsil_cache=tehsil_cache
        )
        if lat is not None and lon is not None and source is not None:
            stats["by_source"][source] += 1
            plan.latitude = lat
            plan.longitude = lon
            plan.coord_source = source
            to_update.append(plan)
        else:
            stats["unresolved"] += 1

    if to_update and not dry_run:
        PlanApp.objects.bulk_update(
            to_update, ["latitude", "longitude", "coord_source"], batch_size=500
        )

    stats["updated"] = len(to_update)
    return stats

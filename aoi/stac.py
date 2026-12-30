"""STAC Items for AOI outputs (the Tower contract's deliverable)."""

from django.utils import timezone

MEDIA_TYPES = {
    ".tif": "image/tiff; application=geotiff; profile=cloud-optimized",
    ".gpkg": "application/geopackage+sqlite3",
    ".xlsx": "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
    ".parquet": "application/vnd.apache.parquet",
    ".json": "application/json",
}


def item_id(aoi_uid: str, name: str) -> str:
    return f"aoi-{aoi_uid}-{name}"


def build_item(aoi, geometry_geojson: dict, dataset: str, name: str, rel_path: str,
               year=None, extra_properties=None) -> dict:
    suffix = "." + rel_path.rsplit(".", 1)[-1].lower()
    properties = {
        "datetime": timezone.now().strftime("%Y-%m-%dT%H:%M:%SZ"),
        "corestack:dataset": dataset,
        "corestack:aoi_uid": aoi.uid,
        "corestack:project_uid": aoi.project.uid if aoi.project_id else None,
        "corestack:visibility": aoi.visibility,
    }
    if year:
        properties["corestack:year"] = year
    properties.update(extra_properties or {})
    return {
        "type": "Feature",
        "stac_version": "1.0.0",
        "id": item_id(aoi.uid, name),
        "collection": "aoi",
        "geometry": geometry_geojson,
        "bbox": aoi.bbox,
        "properties": properties,
        "assets": {
            "data": {
                "href": rel_path,
                "type": MEDIA_TYPES.get(suffix, "application/octet-stream"),
                "roles": ["data"],
            }
        },
        "links": [],
    }

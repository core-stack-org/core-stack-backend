"""The whole season layer on a tiny world: rows, columns, freshness, regions (primer 2.9; mws.season_layer, write_layer, is_current, run).

Use world.py: mws_world(season) -> w; w.put_watersheds(layout); w.put_inputs(rain=..., cropland_=..., indicators=...); w.run_season();
w.read_layer() -> {uid: properties}; w.watersheds() for the pixels. Each test writes small files: use settings(max_examples=10, deadline=None).
"""
import csv
import datetime as dt
import os
import time

import fiona
import numpy as np
import pytest
from hypothesis import HealthCheck, given, settings
from rasterio.windows import Window
from shapely.geometry import shape

from computing.drought.local import moisture, mws, rainfall
from computing.drought.local.config import MANUAL_EDITION, METHOD_VERSION
from computing.drought.local.grid import Grid
from computing.drought.local.store import read_tags, write_stack
from computing.drought.local.properties.mws import oracle, strategies as S
from computing.drought.local.properties.mws.world import MODIS_TRANSFORM, mws_world, rect
from computing.drought.local.mws import Watersheds

SLOW = settings(max_examples=10, deadline=None, suppress_health_check=list(HealthCheck))
SEASON = 2020
LAYOUT = {"a": rect(0.25, 0.25, 12.75, 12.75), "b": rect(14.25, 0.25, 22.75, 10.75), "c": rect(0.25, 14.25, 9.75, 22.75)}


def expected_columns(season):
    """Every column of the layer, spelled out (the names of the GEE yearly asset and the window columns), without mws.COLUMNS."""
    y = season
    names = [f"drought_labels_{y}", f"dryspell_length_{y}", f"total_dryspell_weeks_{y}", f"kharif_cropped_sqkm_{y}", f"monsoon_onset_{y}",
             f"percent_of_area_cropped_kharif_{y}", f"total_weeks_{y}"]
    names += [f"freq_of_drought_{y}_at_threshold_{k}" for k in range(4)] + [f"intensity_of_drought_{y}_at_threshold_{k}" for k in range(4)]
    names += [f"number_of_weeks_in_{c}_drought_{y}" for c in ("no", "mild", "moderate", "severe")]
    start = dt.date(y, 3, 5) + dt.timedelta(days=7 * (21 - 10))
    dates = [start + dt.timedelta(days=7 * k) for k in range(20)]
    for kind in ("weekly_label", "dryspell", "monthly_rainfall_deviation", "rfdev_class", "spi", "meteorological_drought", "vci", "et", "pet", "mai"):
        names += [f"{kind}_{d.year}-{d.month}-{d.day}" for d in dates]
    return names + [f"severe_moderate_drought_causality_{y}", f"mild_drought_causality_{y}"]


@SLOW
@given(layout=S.layouts())
def test_LF1_rows_and_columns(layout):
    """LF1. The layer has exactly one row for each MWS of the layout (none missing, none twice), in the order of the watersheds file, each with uid,
    area_in_ha, bacode, sbcode and wsconc as in watersheds.gpkg and the same geometry; the columns are the 5 attributes and the 221 columns
    spelled out above (19 season columns, 10 kinds of window column on 20 dates, 2 causality columns) and nothing else;
    mws.geoserver_column is True for the season columns and the monthly_rainfall_deviation columns and false for the rest, and
    mws.causality_column is True for the two causality columns only.
    run_season twice on the same world gives identical values for every column (written_at and the file time differ)."""
    with mws_world(SEASON) as w:
        w.put_watersheds(layout)
        w.put_inputs(rain={"weekly": 30.0, "onset_day": 170})
        w.run_season()
        first = w.read_layer()
        w.run_season()
        second = w.read_layer()
        with fiona.open(mws.layer_file(w.paths, SEASON)) as layer, fiona.open(mws.watersheds_file(w.paths), layer=mws.WATERSHED_LAYER) as source:
            rows, originals = list(layer), list(source)
            names = list(layer.schema["properties"])
    assert [f["properties"]["uid"] for f in rows] == list(layout) == [f["properties"]["uid"] for f in originals]
    for row, original in zip(rows, originals):
        assert all(row["properties"][k] == original["properties"][k] for k in mws.ATTRIBUTES)
        assert row["geometry"] == original["geometry"]
    assert sorted(names) == sorted(list(mws.ATTRIBUTES) + expected_columns(SEASON)) and len(set(names)) == 226
    season_columns = [n for n in expected_columns(SEASON) if not n.startswith(("weekly_label", "dryspell_2", "rfdev", "spi", "meteo", "vci", "et_", "pet_", "mai_",
                                                                                 "severe_moderate", "mild_", "monthly"))]
    assert all(mws.geoserver_column(n) == (n in season_columns or n.startswith("monthly_rainfall_deviation")) for n in expected_columns(SEASON))
    assert [n for n in expected_columns(SEASON) if mws.causality_column(n)] == expected_columns(SEASON)[-2:]
    assert first == second


def test_LF3_tags_and_currency(monkeypatch):
    """LF3. The layer's tags: method_version and manual (config.METHOD_VERSION, MANUAL_EDITION), season, layout (mws.LAYOUT), region ('india', or the tile),
    rain_normal_years '1981-<season-1>', classes '0 none, 1 mild, 2 moderate, 3 severe', inputs_written_at (the written_at of each input
    file, in order, then the watersheds' built_at). mws.is_current is True after the run and False after an input file is rewritten, after the
    watersheds are rebuilt, when the layout tag differs from mws.LAYOUT (the code's layout changed), and when the layer file is missing.
    Finding: the written_at tags have a resolution of a second (isoformat(timespec='seconds')), so an input rewritten within the same second as
    the earlier write does not make the layer stale; the test waits a second and a bit before each rewrite."""
    with mws_world(SEASON) as w:
        w.put_chirps_day()
        w.put_manifest()
        w.put_watersheds(LAYOUT)
        w.put_history(lambda year: 20.0)
        w.put_inputs(rain={"weekly": 30.0, "onset_day": 170})
        assert w.run() == [SEASON]
        ws = w.watersheds()
        with fiona.open(mws.layer_file(w.paths, SEASON)) as src:
            tags = src.tags()
        assert (tags["method_version"], tags["manual"]) == (METHOD_VERSION, MANUAL_EDITION)
        assert (tags["season"], tags["layout"], tags["region"], tags["rain_normal_years"]) == ("2020", mws.LAYOUT, "india", "1981-2019")
        assert tags["classes"] == "0 none, 1 mild, 2 moderate, 3 severe"
        stamps = [read_tags(p).get("written_at", "") for p in mws.input_files(w.paths, SEASON)] + [ws.built_at]
        assert tags["inputs_written_at"] == ";".join(stamps) and all(stamps) and len(stamps) == 7
        assert mws.is_current(w.paths, SEASON, ws)
        time.sleep(1.1)
        w.put_rain(weekly=30.0, onset_day=170)                                              # an input rewritten
        assert not mws.is_current(w.paths, SEASON, ws)
        w.run_season()
        assert mws.is_current(w.paths, SEASON, w.watersheds())
        time.sleep(1.1)
        w.put_watersheds(LAYOUT)                                                            # the watersheds rebuilt
        assert not mws.is_current(w.paths, SEASON, w.watersheds())
        w.run_season()
        assert mws.is_current(w.paths, SEASON, w.watersheds())
        monkeypatch.setattr(mws, "LAYOUT", "another-layout")                               # the code's layout changed
        assert not mws.is_current(w.paths, SEASON, w.watersheds())
        monkeypatch.undo()
        mws.layer_file(w.paths, SEASON).unlink()                                            # no file
        assert not mws.is_current(w.paths, SEASON, w.watersheds())


def test_LF5_inputs_ready():
    """LF5. mws.inputs_ready needs the season's rain, weekly rain, cropland (normal and season), vegetation and moisture files, the weekly rain file of every
    year from 1981 to the year before, and the moisture file to have the window ET and PET (moisture.is_current): leave out any one, one at a time, and
    it is not ready; put it back and it is ready."""
    with mws_world(SEASON) as w:
        w.put_history(lambda year: 20.0)
        w.put_inputs(rain={"weekly": 30.0, "onset_day": 170})
        assert mws.inputs_ready(w.paths, SEASON)
        needed = mws.input_files(w.paths, SEASON) + [rainfall.weekly_file(w.paths, 1981), rainfall.weekly_file(w.paths, SEASON - 1)]
        assert len(needed) == 8 and len(set(needed)) == 8
        for path in needed:
            hidden = path.with_name(path.name + ".hidden")
            path.rename(hidden)
            assert not mws.inputs_ready(w.paths, SEASON), path.name
            hidden.rename(path)
            assert mws.inputs_ready(w.paths, SEASON), path.name
        w.put_indicators()
        mai = moisture.mai_file(w.paths, SEASON)
        write_stack(mai, np.zeros((22, 24, 24)), MODIS_TRANSFORM, "EPSG:4326", moisture.MAI_NAMES, -32768)               # no window ET and PET
        assert not mws.inputs_ready(w.paths, SEASON)


def test_LF7_tile_run():
    """LF7. mws.Watersheds with a region window and paths.region set (a tile run): an MWS with pixels both in and out of the region, one wholly out, and one with
    no pixel at all (off the grid) are dropped (position -1, no row in the layer and no partial values); one wholly inside, even
    with a single pixel, is kept with its pixels' row and column relative to the region (the pixel of the whole grid minus the region's offset).
    The edges of the window count: a region that is exactly the MWS's block of pixels keeps it, and one that is a column (or a row) short of it
    drops it. Without paths.region every MWS is kept, the pixel-less one too. Layout: d on columns 8-15 and rows 5-18, e on columns 3-7 (cut by
    the region edge at column 6 below), f on columns 20-22, p a single pixel (10, 21), z off the grid. Not covered: the layer itself on
    tile-sized rasters, which the world does not make."""
    layout = {"d": rect(8.25, 5.25, 15.75, 18.75), "e": rect(3.25, 5.25, 7.75, 10.75), "f": rect(20.25, 3.25, 22.75, 6.75),
              "p": rect(10.25, 21.25, 10.75, 21.75), "z": rect(30.25, 3.25, 33.75, 6.75)}
    pixels = {uid: oracle.centre_pixels(corners)[0] for uid, corners in layout.items()}
    assert len(pixels["p"]) == 1 and not pixels["z"]
    with mws_world(SEASON, region="h25v07") as tile, mws_world(SEASON) as whole:
        tile.put_watersheds(layout)
        whole.put_watersheds(layout)
        in_whole = whole.watersheds()
        results = {}
        for name, window in (("wide", Window(6, 3, 12, 20)), ("exact", Window(8, 5, 8, 14)), ("narrow", Window(8, 5, 7, 14)), ("short", Window(8, 5, 8, 13))):
            results[name] = Watersheds(tile.paths, tile.grid, window)
    for name, window in (("wide", Window(6, 3, 12, 20)), ("exact", Window(8, 5, 8, 14)), ("narrow", Window(8, 5, 7, 14)), ("short", Window(8, 5, 8, 13))):
        inside = [uid for uid, px in pixels.items() if px and all(window.col_off <= c < window.col_off + window.width
                                                               and window.row_off <= r < window.row_off + window.height for c, r in px)]
        got = results[name]
        assert got.uid.tolist() == inside, name
        assert got.position.tolist() == [inside.index(uid) if uid in inside else -1 for uid in layout]
        assert got.n == len(inside)
        want = sorted((c - window.col_off, r - window.row_off) for uid in inside for c, r in pixels[uid])
        assert sorted(zip(got.col.tolist(), got.row.tolist())) == want
        assert sorted(zip(got.grid_col.tolist(), got.grid_row.tolist())) == sorted(p for uid in inside for p in pixels[uid])
    assert results["exact"].uid.tolist() == ["d"] and results["narrow"].uid.tolist() == [] and results["short"].uid.tolist() == []
    assert results["wide"].uid.tolist() == ["d", "p"] and results["wide"].position.tolist() == [0, -1, -1, 1, -1]
    assert in_whole.position.tolist() == [0, 1, 2, 3, 4] and in_whole.n == 5


def write_tehsil(root, name, features, crs="EPSG:4326"):
    """A tehsil file of watersheds: features are (uid, ring of lon/lat points or None, area)."""
    schema = {"geometry": "Unknown", "properties": mws.ATTRIBUTES}
    with fiona.open(root / name, "w", driver="GPKG", layer="t", crs=crs, schema=schema) as dst:
        for uid, ring, area in features:
            dst.write({"geometry": None if ring is None else {"type": "Polygon", "coordinates": [ring]},
                       "properties": {"uid": uid, "area_in_ha": area, "bacode": "b", "sbcode": "s", "wsconc": "w"}})


def write_manifest(root, names):
    with open(root / "tehsil_watershed_manifest.csv", "w", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=["state", "district", "tehsil", "status", "output_path"])
        writer.writeheader()
        for name in names:
            writer.writerow({"state": "s", "district": "d", "tehsil": name, "status": "written", "output_path": name})


def test_LF8_build_watersheds():
    """LF8. mws.build_watersheds (reads the hydrology tehsil files named in the manifest, in manifest order): where two files hold the same uid the first copy is kept;
    a self-intersecting polygon (a bow tie) is repaired and kept; a polygon that is empty after the repair (three points on a line) is
    dropped, and so is a feature with no geometry; the attributes are kept; a file that is not in EPSG:4326 raises ValueError. (Needs geopandas, as the
    hydrology reader does.)"""
    square = [(78.0, 20.0), (78.01, 20.0), (78.01, 19.99), (78.0, 19.99), (78.0, 20.0)]
    bow_tie = [(78.02, 20.0), (78.03, 19.99), (78.03, 20.0), (78.02, 19.99), (78.02, 20.0)]
    line = [(78.04, 20.0), (78.05, 20.0), (78.06, 20.0), (78.04, 20.0)]
    with mws_world(SEASON) as w:
        root = w.paths.tehsil_watersheds
        root.mkdir(parents=True)
        write_tehsil(root, "one.gpkg", [("1", square, 11.0), ("2", bow_tie, 12.0), ("3", line, 13.0), ("5", None, 15.0)])
        write_tehsil(root, "two.gpkg", [("1", square, 99.0), ("4", square, 14.0)])
        write_manifest(root, ["one.gpkg", "two.gpkg"])
        mws.build_watersheds(w.paths)
        with fiona.open(mws.watersheds_file(w.paths), layer=mws.WATERSHED_LAYER) as src:
            kept = {f["properties"]["uid"]: f for f in src}
            order = [f["properties"]["uid"] for f in fiona.open(mws.watersheds_file(w.paths), layer=mws.WATERSHED_LAYER)]
        assert order == ["1", "2", "4"] and set(kept) == {"1", "2", "4"}
        assert kept["1"]["properties"]["area_in_ha"] == 11.0 and kept["4"]["properties"]["bacode"] == "b"
        assert shape(kept["2"]["geometry"]).is_valid and not shape(kept["2"]["geometry"]).is_empty
        write_tehsil(root, "three.gpkg", [("6", [(8.7e6, 2.2e6), (8.8e6, 2.2e6), (8.8e6, 2.3e6), (8.7e6, 2.2e6)], 1.0)], crs="EPSG:3857")
        write_manifest(root, ["one.gpkg", "three.gpkg"])
        with pytest.raises(ValueError):
            mws.build_watersheds(w.paths)


def test_LF9_watersheds_current():
    """LF9. mws.run builds watersheds.gpkg and pixels.npz from the hydrology files when they are not there, and mws.watersheds_current is True only while both
    files exist, are not older than the hydrology manifest, and fit the grid (same height and width): True after the run; False when the manifest is
    newer, when either file is missing, and for a grid of another size; a second run does not rebuild them."""
    square = [(78.0, 20.0), (78.01, 20.0), (78.01, 19.99), (78.0, 19.99), (78.0, 20.0)]
    with mws_world(SEASON) as w:
        w.put_chirps_day()
        w.put_history(lambda year: 20.0)
        w.put_inputs(rain={"weekly": 30.0, "onset_day": 170})
        root = w.paths.tehsil_watersheds
        root.mkdir(parents=True)
        write_tehsil(root, "one.gpkg", [("1", square, 11.0)])
        write_manifest(root, ["one.gpkg"])
        assert not mws.watersheds_current(w.paths, w.grid)
        assert w.run() == [SEASON]
        assert mws.watersheds_current(w.paths, w.grid)
        built = mws.pixels_file(w.paths).stat().st_mtime
        manifest = mws.manifest_file(w.paths)
        assert w.run() == [] and mws.pixels_file(w.paths).stat().st_mtime == built
        later = mws.watersheds_file(w.paths).stat().st_mtime + 10
        os.utime(manifest, (later, later))
        assert not mws.watersheds_current(w.paths, w.grid)
        earlier = mws.watersheds_file(w.paths).stat().st_mtime - 10
        os.utime(manifest, (earlier, earlier))
        assert mws.watersheds_current(w.paths, w.grid)
        small = Grid(MODIS_TRANSFORM, "EPSG:4326", 12, 12, np.ones((12, 12), dtype=bool))
        assert not mws.watersheds_current(w.paths, small)
        for path in (mws.pixels_file(w.paths), mws.watersheds_file(w.paths)):
            hidden = path.with_name(path.name + ".hidden")
            path.rename(hidden)
            assert not mws.watersheds_current(w.paths, w.grid)
            hidden.rename(path)
        assert mws.watersheds_current(w.paths, w.grid)

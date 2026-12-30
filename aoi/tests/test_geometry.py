import io
import json
import zipfile

import geopandas as gpd
from django.core.files.uploadedfile import SimpleUploadedFile
from django.test import SimpleTestCase, override_settings
from shapely.geometry import box

from aoi import geometry
from aoi.geometry import AoiGeometryError, check_aoi, geometry_from_geojson, geometry_from_upload
from aoi.tests.helpers import TempDataMixin, square

# As Google Earth exports them: folders, heights on every point, a pin.
GOOGLE_EARTH_KML = """<?xml version="1.0" encoding="UTF-8"?>
<kml xmlns="http://www.opengis.net/kml/2.2"><Document><name>Pilot</name>
<Folder><name>Pilot</name>
  <Placemark><name>Site office</name><Point><coordinates>77.205,28.605,0</coordinates></Point></Placemark>
  <Folder><name>Boundary</name>
    <Placemark><name>Pilot area</name><Polygon><outerBoundaryIs><LinearRing><coordinates>
      77.2,28.6,0 77.21,28.6,0 77.21,28.61,0 77.2,28.61,0 77.2,28.6,0
    </coordinates></LinearRing></outerBoundaryIs></Polygon></Placemark>
  </Folder>
</Folder></Document></kml>"""

PATH_KML = """<?xml version="1.0" encoding="UTF-8"?>
<kml xmlns="http://www.opengis.net/kml/2.2"><Document><Placemark><LineString><coordinates>
77.2,28.6,0 77.21,28.6,0 77.21,28.61,0 77.2,28.61,0 77.2,28.6,0
</coordinates></LineString></Placemark></Document></kml>"""

MULTI_KML = """<?xml version="1.0" encoding="UTF-8"?>
<kml xmlns="http://www.opengis.net/kml/2.2"><Document><Placemark><MultiGeometry>
<Polygon><outerBoundaryIs><LinearRing><coordinates>77.2,28.6 77.21,28.6 77.21,28.61 77.2,28.61 77.2,28.6</coordinates></LinearRing></outerBoundaryIs></Polygon>
<Polygon><outerBoundaryIs><LinearRing><coordinates>77.3,28.6 77.31,28.6 77.31,28.61 77.3,28.61 77.3,28.6</coordinates></LinearRing></outerBoundaryIs></Polygon>
<Point><coordinates>77.205,28.605</coordinates></Point>
</MultiGeometry></Placemark></Document></kml>"""


def checked(obj):
    return check_aoi(geometry_from_geojson(obj))


class CheckAoiTests(SimpleTestCase):
    def test_polygon_is_accepted_with_geodesic_area(self):
        result = checked(square())
        # 0.01° × 0.01° at 28.6° N is about 1.112 km × 0.977 km.
        self.assertAlmostEqual(result.area_sqkm, 1.087, places=2)
        self.assertEqual(result.n_parts, 1)
        self.assertFalse(result.repaired)
        self.assertEqual(result.bbox, [77.2, 28.6, 77.21, 28.61])

    def test_feature_collection_parts_are_merged(self):
        collection = {
            "type": "FeatureCollection",
            "features": [
                {"type": "Feature", "properties": {}, "geometry": square()},
                {"type": "Feature", "properties": {}, "geometry": square(x=77.3)},
            ],
        }
        self.assertEqual(checked(collection).n_parts, 2)

    def test_outside_india_is_refused(self):
        with self.assertRaisesMessage(AoiGeometryError, "outside India"):
            checked(square(x=10.0, y=50.0))

    def test_too_small_is_refused(self):
        with self.assertRaisesMessage(AoiGeometryError, "smaller than"):
            checked(square(d=0.0005))

    @override_settings(AOI_MAX_BBOX_DEG=1.0)
    def test_too_wide_is_refused(self):
        with self.assertRaisesMessage(AoiGeometryError, "bounding box"):
            checked(square(d=1.5))

    def test_points_are_refused(self):
        with self.assertRaisesMessage(AoiGeometryError, "No polygon found"):
            checked({"type": "Point", "coordinates": [77.2, 28.6]})

    def test_pins_beside_a_polygon_are_ignored(self):
        collection = {
            "type": "FeatureCollection",
            "features": [
                {"type": "Feature", "properties": {}, "geometry": square()},
                {"type": "Feature", "properties": {}, "geometry": {"type": "Point", "coordinates": [77.2, 28.6]}},
            ],
        }
        result = checked(collection)
        self.assertEqual((result.n_parts, result.ignored), (1, 1))

    def test_a_closed_line_is_a_boundary(self):
        ring = square()["coordinates"][0]
        result = checked({"type": "LineString", "coordinates": ring})
        self.assertAlmostEqual(result.area_sqkm, 1.087, places=2)
        with self.assertRaisesMessage(AoiGeometryError, "No polygon found"):
            checked({"type": "LineString", "coordinates": ring[:-1]})

    def test_bad_json_is_refused(self):
        with self.assertRaisesMessage(AoiGeometryError, "not valid JSON"):
            geometry_from_geojson("{not json")

    def test_self_intersecting_polygon_is_repaired(self):
        x, y, d = 77.2, 28.6, 0.02
        bowtie = {"type": "Polygon", "coordinates": [[[x, y], [x + d, y + d], [x + d, y], [x, y + d], [x, y]]]}
        result = checked(bowtie)
        self.assertTrue(result.repaired)
        self.assertTrue(result.geometry.is_valid)
        self.assertEqual(result.n_parts, 2)

    def test_fingerprint_ignores_where_the_ring_starts(self):
        ring = square()["coordinates"][0]
        rotated = {"type": "Polygon", "coordinates": [ring[2:-1] + ring[:3]]}
        self.assertEqual(checked(square()).fingerprint, checked(rotated).fingerprint)
        self.assertNotEqual(checked(square()).fingerprint, checked(square(x=77.3)).fingerprint)


class UploadTests(TempDataMixin, SimpleTestCase):
    def shapefile_zip(self, names=None, drop=()):
        folder = self.tmp / "shp"
        folder.mkdir()
        frame = gpd.GeoDataFrame({"id": [1]}, geometry=[box(77.2, 28.6, 77.21, 28.61)], crs="EPSG:4326")
        frame.to_file(folder / "parcel.shp")
        buffer = io.BytesIO()
        with zipfile.ZipFile(buffer, "w") as archive:
            for part in folder.iterdir():
                if part.suffix in drop:
                    continue
                archive.write(part, (names or {}).get(part.suffix, part.name))
        return SimpleUploadedFile("parcel.zip", buffer.getvalue())

    def test_geojson_file(self):
        upload = SimpleUploadedFile("area.geojson", json.dumps(square()).encode())
        self.assertAlmostEqual(check_aoi(geometry_from_upload(upload)).area_sqkm, 1.087, places=2)

    def test_geopackage_in_another_crs_is_reprojected(self):
        frame = gpd.GeoDataFrame(geometry=[box(77.2, 28.6, 77.21, 28.61)], crs="EPSG:4326").to_crs(3857)
        path = self.tmp / "area.gpkg"
        frame.to_file(path, driver="GPKG")
        upload = SimpleUploadedFile("area.gpkg", path.read_bytes())
        self.assertAlmostEqual(check_aoi(geometry_from_upload(upload)).area_sqkm, 1.087, places=2)

    def test_zipped_shapefile(self):
        self.assertAlmostEqual(check_aoi(geometry_from_upload(self.shapefile_zip())).area_sqkm, 1.087, places=2)

    def test_shapefile_without_prj_is_refused(self):
        with self.assertRaisesMessage(AoiGeometryError, "no .prj"):
            geometry_from_upload(self.shapefile_zip(drop=(".prj",)))

    def test_zip_paths_outside_the_folder_are_refused(self):
        with self.assertRaisesMessage(AoiGeometryError, "outside its folder"):
            geometry_from_upload(self.shapefile_zip(names={".dbf": "../parcel.dbf"}))

    def kml(self, name, text):
        return check_aoi(geometry_from_upload(SimpleUploadedFile(name, text.encode())))

    def test_google_earth_kml_with_folders_and_a_pin(self):
        result = self.kml("pilot.kml", GOOGLE_EARTH_KML)
        self.assertAlmostEqual(result.area_sqkm, 1.087, places=2)
        self.assertEqual((result.n_parts, result.ignored), (1, 1))

    def test_kml_boundary_drawn_as_a_path(self):
        self.assertAlmostEqual(self.kml("path.kml", PATH_KML).area_sqkm, 1.087, places=2)

    def test_kml_multigeometry(self):
        self.assertEqual(self.kml("fields.kml", MULTI_KML).n_parts, 2)

    def test_kmz(self):
        buffer = io.BytesIO()
        with zipfile.ZipFile(buffer, "w") as archive:
            archive.writestr("doc.kml", GOOGLE_EARTH_KML)
            archive.writestr("files/icon.png", b"png")
        result = check_aoi(geometry_from_upload(SimpleUploadedFile("pilot.kmz", buffer.getvalue())))
        self.assertAlmostEqual(result.area_sqkm, 1.087, places=2)

    def test_kmz_without_kml_is_refused(self):
        buffer = io.BytesIO()
        with zipfile.ZipFile(buffer, "w") as archive:
            archive.writestr("readme.txt", "hello")
        with self.assertRaisesMessage(AoiGeometryError, "one KML document"):
            geometry_from_upload(SimpleUploadedFile("pilot.kmz", buffer.getvalue()))

    def test_broken_kml_is_refused(self):
        with self.assertRaisesMessage(AoiGeometryError, "could not be read"):
            geometry_from_upload(SimpleUploadedFile("broken.kml", b"<kml><Placemark>"))

    def test_other_formats_are_refused(self):
        with self.assertRaisesMessage(AoiGeometryError, "Upload a"):
            geometry_from_upload(SimpleUploadedFile("area.csv", b"x,y"))

    @override_settings(AOI_MAX_UPLOAD_MB=0)
    def test_large_files_are_refused(self):
        with self.assertRaisesMessage(AoiGeometryError, "larger than"):
            geometry_from_upload(SimpleUploadedFile("area.geojson", b"{}"))

    def test_temporary_files_are_removed(self):
        geometry_from_upload(SimpleUploadedFile("area.geojson", json.dumps(square()).encode()))
        self.assertEqual(list((self.data_dir / "aoi_tmp").iterdir()), [])

    def test_stored_geometry_round_trips(self):
        result = checked(square())
        path = self.data_dir / "aoi" / "x" / "aoi.geojson"
        geometry.write_aoi_geojson(result, path, {"name": "x"})
        self.assertTrue(geometry.read_aoi_geometry(path).equals(result.geometry))
        self.assertEqual(geometry.read_aoi_feature(path)["type"], "MultiPolygon")

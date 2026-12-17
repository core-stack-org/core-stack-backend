"""Pure-Python unit tests for OLC, DIGIPIN, human phrases, and code parsing."""

from pathlib import Path
import unittest

from utilities.location_codes.digipin import (
    MAX_LAT,
    MAX_LON,
    MIN_LAT,
    MIN_LON,
    common_enclosing_digipin,
    decode_digipin,
    encode_digipin,
    encode_digipin_resolutions,
    format_digipin_display,
    in_digipin_bounds,
    is_valid_digipin,
    normalize_digipin,
)
from utilities.location_codes.human_phrase import (
    build_core_stack_code,
    build_point_location_codes,
    parse_core_stack_code,
    parse_location_code_input,
)
from utilities.location_codes.olc import (
    common_enclosing_olc,
    decode as decode_olc,
    encode as encode_olc,
    encode_resolutions as encode_olc_resolutions,
    is_full,
    is_short,
    is_valid,
    recover_nearest,
    shorten,
)


class DigipinSpecTests(unittest.TestCase):
    def test_official_reference_vectors(self):
        # Official India Post INDIAPOST-gov/digipin reference vectors
        self.assertEqual(encode_digipin(13.11179621, 80.20264269, level=10), "4T396F42L7")
        decoded = decode_digipin("4P3JK852C9")
        self.assertAlmostEqual(decoded.latitude_center, 12.971601, places=5)
        self.assertAlmostEqual(decoded.longitude_center, 77.594584, places=5)
        self.assertEqual(decoded.display, "4P3 JK85 2C9")

    def test_all_ten_resolutions_nested(self):
        lat, lon = 28.622788, 77.213033  # New Delhi
        res_map = encode_digipin_resolutions(lat, lon)
        self.assertIsNotNone(res_map)
        self.assertEqual(len(res_map), 10)
        full = res_map["10"]
        self.assertEqual(len(full), 10)
        for lvl in range(1, 11):
            code = res_map[str(lvl)]
            self.assertEqual(code, full[:lvl])
            area = decode_digipin(code)
            self.assertLessEqual(area.south, lat)
            self.assertLessEqual(lat, area.north)
            self.assertLessEqual(area.west, lon)
            self.assertLessEqual(lon, area.east)

    def test_boundary_edges_and_out_of_bounds(self):
        for lat, lon in (
            (MIN_LAT, MIN_LON),
            (MAX_LAT, MAX_LON),
            (MIN_LAT, MAX_LON),
            (MAX_LAT, MIN_LON),
        ):
            self.assertTrue(in_digipin_bounds(lat, lon))
            code = encode_digipin(lat, lon, level=10, strict=True)
            self.assertEqual(len(code), 10)

        self.assertIsNone(encode_digipin(47.36559, 8.524997, strict=False))
        self.assertIsNone(encode_digipin_resolutions(47.36559, 8.524997))
        with self.assertRaises(ValueError):
            encode_digipin(47.36559, 8.524997, strict=True)

    def test_normalization_and_display(self):
        self.assertEqual(normalize_digipin("4t3 96f4 2l7"), "4T396F42L7")
        self.assertEqual(normalize_digipin("4T3-96F-42L7"), "4T396F42L7")
        self.assertEqual(normalize_digipin("DIGIPIN: 4T3 96F4 2L7"), "4T396F42L7")
        self.assertEqual(normalize_digipin("4T3 96F", allow_prefix=True), "4T396F")
        self.assertEqual(format_digipin_display("4T396F42L7"), "4T3 96F4 2L7")
        self.assertEqual(format_digipin_display("4T396F"), "4T3 96F")
        self.assertFalse(is_valid_digipin("INVALID100"))

    def test_common_enclosing_digipin(self):
        enc = common_enclosing_digipin(25.05, 75.05, 25.06, 75.06)
        self.assertIsNotNone(enc)
        area = decode_digipin(enc)
        self.assertLessEqual(area.south, 25.05)
        self.assertGreaterEqual(area.north, 25.06)
        self.assertLessEqual(area.west, 75.05)
        self.assertGreaterEqual(area.east, 75.06)


class OLCSpecTests(unittest.TestCase):
    def test_encode_decode_resolutions(self):
        lat, lon = 28.622788, 77.213033
        self.assertEqual(encode_olc(lat, lon, 10), "7JWVJ6F7+46")
        self.assertEqual(encode_olc(lat, lon, 8), "7JWVJ6F7+")
        self.assertEqual(encode_olc(lat, lon, 6), "7JWVJ600+")
        self.assertEqual(encode_olc(lat, lon, 4), "7JWV0000+")
        self.assertEqual(encode_olc(lat, lon, 2), "7J000000+")

        res_map = encode_olc_resolutions(lat, lon, lengths=(2, 4, 6, 8, 10, 11, 12, 15))
        for length_str, code in res_map.items():
            self.assertTrue(is_valid(code))
            self.assertTrue(is_full(code))
            area = decode_olc(code)
            self.assertEqual(area.code_length, int(length_str))
            self.assertLessEqual(area.south - 1e-12, lat)
            self.assertGreaterEqual(area.north + 1e-12, lat)
            self.assertLessEqual(area.west - 1e-12, lon)
            self.assertGreaterEqual(area.east + 1e-12, lon)

    def test_poles_and_antimeridian_wrap(self):
        north_pole = encode_olc(90.0, 0.0, 10)
        self.assertTrue(is_full(north_pole))
        area_np = decode_olc(north_pole)
        self.assertAlmostEqual(area_np.north, 90.0, places=6)

        self.assertEqual(encode_olc(25.0, 185.0, 10), encode_olc(25.0, -175.0, 10))
        self.assertEqual(encode_olc(25.0, -185.0, 10), encode_olc(25.0, 175.0, 10))

        with self.assertRaises(ValueError):
            encode_olc(25.0, 75.0, 9)

    def test_shorten_and_recover_nearest(self):
        full = encode_olc(25.1234, 75.0812, 10)
        short = shorten(full, 25.10, 75.10, max_trim=4)
        self.assertTrue(is_short(short))
        self.assertEqual(len(short), 7)  # XXXX+XX
        recovered = recover_nearest(short, 25.10, 75.10)
        self.assertEqual(recovered, full)

    def test_common_enclosing_olc(self):
        enc = common_enclosing_olc(25.05, 75.05, 25.06, 75.06)
        self.assertIsNotNone(enc)
        area = decode_olc(enc)
        self.assertLessEqual(area.south, 25.05)
        self.assertGreaterEqual(area.north, 25.06)
        self.assertLessEqual(area.west, 75.05)
        self.assertGreaterEqual(area.east, 75.06)


class HumanPhraseAndParserTests(unittest.TestCase):
    def test_point_bundle_and_cs_handle_roundtrip(self):
        bundle = build_point_location_codes(
            25.1234,
            75.0812,
            entity_type="mws",
            entity_id="12_1001",
            state="Rajasthan",
            district="Bhilwara",
            tehsil="Mandalgarh",
            ref_lat=25.10,
            ref_lon=75.10,
            ref_landmark_lat=25.10,
            ref_landmark_lon=75.10,
            ref_landmark_name="Rampura",
        )
        self.assertTrue(is_full(bundle["olc"]))
        self.assertTrue(is_short(bundle["olc_short"]))
        self.assertIn("Mandalgarh, Rajasthan", bundle["olc_locality"])
        self.assertEqual(len(bundle["digipin"]), 10)
        self.assertIn(" ", bundle["digipin_display"])
        self.assertTrue(bundle["core_stack_code"].startswith("CS-MWS:12_1001@"))
        self.assertIn("Rampura", bundle["human_phrase"])
        self.assertIn("DIGIPIN", bundle["human_phrase"])

        etype, eid, inner = parse_core_stack_code(bundle["core_stack_code"])
        self.assertEqual(etype, "mws")
        self.assertEqual(eid, "12_1001")
        self.assertEqual(inner, bundle["olc"])

        # Parse full OLC, short OLC with locality resolver, DIGIPIN, CS handle, lat/lon
        parsed_cs = parse_location_code_input(bundle["core_stack_code"])
        self.assertEqual(parsed_cs.entity_type, "mws")
        self.assertEqual(parsed_cs.entity_id, "12_1001")
        self.assertAlmostEqual(parsed_cs.latitude, 25.1234, places=3)

        parsed_short = parse_location_code_input(
            bundle["olc_locality"],
            locality_resolver=lambda loc: (25.10, 75.10, "Mandalgarh, Rajasthan"),
        )
        self.assertEqual(parsed_short.canonical_code, bundle["olc"])

        parsed_dp = parse_location_code_input(bundle["digipin_display"])
        self.assertEqual(parsed_dp.scheme, "digipin")
        self.assertEqual(parsed_dp.canonical_code, bundle["digipin"])
        self.assertFalse(parsed_dp.is_coarse)

        parsed_coarse_dp = parse_location_code_input(bundle["digipin"][:6])
        self.assertTrue(parsed_coarse_dp.is_coarse)
        self.assertEqual(parsed_coarse_dp.resolution, 6)

    def test_no_forbidden_brand_word_in_location_codes_package(self):
        forbidden = "goo" + "gle"
        pkg_dir = Path(__file__).resolve().parent
        for py_file in pkg_dir.rglob("*.py"):
            if py_file.name == "test_engine.py":
                continue
            text = py_file.read_text(encoding="utf-8").lower()
            self.assertNotIn(forbidden, text, f"Forbidden word found in {py_file}")


if __name__ == "__main__":
    unittest.main()

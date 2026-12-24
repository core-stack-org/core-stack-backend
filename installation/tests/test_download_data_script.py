from __future__ import annotations

import subprocess
import textwrap
import unittest
from pathlib import Path


REPO_ROOT = Path(__file__).resolve().parents[2]
DOWNLOAD_SCRIPT = REPO_ROOT / "installation" / "docker" / "download-data.sh"


def run_bash(script: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        ["bash", "-lc", script],
        cwd=REPO_ROOT,
        text=True,
        capture_output=True,
        check=False,
    )


class DownloadDataScriptTests(unittest.TestCase):
    def test_skip_layer_setup_does_not_call_manage_py(self) -> None:
        result = run_bash(
            textwrap.dedent(
                f"""
                DATA_DIR="$(mktemp -d)"
                source "{DOWNLOAD_SCRIPT}"
                SKIP_LAYER_SETUP=1
                download_local_compute_layers
                download_tehsil_mws
                """
            )
        )

        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("Skipping local compute base-layer downloads", result.stdout)
        self.assertIn("Skipping tehsil_mws download", result.stdout)

    def test_large_downloads_have_independent_skip_flags(self) -> None:
        result = run_bash(
            textwrap.dedent(
                f"""
                DATA_DIR="$(mktemp -d)"
                source "{DOWNLOAD_SCRIPT}"
                SKIP_ADMIN_BOUNDARY_DOWNLOAD=1
                SKIP_BASE_LAYER_DOWNLOAD=1
                SKIP_TEHSIL_MWS_DOWNLOAD=1
                download_admin_boundary
                download_local_compute_layers
                download_tehsil_mws
                """
            )
        )

        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("SKIP_ADMIN_BOUNDARY_DOWNLOAD=1", result.stdout)
        self.assertIn("Skipping local compute base-layer downloads", result.stdout)
        self.assertIn("Skipping tehsil_mws download", result.stdout)

    def test_place_extraction_ignores_macosx_and_handles_nested_admin_zip_layout(
        self,
    ) -> None:
        result = run_bash(
            textwrap.dedent(
                f"""
                DATA_DIR="$(mktemp -d)"
                trap 'rm -rf "$DATA_DIR"' EXIT
                source "{DOWNLOAD_SCRIPT}"
                mkdir -p "$EXTRACT/__MACOSX/admin-boundary"
                mkdir -p "$EXTRACT/wrapper/admin-boundary/input/bihar"
                mkdir -p "$EXTRACT/wrapper/admin-boundary/output/bihar"
                echo '{{}}' > "$EXTRACT/wrapper/admin-boundary/input/soi_tehsil.geojson"
                echo '{{}}' > "$EXTRACT/wrapper/admin-boundary/input/bihar/banka.geojson"
                place_extraction
                admin_boundary_ready
                test -f "$ADMIN_DIR/input/soi_tehsil.geojson"
                test -f "$ADMIN_DIR/input/bihar/banka.geojson"
                test -d "$ADMIN_DIR/output/bihar"
                test ! -e "$ADMIN_DIR/__MACOSX"
                """
            )
        )

        self.assertEqual(result.returncode, 0, result.stderr)

    def test_script_invokes_requested_layer_setup_commands(self) -> None:
        script = DOWNLOAD_SCRIPT.read_text(encoding="utf-8")
        self.assertIn("local_compute_layer_setup terrain mws lulc_v3", script)
        self.assertIn("local_compute_layer_setup static_layers", script)
        self.assertIn("local_compute_layer_setup tehsil_level", script)
        self.assertIn("local_compute_layer_setup --ensure-soi-tehsil", script)
        self.assertIn("1nwImymR86Zl7gFauD_EtqTiD9txSQxLo", script)
        self.assertIn("1a88TsSH3wX16TXRgSnBNILyXj6DIuD6I", script)
        self.assertIn("download_tehsil_mws", script)
        self.assertNotIn("tehsil_watersheds", script)
        self.assertIn('DATA_DIR="${DATA_DIR:-/var/tmp/core-stack-data}"', script)

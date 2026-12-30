"""The service must not start with the public placeholder values of .env.example."""

import os
import re
import subprocess
import sys
from pathlib import Path

from django.conf import settings
from django.test import SimpleTestCase

EXAMPLE = Path(settings.BASE_DIR) / "deploy" / "aoi" / ".env.example"
SECRETS = ("SECRET_KEY", "DB_PASSWORD", "AOI_SERVICE_TOKEN")


def load_settings(**changes):
    """Load settings_aoi in a new process, as a container start does."""
    env = {
        **os.environ,
        "SECRET_KEY": "k" * 50,
        "DB_PASSWORD": "p" * 24,
        "AOI_SERVICE_TOKEN": "t" * 48,
        **changes,
    }
    return subprocess.run(
        [sys.executable, "-c", "import nrm_app.settings_aoi"],
        cwd=settings.BASE_DIR, env=env, capture_output=True, text=True, timeout=60,
    )


class PlaceholderSecretsTests(SimpleTestCase):
    def test_starts_with_own_values(self):
        result = load_settings()
        self.assertEqual(result.returncode, 0, result.stderr[-500:])

    def test_refuses_each_placeholder_of_the_example_file(self):
        example = dict(re.findall(r"(?m)^([A-Z_]+)=(.*)$", EXAMPLE.read_text()))
        for name in SECRETS:
            with self.subTest(name=name):
                result = load_settings(**{name: example[name]})
                self.assertNotEqual(result.returncode, 0)
                self.assertIn(f"{name} still has the placeholder", result.stderr)

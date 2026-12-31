"""The API guide (aoi/static/aoi/api-guide.json) describes the API as it is."""

import json
import re
from pathlib import Path

from django.conf import settings
from django.test import SimpleTestCase, TestCase

from aoi import data, registry, urls

GUIDE = json.loads((Path(settings.BASE_DIR) / "aoi/static/aoi/api-guide.json").read_text())
ENDPOINTS = [e for group in GUIDE["groups"] for e in group["endpoints"]]
# Sign-in and keys work only in the browser.
NOT_FOR_SCRIPTS = {"/auth/google/", "/auth/dev/", "/auth/logout/", "/keys/", "/keys/{prefix}/"}


def routes() -> set:
    found = set()
    for pattern in urls.urlpatterns:
        route = str(pattern.pattern)
        if not route.startswith(urls.v2):
            continue
        path = "/" + re.sub(r"<(?:\w+:)?(\w+)>", r"{\1}", route.removeprefix(urls.v2))
        if path not in NOT_FOR_SCRIPTS:
            methods = {"get", "post", "put", "patch", "delete"} & set(dir(pattern.callback.view_class))
            found |= {(m.upper(), path) for m in methods}
    return found


class ApiGuideTests(SimpleTestCase):
    def test_lists_every_call(self):
        self.assertEqual({(e["method"], e["path"]) for e in ENDPOINTS}, routes())

    def test_path_parameters_are_described(self):
        for e in ENDPOINTS:
            described = {p["name"] for p in e["params"] if p["in"] == "path"}
            self.assertEqual(described, set(re.findall(r"{(\w+)}", e["path"])), e["id"])

    def test_links_lead_somewhere(self):
        known = {e["id"] for e in ENDPOINTS} | {"datasets", "limits", "errors", "start", "script", "certificate"}
        self.assertEqual(set(re.findall(r"\(#/api/([\w-]+)\)", json.dumps(GUIDE))) - known, set())

    def test_lists_every_dataset_and_which_have_values(self):
        self.assertEqual(set(GUIDE["datasets"]), set(registry.aoi_layers()))
        self.assertEqual({k for k, v in GUIDE["datasets"].items() if v["fields"]}, set(data.names()))
        for dataset, layer in registry.aoi_layers().items():
            self.assertEqual(GUIDE["datasets"][dataset]["title"], layer.title)


class PortalConfigTests(TestCase):
    def test_the_page_has_every_limit_the_guide_names(self):
        limits = self.client.get("/").context["config"]["limits"]
        named = set(re.findall(r"{(\w*(?:max|min|quota)\w*)}", json.dumps(GUIDE)))
        self.assertTrue(named)
        self.assertEqual(named - set(limits), set())

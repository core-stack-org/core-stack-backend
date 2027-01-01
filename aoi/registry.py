"""The layer registry (computing/layer_registry.yaml), as the AOI service reads it."""

import functools
import logging
from dataclasses import dataclass, field
from pathlib import Path

import yaml
from django.conf import settings

logger = logging.getLogger(__name__)
SUPPORTED_METHODS = ("raster_clip", "vector_clip", "mws_lookup", "cropping_intensity",
                     "change_detection", "tree_health", "tree_overall_change",
                     "zone_of_influence", "terrain_clusters", "terrain_lulc",
                     "drainage_density", "facility_distance", "village_data")
OVERLAP_STEP = "aoi_overlap"
FINALIZE_STEP = "aoi_finalize"


class RegistryError(ValueError):
    pass


@dataclass(frozen=True)
class InputFile:
    path: Path  # absolute, under the base-layer root
    name: str  # output name, e.g. lulc_v4_2023_2024
    year: int | None = None
    layer: str | None = None

    @property
    def exists(self) -> bool:
        return self.path.is_file()

    def readable_path(self) -> Path:
        """A GeoJSON's FlatGeobuf twin (manage.py index_swb_base_layers writes
        them) when there is one: indexed, so reads take well under a second
        instead of minutes. A twin older than its GeoJSON was made from an
        earlier version of it, so the GeoJSON is read instead, slowly but right."""
        if self.path.suffix.lower() == ".geojson":
            fgb = self.path.with_suffix(".fgb")
            if fgb.is_file():
                if fgb.stat().st_mtime >= self.path.stat().st_mtime:
                    return fgb
                logger.warning(
                    "%s is older than %s; reading the GeoJSON. Run "
                    "manage.py index_swb_base_layers --overwrite to refresh it.", fgb, self.path.name,
                )
        return self.path


@dataclass(frozen=True)
class Layer:
    id: str
    title: str
    category: str
    method: str
    categorical: bool
    depends_on: tuple = ()
    input_specs: tuple = field(default=(), repr=False)
    classes: dict = field(default_factory=dict, repr=False)  # code -> name
    options: dict = field(default_factory=dict, repr=False)  # the entry's aoi: block

    @property
    def supported(self) -> bool:
        return self.method in SUPPORTED_METHODS

    @property
    def is_yearly(self) -> bool:
        return any("years" in spec for spec in self.input_specs)

    def input_files(self, start_year=None, end_year=None) -> list[InputFile]:
        # One fixed file: its outputs take the layer's id (aez.gpkg, not
        # AEZ_GeoJSON.gpkg). Several files or years keep each file's name.
        single = len(self.input_specs) == 1 and "years" not in self.input_specs[0]
        files = []
        for spec in self.input_specs:
            template = spec["path"]
            years = _years(spec.get("years"))
            if years:
                for year in years:
                    if start_year and year < start_year:
                        continue
                    if end_year and year > end_year:
                        continue
                    rel = template.format(year=year, next_year=year + 1)
                    files.append(_input(rel, year, spec.get("layer")))
            else:
                files.append(_input(template, None, spec.get("layer"), self.id if single else None))
        return files

    def availability(self) -> dict:
        files = self.input_files()
        present = [f for f in files if f.exists]
        return {
            "available": self.supported and bool(present),
            "inputs_present": len(present),
            "inputs_total": len(files),
            "years": sorted({f.year for f in present if f.year}),
        }

    def as_dict(self) -> dict:
        return {
            "id": self.id,
            "title": self.title,
            "category": self.category,
            "method": self.method,
            "yearly": self.is_yearly,
        }


def _input(rel: str, year, layer, name=None) -> InputFile:
    path = Path(settings.AOI_BASE_ROOT) / rel
    return InputFile(path=path, name=name or Path(rel).stem, year=year, layer=layer)


def base_input(template: str, year=None) -> InputFile:
    """A base file a layer's aoi: options name (a path template, like inputs')."""
    rel = template.format(year=year, next_year=year + 1) if year is not None else template
    return _input(rel, year, None)


def _years(spec) -> list[int]:
    if spec is None:
        return []
    if isinstance(spec, list):
        return [int(y) for y in spec]
    start, _, end = str(spec).partition("-")
    return list(range(int(start), int(end or start) + 1))


def load() -> dict:
    return _load(str(settings.AOI_REGISTRY_PATH))


@functools.lru_cache(maxsize=4)
def _load(path: str) -> dict:
    raw = yaml.safe_load(Path(path).read_text())
    layers = {}
    for entry in raw.get("layers", []):
        layer_id = entry["id"]
        if layer_id in layers or layer_id in (OVERLAP_STEP, FINALIZE_STEP):
            raise RegistryError(f"Duplicate or reserved layer id: {layer_id}")
        aoi = entry.get("aoi") or {}
        layers[layer_id] = Layer(
            id=layer_id,
            title=entry.get("title", layer_id),
            category=entry.get("category", "other"),
            method=aoi.get("method", "not_applicable"),
            categorical=bool(aoi.get("categorical", False)),
            depends_on=tuple(entry.get("depends_on", [])),
            input_specs=tuple(entry.get("inputs", [])),
            classes={int(k): str(v) for k, v in (aoi.get("classes") or {}).items()},
            options=dict(aoi),
        )
    for layer in layers.values():
        unknown = set(layer.depends_on) - set(layers)
        if unknown:
            raise RegistryError(f"{layer.id} depends on unknown layers {sorted(unknown)}")
    return {"layers": layers, "overlap": raw.get("overlap", {})}


def layers() -> dict[str, Layer]:
    return load()["layers"]


def aoi_layers() -> dict[str, Layer]:
    return {k: v for k, v in layers().items() if v.supported}


def overlap_input(name: str) -> InputFile | None:
    spec = load()["overlap"].get(name)
    if not spec:
        return None
    return _input(spec["path"], None, spec.get("layer"))


def run_order(dataset_ids) -> list[str]:
    """The requested datasets plus their prerequisites, prerequisites first."""
    all_layers = aoi_layers()
    unknown = [d for d in dataset_ids if d not in all_layers]
    if unknown:
        raise RegistryError(f"Unknown or unsupported datasets: {', '.join(sorted(unknown))}")
    order, seen = [], set()

    def visit(layer_id, path=()):
        if layer_id in path:
            raise RegistryError(f"Dependency cycle through {layer_id}")
        if layer_id in seen:
            return
        for dep in all_layers[layer_id].depends_on:
            visit(dep, path + (layer_id,))
        seen.add(layer_id)
        order.append(layer_id)

    for layer_id in dataset_ids:
        visit(layer_id)
    return order


def step_order(dataset_ids) -> list[str]:
    return [OVERLAP_STEP, *run_order(dataset_ids), FINALIZE_STEP]

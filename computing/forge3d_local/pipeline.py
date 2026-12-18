"""Run all four CoRE Stack visualization products from a local scene manifest."""

from __future__ import annotations

import json
import time
from datetime import datetime, timezone
from pathlib import Path

import yaml

from .prepare import file_hash, load_config, prepare, texture
from .presentation import legend_rows, make_flyover, plate, plan_view, write_report
from .render import Renderer


def run_pipeline(config_path, *, output_root=None, progress=print):
    """Create a new run folder; every source file remains read-only.

    This function can be called by another local pipeline or a job worker.
    No web service, Earth Engine credentials, or publication is required.
    """
    config = load_config(config_path)
    root = Path(output_root or config["output_root"]).resolve()
    run_name = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S_%fZ")
    output = root / run_name
    output.mkdir(parents=True, exist_ok=False)
    manifest = {"status": "running", "started_at": datetime.now(timezone.utc).isoformat(),
                "config_sha256": file_hash(config_path), "output_directory": str(output),
                "products": [], "pipeline": "computing.forge3d_local", "schema_version": 1}
    manifest_path = output / "manifest.json"

    def save_manifest():
        manifest_path.write_text(json.dumps(manifest, indent=2, ensure_ascii=False))

    save_manifest()
    start = time.perf_counter()
    try:
        (output / "scene.resolved.yaml").write_text(yaml.safe_dump(config, sort_keys=False, allow_unicode=True))
        progress(f"Preparing local display grid: {output}")
        prepared, metadata = prepare(config, output)
        progress(f"Initializing forge3D hardware renderer ({metadata['crs']})")
        renderer = Renderer(config, metadata, output)
        manifest.update(renderer="forge3d", renderer_version=renderer.f3d.__version__,
                        device=renderer.device, sources=metadata["sources"])
        settings = config["render"]
        attribution = config.get("attribution", "CoRE Stack")
        note = (f"Elevation in metres; vertical exaggeration {settings['vertical_exaggeration']:g}×. "
                "Colours and symbols drape onto the elevation surface. Use the north-up plan for scale.")
        overview_period = config["periods"][-1]
        overview_texture = texture(prepared, config, metadata, overview_period)
        overview_legend = legend_rows(config, metadata, period=overview_period, context=True)
        progress("Rendering watershed landscape and report illustration")
        overview = renderer.render(prepared, overview_texture, size=settings["size"], samples=settings["samples"])
        overview.save(output / "watershed_view.png")
        report_image = renderer.render(prepared, overview_texture, size=settings["report_size"], samples=settings["samples"])
        plate([report_image], config["title"], [f"Landscape context · land cover {overview_period['label']}"],
              overview_legend, note, attribution).save(output / "report_overview.png")
        relief = renderer.render(prepared, texture(prepared, config, metadata),
                                 size=settings["size"], samples=settings["samples"])
        plate([relief], config["title"], ["Relief and recorded context"],
              legend_rows(config, metadata, context=True), note,
              attribution).save(output / "terrain_relief.png")
        overhead = plan_view(overview_texture, metadata["span_m"], size=1000)
        plate([overhead], config["title"], ["North-up plan · recorded source features"],
              overview_legend,
              "The scale bar applies to this plan only. Yellow outlines the selected watershed.",
              attribution, crop=False).save(output / "watershed_plan.png")
        figures = [("report_overview.png", f"Watershed terrain, {overview_period['label']} land cover, drainage, waterbodies, village boundaries and recorded assets."),
                   ("terrain_relief.png", "Relief with drainage, waterbodies, village boundaries and recorded assets."),
                   ("watershed_plan.png", "North-up plan with the same source features and a metric scale bar.")]
        products = ["watershed_view.png", "terrain_relief.png", "report_overview.png", "watershed_plan.png"]
        period_images, water_images = [], []
        for period in config["periods"]:
            progress(f"Rendering fixed-camera comparison period {period['label']}")
            land_texture = texture(prepared, config, metadata, period, context=False)
            image = renderer.render(prepared, land_texture, size=settings["size"], samples=settings["samples"])
            name = f"lulc_{period['id']}.png"
            image.save(output / name)
            products.append(name)
            period_images.append(image)
            water_texture = texture(prepared, config, metadata, period, water=True, context=False)
            water = renderer.render(prepared, water_texture, size=settings["size"], samples=settings["samples"])
            name = f"water_{period['id']}.png"
            water.save(output / name)
            products.append(name)
            water_images.append(water)
        comparison_note = (f"Fixed terrain, camera, lighting and legend; {settings['vertical_exaggeration']:g}× vertical exaggeration. "
                           f"Common valid coverage inside the watershed: {metadata['common_lulc_fraction_in_roi']:.1%}. "
                           "Display sampling supports visual comparison; compute areas from native analytical rasters.")
        first_period = config["periods"][0]
        subtitles = [p["label"] for p in config["periods"]]
        plate(period_images, "Land use and land cover through time", subtitles,
              legend_rows(config, metadata, period=first_period), comparison_note, attribution,
              image_width=800).save(output / "lulc_comparison.png")
        plate(water_images, "Seasonal water extent through time", subtitles,
              legend_rows(config, metadata, period=first_period, water=True),
              "Water classes come from each annual LULC raster; mapped waterbody polygons are a separate context layer. "
              + comparison_note, attribution, image_width=800).save(output / "water_comparison.png")
        products.extend(["lulc_comparison.png", "water_comparison.png"])
        figures.extend([("lulc_comparison.png", "Land-cover periods rendered with identical view and legend."),
                        ("water_comparison.png", "Seasonal water classes from the same annual LULC periods.")])
        products.extend(make_flyover(renderer, prepared, overview_texture, config, output, progress))
        write_report(config, metadata, output, figures)
        products.extend(["report.html", "report_fragment.html", "prepared.npz", "grid.json", "scene.resolved.yaml", "environment.hdr"])
        manifest.update(status="complete", finished_at=datetime.now(timezone.utc).isoformat(),
                        total_seconds=round(time.perf_counter() - start, 3),
                        render_timings=renderer.timings,
                        products=[{"path": name, "bytes": (output / name).stat().st_size,
                                   "sha256": file_hash(output / name)} for name in products])
        save_manifest()
        progress(f"Completed all four products: {output / 'report.html'}")
        return output
    except BaseException as error:
        manifest.update(status="failed", error=f"{type(error).__name__}: {error}",
                        total_seconds=round(time.perf_counter() - start, 3))
        save_manifest()
        raise

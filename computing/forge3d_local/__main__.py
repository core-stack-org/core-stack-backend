"""Run with python -m computing.forge3d_local --help."""

import argparse
import json
import tempfile
from pathlib import Path

from .resolver import resolve_scene, scene_yaml
from .sources import fetch_demo


def main(argv=None):
    parser = argparse.ArgumentParser(description="Local terrain maps, reports, comparisons and flyovers")
    commands = parser.add_subparsers(dest="command", required=True)
    resolve = commands.add_parser("resolve", help="Find a local scene and list available data")
    resolve.add_argument("--out", type=Path, help="Write scene YAML")
    resolve.add_argument("--json", action="store_true")
    run = commands.add_parser("run", help="Render from local files")
    run.add_argument("--config", help="Scene YAML with paths relative to this file")
    run.add_argument("--output-root", help="Root for new timestamped run folders")
    demo = commands.add_parser("demo", help="Reuse local data or fetch a bounded public sample")
    demo.add_argument("--destination", type=Path, required=True)
    demo.add_argument("--bbox", nargs=4, type=float, metavar=("WEST", "SOUTH", "EAST", "NORTH"))
    demo.add_argument("--years", nargs=2, type=int)
    demo.add_argument("--download-only", action="store_true")
    for command in (resolve, run, demo):
        for key in ("q", "code", "mws-id", "state", "district", "block"):
            command.add_argument("--" + key)
        command.add_argument("--lat", type=float)
        command.add_argument("--lon", type=float)
        command.add_argument("--offline", action="store_true", help="Never fetch remote data")
    args = parser.parse_args(argv)
    location = {k: getattr(args, k) for k in
                ("q", "code", "mws_id", "lat", "lon", "state", "district", "block")}
    supplied = any(v is not None for v in location.values())
    if args.offline:
        import pyproj
        pyproj.network.set_network_enabled(False)
    if args.command == "demo" and not supplied:
        location.update(state="jharkhand", district="dumka", block="masalia")
    scene = None
    if args.command != "run" or supplied or not args.config:
        try:
            scene = resolve_scene(**location, offline=args.offline, config_path=getattr(args, "config", None))
        except (ValueError, OSError) as exc:
            parser.error(str(exc))
    if args.command == "resolve":
        if args.out:
            args.out.write_text(scene_yaml(scene), encoding="utf-8")
        print(json.dumps(scene, ensure_ascii=False, indent=2) if args.json else scene_yaml(scene))
        return
    if args.command == "demo":
        if args.bbox and not (args.bbox[0] < args.bbox[2] and args.bbox[1] < args.bbox[3]):
            parser.error("bbox needs west < east and south < north")
        reuse = scene["ready"] and not args.bbox and (
            not args.years or [str(y) for y in args.years] == [p["id"] for p in scene["periods"]])
        if reuse:
            args.destination.mkdir(parents=True, exist_ok=True)
            config = args.destination / "scene.yaml"
            with config.open("x", encoding="utf-8") as stream:
                stream.write(scene_yaml(dict(scene, output_root="runs")))
        else:
            if args.offline:
                parser.error("Offline demo needs a matching local scene and periods without a bbox override")
            lat, lon = scene["center"]["lat"], scene["center"]["lon"]
            bbox = args.bbox or ([lon-.05, lat-.05, lon+.05, lat+.05] if supplied
                                 else [87.08, 24.10, 87.18, 24.20])
            config = fetch_demo(args.destination, state=scene["state"], district=scene["district"],
                                block=scene["block"], bbox=bbox, years=args.years or (2017, 2023),
                                mws_id=args.mws_id or (scene.get("mws_id") if not args.bbox else None),
                                offline=args.offline)
        print(f"Local scene manifest: {config}", flush=True)
        if args.download_only:
            return
        output_root = None
    else:
        config, output_root = args.config, args.output_root
        if scene and not scene["ready"]:
            parser.error(" / ".join(scene["issues"]))
    from .pipeline import run_pipeline

    if args.command == "run" and scene:
        # Preserve the selected ROI even when it differs from the original YAML.
        root = Path(output_root or scene["output_root"])
        root.mkdir(parents=True, exist_ok=True)
        with tempfile.TemporaryDirectory(dir=root) as folder:
            config = Path(folder) / "scene.yaml"
            config.write_text(scene_yaml(scene), encoding="utf-8")
            run_pipeline(config, output_root=root)
    else:
        run_pipeline(config, output_root=output_root)


if __name__ == "__main__":
    main()

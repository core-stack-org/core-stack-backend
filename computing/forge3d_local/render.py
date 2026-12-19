"""Headless forge3D rendering with one GPU session per local batch."""

from __future__ import annotations

import time
from pathlib import Path

import numpy as np
from PIL import Image


class Renderer:
    """Public native APIs only; no desktop viewer or software stand-in."""

    def __init__(self, config, metadata, output):
        import forge3d as f3d

        self.f3d = f3d
        self.config = config
        self.metadata = metadata
        self.device = f3d.device_probe()
        if self.device.get("status") != "ok" or self.device.get("software_fallback"):
            raise RuntimeError(f"A physical Vulkan/Metal/DX12 adapter is required: {self.device}")
        self.session = f3d.Session(window=False, backend=self.device["backend"].lower())
        self.renderer = f3d.TerrainRenderer(self.session)
        self.material = f3d.MaterialSet.terrain_default()
        environment = Path(output) / "environment.hdr"
        # A small constant environment provides neutral fill light. No external asset.
        environment.write_bytes(b"#?RADIANCE\nFORMAT=32-bit_rle_rgbe\n\n-Y 2 +X 2\n"
                                + bytes([180, 190, 205, 128]) * 4)
        self.environment = f3d.IBL.from_hdr(str(environment), intensity=1.0)
        self.timings = []

    def render(self, prepared, rgba, *, size, azimuth=None, polar=None, samples=1):
        from forge3d.terrain_params import (make_terrain_params_config, PomSettings,
                                          OfflineQualitySettings, ShadowSettings)

        f3d = self.f3d
        camera = self.config["render"]["camera"]
        span = self.metadata["span_m"]
        heights = prepared["heightmap"]
        low = float(heights[prepared["valid_dem"]].min())
        high = max(low + 1, float(heights[prepared["valid_dem"]].max()))
        overlay = f3d.OverlayLayer.from_raster_rgba(rgba, strength=1.0)
        shadows = ShadowSettings(
            enabled=True, technique="PCF", resolution=1024, cascades=1,
            max_distance=span * 4, softness=1.5, intensity=.45,
            slope_scale_bias=.001, depth_bias=.0005, normal_bias=.0002,
            min_variance=.0001, light_bleed_reduction=.5, evsm_exponent=40,
            fade_start=1.0,
        )
        params = make_terrain_params_config(
            size_px=tuple(size), render_scale=1.0, terrain_span=span, msaa_samples=1,
            z_scale=float(self.config["render"]["vertical_exaggeration"]),
            exposure=1.15, domain=(low, high), albedo_mode="colormap",
            colormap_strength=1.0, hue_variation_strength=0.0,
            ibl_enabled=True, ibl_intensity=1.0, sun_intensity=4.0,
            light_azimuth_deg=225.0, light_elevation_deg=45.0,
            cam_target=(0.0, 0.0, 0.0),
            cam_radius=span * float(camera["distance_factor"]),
            cam_phi_deg=float(camera["azimuth_deg"] if azimuth is None else azimuth),
            cam_theta_deg=float(camera["polar_deg"] if polar is None else polar),
            fov_y_deg=float(camera["fov_deg"]), camera_mode="mesh:zup:north",
            # A camera outside the default 6 km far plane otherwise yields empty frames.
            clip=(1.0, span * 10), overlays=[overlay], shadows=shadows,
            nodata_height_below=-.5,
            pom=PomSettings(enabled=False, mode="Occlusion", scale=0,
                            min_steps=1, max_steps=1, refine_steps=0,
                            shadow=False, occlusion=False),
            aa_seed=42, terrain_crs=self.metadata["crs"],
        )
        start = time.perf_counter()
        native_params = f3d.TerrainRenderParams(params)
        if samples > 1:
            from forge3d.offline import render_offline

            result = render_offline(
                self.renderer, self.material, self.environment, native_params, heights,
                settings=OfflineQualitySettings(enabled=True, adaptive=False,
                    max_samples=samples, min_samples=samples, batch_size=samples),
            )
            frame = result.frame
        else:
            frame = self.renderer.render_terrain_pbr_pom(
                material_set=self.material, env_maps=self.environment,
                params=native_params, heightmap=heights,
            )
        pixels = np.asarray(frame.to_numpy(), dtype=np.uint8)
        if pixels.shape != (int(size[1]), int(size[0]), 4):
            raise RuntimeError(f"Unexpected render shape: {pixels.shape}")
        # A mostly constant image is an unavailable/incorrectly framed render.
        foreground = np.any(pixels[..., :3] != pixels[0, 0, :3], axis=-1)
        if foreground.mean() < .08:
            raise RuntimeError("Rendered terrain covers less than 8% of the frame; check camera")
        self.timings.append({"size": list(size), "samples": samples,
                             "seconds": round(time.perf_counter() - start, 4),
                             "foreground_fraction": round(float(foreground.mean()), 4)})
        return Image.fromarray(pixels, "RGBA").convert("RGB")

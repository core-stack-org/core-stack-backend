"""Legible report figures, comparison plates, and locally playable explainers."""

from __future__ import annotations

import html
import json
import shutil
import subprocess
from pathlib import Path

import numpy as np
from PIL import Image, ImageDraw, ImageFont



INK = "#263e3b"
PAPER = "#f7f6f0"
MUTED = "#526864"


def font(size, bold=False):
    name = "DejaVuSans-Bold.ttf" if bold else "DejaVuSans.ttf"
    return ImageFont.truetype(name, size)


def wrapped(draw, xy, text, *, width, size, fill=INK, bold=False):
    """Wrap to actual font width, including long source labels."""
    face = font(size, bold)
    words = str(text).split()
    lines, line = [], ""
    for word in words:
        candidate = (line + " " + word).strip()
        if line and draw.textlength(candidate, font=face) > width:
            lines.append(line)
            line = word
        else:
            line = candidate
    if line:
        lines.append(line)
    x, y = xy
    for line in lines:
        draw.text((x, y), line, font=face, fill=fill)
        y += int(size * 1.4)
    return y


def legend_rows(config, metadata, *, period=None, water=False, context=False):
    rows = []
    if period:
        for value, style in sorted(period["lulc"]["palette"].items()):
            if value == period["lulc"].get("nodata") or water and value not in period["water_classes"]:
                continue
            rows.append((style["label"], style["color"]))
        if water:
            rows.append(("Other valid land-cover classes", "#d8dacc"))
        rows.append(("Missing in at least one comparison period", "#bfbfbf"))
    if context:
        for entry in metadata["layers"]:
            if entry["style"] == "choropleth":
                rows.extend((f"{entry['label']} · {item['label']}", item["color"])
                            for item in entry["classes"])
            else:
                rows.append((entry["label"], entry["color"]))
    rows.append(("Selected watershed", "#ffcc46"))
    return rows


def crop_frames(images):
    """Use one union crop for fixed-camera panes; never stretch their geography."""
    boxes = []
    for image in images:
        pixels = np.asarray(image)
        mask = np.any(pixels[..., :3] != pixels[0, 0, :3], axis=-1)
        yy, xx = np.nonzero(mask)
        if not len(xx):
            raise ValueError("Cannot compose an empty terrain frame")
        boxes.append((xx.min(), yy.min(), xx.max() + 1, yy.max() + 1))
    margin = round(min(images[0].size) * .035)
    bounds = (max(0, min(b[0] for b in boxes) - margin),
              max(0, min(b[1] for b in boxes) - margin),
              min(images[0].width, max(b[2] for b in boxes) + margin),
              min(images[0].height, max(b[3] for b in boxes) + margin))
    return [image.crop(bounds) for image in images]


def plate(images, title, subtitles, rows, note, attribution, *, image_width=None, crop=True):
    """Shared legend and identical pane dimensions preserve comparison meaning."""
    if crop:
        images = crop_frames(images)
    pane_width = image_width or images[0].width
    pane_height = round(images[0].height * pane_width / images[0].width)
    gap, margin = 24, 32
    width = pane_width * len(images) + gap * (len(images) - 1) + 2 * margin
    size = max(16, min(28, round(width / 58)))
    header = int(size * 5.0)
    columns = 2 if width < 1800 else 3
    # Measure all footnotes before allocating the final canvas.
    probe = ImageDraw.Draw(Image.new("RGB", (width, 1)))
    title_height = wrapped(probe, (0, 0), title, width=width - 2 * margin, size=size + 10, bold=True)
    header = max(header, title_height + size * 3)
    column_width = (width - margin * 2) / columns
    row_heights = []
    for start in range(0, len(rows), columns):
        row_heights.append(max(int(size * 2.2), *(wrapped(probe, (0, 0), label,
                            width=column_width - 45, size=size - 2) + 12
                            for label, _ in rows[start:start + columns])))
    legend_height = sum(row_heights) + 36
    notes_height = wrapped(probe, (0, 0), note, width=width - margin * 2, size=size - 2)
    height = header + pane_height + legend_height + notes_height + size * 4
    result = Image.new("RGB", (width, height), PAPER)
    draw = ImageDraw.Draw(result)
    wrapped(draw, (margin, 20), title, width=width - 2 * margin, size=size + 10, bold=True)
    for index, (image, subtitle) in enumerate(zip(images, subtitles)):
        x = margin + index * (pane_width + gap)
        draw.text((x, header - size * 2), subtitle, font=font(size), fill=MUTED)
        result.paste(image.resize((pane_width, pane_height), Image.Resampling.LANCZOS), (x, header))
    top = header + pane_height + 24
    for index, (label, swatch) in enumerate(rows):
        row, column = divmod(index, columns)
        x = margin + round(column * column_width)
        y = top + sum(row_heights[:row])
        draw.rectangle((x, y + 4, x + 20, y + 24), fill=swatch, outline=MUTED)
        wrapped(draw, (x + 30, y), label, width=column_width - 45, size=size - 2)
    y = top + legend_height
    y = wrapped(draw, (margin, y), note, width=width - margin * 2, size=size - 2, fill=MUTED)
    draw.text((margin, y + 12), attribution, font=font(size - 2), fill=MUTED)
    return result


def plan_view(rgba, span, *, size=800):
    """North-up exact-palette view for location lookup and measured scale."""
    result = Image.fromarray(rgba, "RGBA").convert("RGB").resize((size, size), Image.Resampling.NEAREST)
    draw = ImageDraw.Draw(result)
    draw.rectangle((12, 12, 66, 74), fill=PAPER)
    draw.polygon([(39, 22), (30, 43), (48, 43)], fill=INK)
    draw.text((31, 47), "N", font=font(18, True), fill=INK)
    length = 1000 if span >= 4000 else 500 if span >= 1800 else 100
    pixels = round(length / span * size)
    draw.rectangle((12, size - 72, 45 + pixels, size - 12), fill=PAPER)
    draw.line((25, size - 31, 25 + pixels, size - 31), fill=INK, width=4)
    draw.text((25, size - 59), f"{length / 1000:g} km", font=font(18), fill=INK)
    return result


def srt_time(seconds):
    total = round(seconds * 1000)
    milliseconds = total % 1000
    seconds = total // 1000
    return f"{seconds // 3600:02}:{seconds // 60 % 60:02}:{seconds % 60:02},{milliseconds:03}"


def make_flyover(renderer, prepared, rgba, config, output, progress):
    """Camera motion explains spatial context; no simulated water flow."""
    settings = config["flyover"]
    if not settings["enabled"]:
        return []
    executable = shutil.which("ffmpeg")
    if not executable:
        raise RuntimeError("ffmpeg is required for the flyover; install it or disable flyover")
    fps = int(settings["fps"])
    count = round(float(settings["seconds"]) * fps)
    duration = count / fps
    size = [int(x) for x in settings["size"]]
    available = {entry["id"] for entry in renderer.metadata["layers"]
                 if entry["count_in_extent"] > 0}
    water_note = ("Mapped drainage and waterbodies provide surface-water context."
                  if {"drainage", "waterbodies"} <= available
                  else "Read the supplied context layers using the static report legend.")
    asset_note = ("Markers show recorded NREGA asset locations within this landscape."
                  if "interventions" in available
                  else "Use the companion north-up plan for scale and location lookup.")
    notes = [
        "Read the relief: ridges and valleys provide the landscape context.",
        water_note,
        asset_note,
        "The yellow outline identifies the selected micro-watershed.",
    ]
    srt = "\n\n".join(f"{i + 1}\n{srt_time(i * duration / 4)} --> {srt_time((i + 1) * duration / 4)}\n{text}"
                        for i, text in enumerate(notes)) + "\n"
    (output / "flyover.srt").write_text(srt)
    (output / "flyover_script.txt").write_text("\n".join(notes) + "\n")
    target = output / "flyover.mp4"
    temporary = output / "flyover.part.mp4"
    command = [executable, "-hide_banner", "-loglevel", "error", "-y", "-f", "rawvideo",
               "-pix_fmt", "rgb24", "-s", f"{size[0]}x{size[1]}", "-r", str(fps),
               "-i", "pipe:0", "-an", "-c:v", "libx264", "-preset", "medium", "-crf", "20",
               "-pix_fmt", "yuv420p", "-movflags", "+faststart", str(temporary)]
    frame_dir = output / "flyover_frames"
    frame_dir.mkdir()
    base = float(config["render"]["camera"]["azimuth_deg"])
    exaggeration = config["render"]["vertical_exaggeration"]
    # stderr stays on disk rather than an unconsumed pipe that can deadlock.
    with (output / "ffmpeg.log").open("wb") as log:
        process = subprocess.Popen(command, stdin=subprocess.PIPE, stderr=log)
        try:
            for index in range(count):
                t = index / max(count - 1, 1)
                smooth = t * t * (3 - 2 * t)
                azimuth = base + float(settings["azimuth_sweep_deg"]) * smooth
                image = renderer.render(prepared, rgba, size=size, azimuth=azimuth)
                draw = ImageDraw.Draw(image)
                draw.rectangle((0, 0, size[0], 61), fill=INK)
                draw.text((20, 12), config["title"], font=font(22, True), fill="white")
                draw.text((20, 38), f"Elevation in metres · vertical exaggeration {exaggeration:g}×",
                          font=font(15), fill="#c8dbd0")
                caption = notes[min(3, int(t * 4))]
                draw.rectangle((0, size[1] - 90, size[0], size[1]), fill=INK)
                wrapped(draw, (20, size[1] - 75), caption, width=size[0] - 40, size=22, fill="white")
                if index in {0, count // 2, count - 1}:
                    image.save(frame_dir / f"frame_{index:04}.png")
                process.stdin.write(image.tobytes())
                if index % max(1, fps * 2) == 0:
                    progress(f"Flyover frame {index + 1}/{count}")
            process.stdin.close()
            if process.wait(timeout=60) != 0:
                raise RuntimeError(f"ffmpeg failed; see {output / 'ffmpeg.log'}")
        except BaseException:
            process.kill()
            process.wait()
            temporary.unlink(missing_ok=True)
            raise
    temporary.replace(target)
    probe = subprocess.run(["ffprobe", "-v", "error", "-show_streams", "-show_format",
                            "-of", "json", str(target)], check=True, capture_output=True, text=True)
    info = json.loads(probe.stdout)
    stream = next(x for x in info["streams"] if x["codec_type"] == "video")
    if int(stream["nb_frames"]) != count or abs(float(info["format"]["duration"]) - duration) > .15:
        raise RuntimeError("Encoded flyover frame count or duration is incorrect")
    (output / "flyover_metadata.json").write_text(json.dumps(info, indent=2))
    return ["flyover.mp4", "flyover.srt", "flyover_script.txt", "flyover_metadata.json"]


def write_report(config, metadata, output, figures):
    escape = html.escape
    exaggeration = config["render"]["vertical_exaggeration"]
    counts = "".join(f"<tr><td>{escape(x['label'])}</td><td>{x['count_in_watershed']}</td></tr>"
                     for x in metadata["layers"])
    images = "\n".join(f'<figure><img src="{escape(name)}" alt="{escape(description)}">'
                       f'<figcaption>{escape(description)}</figcaption></figure>'
                       for name, description in figures)
    notes = [*config.get("notes", []),
             "Terrain lighting illustrates relief. Map colours follow the supplied source palette; lighting changes displayed RGB.",
             "Comparison panes share terrain, camera, grid, lighting, legend and the common valid-data mask.",
             "3D perspective does not provide a uniform map scale. Use the north-up plan for scale and location lookup.",
             f"Vertical exaggeration: {exaggeration:g}×. Display grid: {metadata['cell_size_m']:.1f} m; CRS: {metadata['crs']}.",
             "The animation moves the camera; it does not simulate runoff, flooding or intervention impact."]
    note_html = "".join(f"<li>{escape(note)}</li>" for note in notes)
    def readable_legend(rows):
        return '<ul class="legend">' + ''.join(
            f'<li><span class="swatch" style="background:{escape(swatch, quote=True)}" aria-hidden="true"></span>{escape(label)}</li>'
            for label, swatch in rows) + '</ul>'

    context_legend = readable_legend(legend_rows(config, metadata, context=True))
    land_legend = readable_legend(legend_rows(config, metadata, period=config["periods"][0]))
    source_html = "".join(f'<li>{escape(Path(x["path"]).name)} · SHA256 <code>{x["sha256"]}</code>'
                          + (f' · <a href="{escape(x["source_url"], quote=True)}">source</a>' if x.get("source_url") else "")
                          + "</li>" for x in metadata["sources"])
    video = ('<figure><video controls preload="metadata" poster="watershed_view.png">'
             '<source src="flyover.mp4" type="video/mp4"></video><figcaption>Watershed orientation flyover; '
             'captions are embedded. <a href="flyover.srt">SRT</a></figcaption></figure>'
             if config["flyover"]["enabled"] else "")
    fragment = f"""<section class="corestack-terrain-report">
<h1>{escape(config['title'])}</h1><p>{escape(config.get('attribution', 'CoRE Stack'))}</p>
{images}{video}<h2>Context legend</h2>{context_legend}<h2>Land-cover legend</h2>{land_legend}
<p>Water comparisons highlight the supplied seasonal-water classes; other valid land is neutral grey-green.</p>
<h2>Recorded features intersecting the watershed</h2>
<table><thead><tr><th>Layer</th><th>Features</th></tr></thead><tbody>{counts}</tbody></table>
<p>Counts are source features intersecting the selected watershed, not people, completed works or unique waterbodies.</p>
<h2>Reading these figures</h2><ul>{note_html}</ul>
<details><summary>Sources and reproducibility</summary><ul>{source_html}</ul>
<a href="manifest.json">Run manifest</a> · <a href="grid.json">Display-grid metadata</a></details></section>"""
    (output / "report_fragment.html").write_text(fragment)
    (output / "report.html").write_text(f"""<!doctype html><html lang="en"><meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1"><title>{escape(config['title'])}</title>
<style>body{{margin:0;background:#f7f6f0;color:#263e3b;font:17px/1.6 system-ui,sans-serif}}
main{{max-width:1120px;margin:auto;padding:32px 20px}}h1{{font-size:32px;line-height:1.2}}
figure{{margin:28px 0}}img,video{{display:block;width:100%;height:auto}}figcaption{{font-size:15px;color:#526864}}
table{{border-collapse:collapse;width:100%}}td,th{{padding:10px;text-align:left;border-bottom:1px solid #c6cdc4}}
.legend{{display:grid;grid-template-columns:repeat(auto-fit,minmax(240px,1fr));gap:10px 20px;list-style:none;padding:0}}
.legend li{{display:flex;align-items:baseline;gap:10px}}.swatch{{display:inline-block;width:18px;height:18px;flex:0 0 18px;border:1px solid #526864}}
code{{word-break:break-all}}a{{color:#006b70}}details{{margin:24px 0}}@media print{{video{{display:none}}main{{padding:0}}figure{{break-inside:avoid}}}}</style>
<main>{fragment}</main></html>""")

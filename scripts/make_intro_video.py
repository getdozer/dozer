#!/usr/bin/env python3
"""Build the Dozer introductory video.

Produces ``intro_video.mp4`` (1080p) from the Dozer screenshots in
``images/``. The video covers what Dozer is, its features, supported
sources/sinks, use cases, and a compact configuration demo.
"""
import os
from moviepy import *

ASSETS = "images"
OUT = "dozer_intro_video.mp4"
W, H = 1920, 1080
FPS = 30
FONT = "/usr/share/fonts/truetype/dejavu/DejaVuSans-Bold.ttf"


def px(v):
    return int(round(v))


# Brand colours (pulled from the Dozer palette used in the screenshots).
DOZER_BLUE = "#0066CC"
DOZER_INK = "#0E1117"
DOZER_SLATE = "#1F2A36"
DOZER_CLOUD = "#E8F0FB"
DOZER_GREEN = "#10B981"
DOZER_AMBER = "#F59E0B"
DOZER_ROSE = "#EF4444"


def hex2rgb(hexstr):
    h = hexstr.lstrip("#")
    return tuple(int(h[i:i + 2], 16) for i in (0, 2, 4))


def title_card(text, sub, dur):
    """A full-screen title card."""
    bg = ColorClip(size=(W, H), color=hex2rgb(DOZER_INK)).with_duration(dur)
    t = (TextClip(font=FONT, text=text, font_size=72, color="white",
                  method="label", stroke_color=hex2rgb(DOZER_BLUE),
                  stroke_width=2)
         .with_position((px(W * 0.5), px(H * 0.38))).with_duration(dur))
    s = (TextClip(font=FONT, text=sub, font_size=36, color=hex2rgb(DOZER_CLOUD),
                  method="label")
         .with_position((px(W * 0.5), px(H * 0.52))).with_duration(dur))
    return CompositeVideoClip([bg, t, s], size=(W, H))


def bullet_slide(title, items, dur):
    """A slide with a heading and a list of bullets."""
    bg = ColorClip(size=(W, H), color=hex2rgb(DOZER_INK)).with_duration(dur)
    h = (TextClip(font=FONT, text=title, font_size=52, color="white",
                  method="label", stroke_color=hex2rgb(DOZER_BLUE),
                  stroke_width=2)
         .with_position((px(W * 0.5), px(H * 0.14))).with_duration(dur))
    clips = [bg, h]
    y = px(H * 0.30)
    for it in items:
        chip = ColorClip(size=(26, 26), color=hex2rgb(DOZER_GREEN))\
            .with_position((px(W * 0.10), y)).with_duration(dur)
        line = (TextClip(font=FONT, text=it, font_size=36,
                         color=hex2rgb(DOZER_CLOUD), method="label",
                         size=(px(W * 0.72), None))
                .with_position((px(W * 0.16), y - 8)).with_duration(dur))
        clips += [chip, line]
        y += px(H * 0.105)
    return CompositeVideoClip(clips, size=(W, H))


def grid_slide(title, cells, dur):
    """A slide showing small image cells with captions."""
    bg = ColorClip(size=(W, H), color=hex2rgb(DOZER_INK)).with_duration(dur)
    h = (TextClip(font=FONT, text=title, font_size=52, color="white",
                  method="label", stroke_color=hex2rgb(DOZER_BLUE),
                  stroke_width=2)
         .with_position((px(W * 0.5), px(H * 0.08))).with_duration(dur))
    clips = [bg, h]
    cols = 2
    cw = px(W * 0.44)
    ch = px(H * 0.28)
    gapx = px(W * 0.07)
    gapy = px(H * 0.045)
    x0 = px(W * 0.07)
    y0 = px(H * 0.20)
    for i, (img_path, cap) in enumerate(cells):
        r = i // cols
        c = i % cols
        x = x0 + c * (cw + gapx)
        y = y0 + r * (ch + gapy)
        im = ImageClip(img_path)\
            .resized(height=int(ch * 0.82))\
            .with_position((x, y)).with_duration(dur)
        # thin border frame
        fr = ColorClip(size=(cw, ch), color=hex2rgb(DOZER_SLATE))\
            .with_position((x, y)).with_duration(dur)
        txt = (TextClip(font=FONT, text=cap, font_size=22,
                        color=hex2rgb(DOZER_CLOUD), method="label",
                        size=(cw, None))
               .with_position((x, y + int(ch * 0.86))).with_duration(dur))
        clips += [fr, im, txt]
    return CompositeVideoClip(clips, size=(W, H))


def demo_slide(title, steps, dur):
    """The compact Getting Started / config demo slide."""
    bg = ColorClip(size=(W, H), color=hex2rgb(DOZER_INK)).with_duration(dur)
    h = (TextClip(font=FONT, text=title, font_size=52, color="white",
                  method="label", stroke_color=hex2rgb(DOZER_BLUE),
                  stroke_width=2)
         .with_position((px(W * 0.5), px(H * 0.10))).with_duration(dur))
    # a code-looking panel
    panel = ColorClip(size=(int(W * 0.82), int(H * 0.62)),
                      color=hex2rgb(DOZER_SLATE))\
        .with_position((px(W * 0.5), px(H * 0.30))).with_duration(dur)
    clips = [bg, panel, h]
    y = px(H * 0.32)
    for i, step in enumerate(steps):
        num = ColorClip(size=(34, 34), color=hex2rgb(DOZER_AMBER))\
            .with_position((px(W * 0.115), y)).with_duration(dur)
        ntxt = (TextClip(font=FONT, text=str(i + 1), font_size=24,
                         color=hex2rgb(DOZER_INK), method="label")
                .with_position((px(W * 0.115), y + 2)).with_duration(dur))
        txt = (TextClip(font=FONT, text=step, font_size=30, color="white",
                        method="label", size=(int(W * 0.62), None))
               .with_position((px(W * 0.175), y - 6)).with_duration(dur))
        clips += [num, ntxt, txt]
        y += px(H * 0.135)
    return CompositeVideoClip(clips, size=(W, H))


def end_card(video_url, repo_url, dur):
    bg = ColorClip(size=(W, H), color=hex2rgb(DOZER_INK)).with_duration(dur)
    t = (TextClip(font=FONT, text="Start streaming your data with Dozer.",
                  font_size=56, color="white", method="label",
                  stroke_color=hex2rgb(DOZER_BLUE), stroke_width=2)
         .with_position((px(W * 0.5), px(H * 0.38))).with_duration(dur))
    v = (TextClip(font=FONT, text=video_url, font_size=34,
                  color=hex2rgb(DOZER_CLOUD), method="label")
         .with_position((px(W * 0.5), px(H * 0.52))).with_duration(dur))
    r = (TextClip(font=FONT, text=repo_url, font_size=30,
                  color=hex2rgb(DOZER_CLOUD), method="label")
         .with_position((px(W * 0.5), px(H * 0.62))).with_duration(dur))
    return CompositeVideoClip([bg, t, v, r], size=(W, H))


def main():
    clips = []

    # 0. Hook / title
    clips.append(title_card("Dozer", "Real-time data movement at your fingertips", 4.0))

    # 1. What is Dozer
    clips.append(bullet_slide("What is Dozer?", [
        "A real-time data movement tool powered by Change Data Capture (CDC).",
        "Streams data from sources to sinks \u2014 low latency, continuous.",
        "Native stateless transformations inline.",
        "Primarily used to move data into warehouses.",
    ], 7.0))

    # 2. Standout features
    clips.append(bullet_slide("Standout features", [
        "Magnitudes faster than Debezium + Kafka.",
        "Single configuration file \u2014 get running in minutes.",
        "Resuming / checkpointing on supported sources.",
        "Built for data APIs and LLM integrations.",
    ], 7.0))

    # 3. Supported sources / sinks (grid of repo images)
    clips.append(grid_slide("Supported sources & sinks", [
        (os.path.join(ASSETS, "supported_sources.png"),
         "Sources: Postgres, MySQL, Snowflake, Kafka, MongoDB, S3, GCS,\nOracle & Aerospike (Enterprise)"),
        (os.path.join(ASSETS, "tools.png"),
         "Sinks: Clickhouse, Postgres, MySQL, BigQuery\n(Oracle & Aerospike \u2014 Enterprise)"),
    ], 8.0))

    # 4. Live screenshots
    clips.append(grid_slide("Dozer in action", [
        (os.path.join(ASSETS, "dozer_live_screen1.png"),
         "Dozer live dashboard \u2014 connections & streams"),
        (os.path.join(ASSETS, "dozer_live_screen2.png"),
         "Dozer live dashboard \u2014 sinks & pipelines"),
    ], 8.0))

    # 5. Use cases
    clips.append(bullet_slide("Practical use cases", [
        "\u26a1 Speed up database queries \u2014 cache hot tables in real time.",
        "\ud83d\udcca Real-time data apps \u2014 React + PostgreSQL via Dozer.",
        "\ud83d\udcc8 Data warehousing \u2014 move data to Clickhouse / BigQuery.",
        "\ud83e\udde9 LLM-ready data \u2014 feed fresh context to AI apps.",
    ], 7.0))

    # 6. Compact Getting Started demo
    clips.append(demo_slide("Getting Started \u2014 one config file", [
        "define connections  (Postgres, MySQL, ...)",
        "list sources  (tables & columns to ingest)",
        "list sinks    (Clickhouse, Postgres, BigQuery, ...)",
        "run dozer  \u2014 CDC streams data continuously",
    ], 7.0))

    # 7. End card
    clips.append(end_card(
        "https://github.com/getdozer/dozer  (video coming to YouTube)",
        "https://github.com/getdozer/dozer",
        5.0))

    final = concatenate_videoclips(clips, method="compose")
    final.write_videofile(OUT, fps=FPS, codec="libx264",
                          audio=False, temp_audiofile=None,
                          preset="medium", threads=4,
                          ffmpeg_params=["-pix_fmt", "yuv420p",
                                         "-crf", "23"])
    print("WROTE", OUT)


if __name__ == "__main__":
    main()

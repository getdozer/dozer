# Dozer Intro Video

This directory holds the animated introductory video for Dozer.

## Video

- `dozer_intro_video.mp4` — 1920×1080, H.264, 30 fps, ~53 seconds.
- An animated overview of what Dozer does, the supported sources & sinks, and how to get started with a single config file.

## Regenerating

The video is generated with MoviePy:

```bash
python scripts/make_intro_video.py
```

Requires `moviepy` and `Pillow`. Re-run after any visual or content changes to `scripts/make_intro_video.py`.

## Links

- README Community Videos section: [`README.md`](README.md)
- Source script: [`scripts/make_intro_video.py`](scripts/make_intro_video.py)

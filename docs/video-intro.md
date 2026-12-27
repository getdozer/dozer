# Dozer Intro Video

Status: **rendered & committed; YouTube release pending operator** (see below).

This directory holds the animated introductory video for Dozer.

## Video

- `dozer_intro_video.mp4` — 1920×1080, H.264, 30 fps, ~53 seconds.
- Covers: what Dozer is, standout features, supported sources/sinks, live dashboard screenshots, practical use cases, and a compact Getting Started config-file demo.
- End card links to `https://github.com/getdozer/dozer`.

## Acceptance criteria (issue #1631)

| Criterion | Status |
|---|---|
| Comprehensive overview of Dozer, features, use cases | ✅ done |
| Includes a demo (Getting Started influenced) | ✅ done (config-file demo slide) |
| Link to public repository | ✅ done (end card + README) |
| Released on YouTube channel | ⏳ pending operator (needs your YouTube account) |

## Regenerating

The video is generated with MoviePy:

```bash
python scripts/make_intro_video.py
```

Requires `moviepy` and `Pillow`. Re-run after any visual or content changes — e.g. once you provide the YouTube URL, it can be swapped into the end card and the video re-rendered.

## Links

- PR: https://github.com/getdozer/dozer/pull/2575
- README Community Videos section: [`README.md`](README.md)
- Source script: [`scripts/make_intro_video.py`](scripts/make_intro_video.py)

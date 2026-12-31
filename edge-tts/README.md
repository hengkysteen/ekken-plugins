# Edge TTS Plugin for Ekken

Synthesize natural neural speech using Microsoft Edge Neural TTS directly inside Ekken workflows.

## Features
- 20 popular global neural voices + custom voice ShortName support
- Configurable speed (default `0.95`), pitch (`Hz`), and volume (`%`)
- Direct `.mp3` output or `.wav` (24kHz mono via `ffmpeg`)
- Optional word-level timing export (`<output>.words.json`) for subtitle generation

## Action
- **Synthesize Speech** (`synthesize`): Converts text (supports `{{variable}}` templates) into audio and returns `output_path`, `format`, `voice`, `speed`, `bytes`, `word_count`, and `timings_path`.

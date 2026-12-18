#!/usr/bin/env bash
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
font="${BANKSTREAM_DEMO_FONT:-/System/Library/Fonts/Supplemental/Arial.ttf}"
[[ -f "$font" ]] || { echo "Set BANKSTREAM_DEMO_FONT to a readable font file" >&2; exit 1; }
tmp="$(mktemp -d)"
trap 'rm -rf "$tmp"' EXIT
images=(overview architecture fraud stream model)
captions=(
  "01  Platform overview | Kafka, Spark and the curated lakehouse"
  "02  Architecture | Parallel analytics and live scoring paths"
  "03  Risk review | On-demand scoring of curated transactions"
  "04  Live stream | Kafka scores, flags and distribution drift"
  "05  Model lab | Chronological evaluation and tracked artifacts"
)
mkdir -p docs/videos
for i in "${!images[@]}"; do
  printf '%s' "${captions[$i]}" > "$tmp/caption.txt"
  ffmpeg -hide_banner -loglevel error -y -loop 1 -i "docs/images/demo/${images[$i]}.png" \
    -vf "scale=1280:880:force_original_aspect_ratio=decrease,pad=1280:960:(ow-iw)/2:0:color=0x0b1220,drawtext=fontfile='$font':textfile='$tmp/caption.txt':fontcolor=white:fontsize=23:x=35:y=910,format=yuv420p" \
    -t 7 -r 24 -c:v libx264 -preset fast -crf 22 -movflags +faststart "$tmp/$i.mp4"
  printf "file '%s/%s.mp4'\n" "$tmp" "$i" >> "$tmp/concat.txt"
done
ffmpeg -hide_banner -loglevel error -y -f concat -safe 0 -i "$tmp/concat.txt" -c copy -movflags +faststart docs/videos/bankstream-live-risk-demo.mp4
echo "Created docs/videos/bankstream-live-risk-demo.mp4"

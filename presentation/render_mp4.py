"""Render presentation/index.html to a 1080p MP4 (and optionally a README GIF, a poster PNG and QA stills).

Requirements: pip install playwright; Microsoft Edge (or Chrome with --channel chrome); ffmpeg/ffprobe on PATH.
Usage (from the repository root):
    python presentation/render_mp4.py [--gif] [--poster] [--stills 0.5,4,8,12,17.5] [--channel msedge]
"""

import argparse
import base64
import json
import subprocess
from pathlib import Path

from playwright.sync_api import sync_playwright

HERE = Path(__file__).resolve().parent
REPO = HERE.parent.name


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--channel", default="msedge")
    ap.add_argument("--gif", action="store_true", help="also write docs/assets/<repo>-preview.gif")
    ap.add_argument(
        "--poster",
        action="store_true",
        help="also write presentation/<repo>-poster.png (last frame)",
    )
    ap.add_argument("--stills", default="", help="comma-separated times to save as PNG stills only")
    ap.add_argument("--no-mp4", action="store_true")
    args = ap.parse_args()

    with sync_playwright() as p:
        browser = p.chromium.launch(channel=args.channel)
        page = browser.new_page(viewport={"width": 1920, "height": 1080})
        page.goto((HERE / "index.html").as_uri() + "?capture=1")
        page.wait_for_function("typeof window.renderFrame === 'function'")
        page.evaluate("document.fonts.ready")
        fps, duration = page.evaluate("[window.FPS, window.DURATION]")

        def frame(t: float) -> bytes:
            url = page.evaluate(
                "(t) => { window.renderFrame(t);"
                " return document.getElementById('stage').toDataURL('image/png'); }",
                t,
            )
            return base64.b64decode(url.split(",", 1)[1])

        for s in filter(None, args.stills.split(",")):
            (HERE / f"still_{s}.png").write_bytes(frame(float(s)))
        if args.poster:
            (HERE / f"{REPO}-poster.png").write_bytes(frame(duration))

        if not args.no_mp4:
            out = HERE / f"{REPO}.mp4"
            ff = subprocess.Popen(
                [
                    "ffmpeg",
                    "-y",
                    "-loglevel",
                    "error",
                    "-f",
                    "image2pipe",
                    "-framerate",
                    str(fps),
                    "-c:v",
                    "png",
                    "-i",
                    "-",
                    "-c:v",
                    "libx264",
                    "-preset",
                    "medium",
                    "-crf",
                    "18",
                    "-pix_fmt",
                    "yuv420p",
                    "-movflags",
                    "+faststart",
                    str(out),
                ],
                stdin=subprocess.PIPE,
            )
            n = round(fps * duration)
            for i in range(n):
                ff.stdin.write(frame(i / fps))
            ff.stdin.close()
            if ff.wait() != 0:
                raise SystemExit("ffmpeg failed")
            probe = json.loads(
                subprocess.check_output(
                    [
                        "ffprobe",
                        "-v",
                        "error",
                        "-select_streams",
                        "v:0",
                        "-show_entries",
                        "stream=codec_name,width,height,r_frame_rate,pix_fmt:format=duration",
                        "-of",
                        "json",
                        str(out),
                    ]
                )
            )
            st = probe["streams"][0]
            got = (st["codec_name"], st["width"], st["height"], st["r_frame_rate"], st["pix_fmt"])
            assert got == ("h264", 1920, 1080, f"{fps}/1", "yuv420p"), st
            secs = float(probe["format"]["duration"])
            print(
                f"OK {out.name}: {st['width']}x{st['height']} {st['r_frame_rate']} {st['pix_fmt']} {secs:.2f}s"
            )
            if args.gif:
                gif = HERE.parent / "docs" / "assets" / f"{REPO}-preview.gif"
                gif.parent.mkdir(parents=True, exist_ok=True)
                vf = (
                    "fps=12,scale=960:-1:flags=lanczos,split[a][b];"
                    "[a]palettegen=max_colors=128[p];[b][p]paletteuse=dither=bayer:bayer_scale=4"
                )
                subprocess.run(
                    ["ffmpeg", "-y", "-loglevel", "error", "-i", str(out), "-vf", vf, str(gif)],
                    check=True,
                )
                print(f"OK {gif.name}: {gif.stat().st_size / 1e6:.1f} MB")
        browser.close()


if __name__ == "__main__":
    main()

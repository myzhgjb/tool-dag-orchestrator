"""生成两张真实运行截图 (中文用微软雅黑渲染)."""
import os
import subprocess
import sys

from PIL import Image, ImageDraw, ImageFont

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
SHOT_DIR = os.path.join(ROOT, "screenshots")
os.makedirs(SHOT_DIR, exist_ok=True)
FONT_PATH = "C:/Windows/Fonts/msyh.ttc"


def font(size):
    return ImageFont.truetype(FONT_PATH, size)


def run(cmd):
    return subprocess.run(
        cmd, cwd=ROOT, stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT, text=True, encoding="utf-8", errors="replace",
    )


def make_canvas(title, lines, width=1050, line_h=29):
    height = 90 + line_h * len(lines) + 40
    img = Image.new("RGB", (width, height), (18, 20, 28))
    draw = ImageDraw.Draw(img)
    draw.rectangle([0, 0, width, 64], fill=(35, 42, 60))
    draw.text((24, 16), title, font=font(24), fill=(150, 200, 255))
    y = 84
    for line in lines:
        draw.text((28, y), line[:115], font=font(16), fill=(210, 220, 235))
        y += line_h
    return img


def shot_demo():
    r = run([sys.executable, os.path.join("src", "tool_dag.py")])
    img = make_canvas("tool-dag-orchestrator  ·  Demo 实跑输出", r.stdout.splitlines())
    img.save(os.path.join(SHOT_DIR, "01-demo.png"))
    print("saved 01-demo.png")


def shot_tests():
    r = run([sys.executable, "-m", "unittest", "discover", "-s", "tests"])
    tail = [(">>> " + l if ("OK" in l or "Ran " in l) else l)
            for l in r.stdout.splitlines()[-14:]]
    img = make_canvas("tool-dag-orchestrator  ·  unittest 验证", tail)
    img.save(os.path.join(SHOT_DIR, "02-tests.png"))
    print("saved 02-tests.png, rc:", r.returncode)
    if r.returncode != 0:
        print(r.stdout)
        raise SystemExit("tests failed")


if __name__ == "__main__":
    shot_demo()
    shot_tests()

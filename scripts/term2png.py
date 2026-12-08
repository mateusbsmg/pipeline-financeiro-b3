"""Renderiza a saida de um comando de terminal como imagem (print) PNG.
Uso: python term2png.py <saida.png> <titulo/comando> < texto_da_saida
"""
import sys
import textwrap
from PIL import Image, ImageDraw, ImageFont

out, cmd = sys.argv[1], sys.argv[2]
text = sys.stdin.buffer.read().decode("utf-8", errors="replace").replace("\t", "    ")
lines = []
for l in text.rstrip().splitlines():
    lines += textwrap.wrap(l, 118, subsequent_indent="    ", drop_whitespace=False) or [""]
if len(cmd) > 118:
    cmd = cmd[:115] + "..."
font = ImageFont.truetype("C:/Windows/Fonts/consola.ttf", 16)
lh = 21
w = max(1100, int(max([font.getlength(l) for l in lines + ["PS> " + cmd]]) + 40))
h = lh * (len(lines) + 3) + 40
img = Image.new("RGB", (w, h), (12, 12, 12))
d = ImageDraw.Draw(img)
d.rectangle([0, 0, w, 28], fill=(48, 48, 48))
d.text((12, 5), "Windows PowerShell - pipeline-financeiro-b3",
        font=ImageFont.truetype("C:/Windows/Fonts/consola.ttf", 14), fill=(220, 220, 220))
y = 40
d.text((16, y), "PS> " + cmd, font=font, fill=(97, 214, 214)); y += lh * 1.5
for l in lines:
    d.text((16, y), l, font=font, fill=(204, 204, 204)); y += lh
img.save(out)
print("ok", out)

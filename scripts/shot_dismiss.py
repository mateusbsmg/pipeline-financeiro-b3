"""Tira print de uma pagina da UI local do Prefect (:4200), fechando popups conhecidos antes.
Uso: python shot_dismiss.py <saida.png> <url> [espera_ms]
"""
import sys
from playwright.sync_api import sync_playwright

out, url = sys.argv[1], sys.argv[2]
wait = int(sys.argv[3]) if len(sys.argv) > 3 else 2500

with sync_playwright() as p:
    b = p.chromium.launch(channel="chrome")
    pg = b.new_page(viewport={"width": 1600, "height": 1000})
    pg.goto(url, timeout=90000)
    pg.wait_for_load_state("networkidle")
    pg.wait_for_timeout(wait)
    for texto in ["Skip", "Dismiss"]:
        try:
            pg.get_by_text(texto, exact=True).click(timeout=1500)
            pg.wait_for_timeout(400)
        except Exception:
            pass
    pg.screenshot(path=out)
    b.close()
print("ok", out)

import contextlib
import socket
import subprocess
import time
from pathlib import Path

import pytest

playwright = pytest.importorskip("playwright.sync_api")

REPO_ROOT = Path(__file__).resolve().parents[1]
WEB_DIR = REPO_ROOT / "web"


def _free_port():
    with contextlib.closing(socket.socket(socket.AF_INET, socket.SOCK_STREAM)) as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


@pytest.fixture(scope="module")
def web_server():
    port = _free_port()
    proc = subprocess.Popen(
        ["python", "-m", "http.server", str(port), "--bind", "127.0.0.1"],
        cwd=WEB_DIR,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    time.sleep(1)
    yield f"http://127.0.0.1:{port}"
    proc.terminate()
    proc.wait(timeout=5)


def test_desktop_navigation_and_breadcrumb(web_server):
    with playwright.sync_playwright() as p:
        browser = p.chromium.launch()
        page = browser.new_page(viewport={"width": 1366, "height": 900})
        page.goto(f"{web_server}/favoritos.html", wait_until="networkidle")
        page.wait_for_selector("header nav .nav-inner")
        assert page.locator(".nav-links a.active").first.inner_text().strip() in {"♡ Mis favoritos", "♥ Mis favoritos"}
        assert page.locator("nav.breadcrumb .breadcrumb-actual").count() == 1

        # quick internal links smoke: el header lleva las secciones de uso
        # frecuente (Buscar, Favoritos, Preparación, Capacítate, FAQ); las
        # páginas secundarias (Estadísticas, Calculadora, Panel B2B) viven en
        # el footer (inyectado en #site-footer). Verificamos cada link donde
        # realmente está, tolerando el slash inicial de las rutas.
        header_hrefs = page.eval_on_selector_all(
            "header a[href]", "els => els.map(e => e.getAttribute('href'))")
        assert any("faq.html" in h for h in header_hrefs)
        page.wait_for_selector("footer a[href]")
        footer_hrefs = page.eval_on_selector_all(
            "footer a[href]", "els => els.map(e => e.getAttribute('href'))")
        assert any("estadisticas.html" in h for h in footer_hrefs)
        browser.close()


def test_mobile_menu_smoke(web_server):
    with playwright.sync_playwright() as p:
        browser = p.chromium.launch()
        page = browser.new_page(viewport={"width": 390, "height": 844})
        page.goto(f"{web_server}/estadisticas.html", wait_until="networkidle")
        page.wait_for_selector("#hamburger-btn")
        page.click("#hamburger-btn")
        page.wait_for_selector("#nav-mobile-panel.visible")
        assert page.locator("#nav-mobile-panel a").count() >= 4
        browser.close()


def test_calculadora_renta_reajuste_y_tabla_historica(web_server):
    with playwright.sync_playwright() as p:
        browser = p.chromium.launch()
        page = browser.new_page(viewport={"width": 390, "height": 844})
        # No enviar analítica ni solicitar anuncios durante la prueba.
        page.route("**/*", lambda route: route.continue_() if route.request.url.startswith(web_server + "/") else route.abort())
        page.goto(f"{web_server}/calculadora-renta.html", wait_until="domcontentloaded")
        page.wait_for_selector("#calc-resultado .calc-card-valor")
        assert "Sin fecha de vigencia comprobada" in page.locator("#calc-resultado").inner_text()
        assert "2.691.694" in page.locator("#calc-resultado .calc-card-valor").first.inner_text()
        assert "633.142" in page.locator("#calc-resultado .calc-desglose").inner_text()
        page.locator("#calc-estamento").select_option("tecnico")
        assert "870.325" in page.locator("#calc-resultado .calc-card-valor").first.inner_text()
        assert "870.325" in page.locator("#calc-tabla-body").inner_text()
        monto = page.locator("#calc-monto")
        monto.fill("1000000")
        assert "1.023.000" in page.locator("#calc-proyeccion").inner_text()
        assert "1.048.575" in page.locator("#calc-proyeccion").inner_text()
        assert "proyección +2,5%" in page.locator("#calc-proyeccion").inner_text().casefold()
        assert "870.325" in page.locator("#calc-resultado .calc-card-valor").first.inner_text()
        monto.fill("-1")
        assert "monto entero válido" in page.locator("#calc-proyeccion").inner_text()
        monto.fill("1.5")
        assert "monto entero válido" in page.locator("#calc-proyeccion").inner_text()
        monto.fill("")
        assert not page.locator("#calc-proyeccion").inner_text().strip()
        browser.close()

"""Fixtures mínimas de los formatos públicos verificados el 30-12-2026."""
from datetime import date, datetime
from types import SimpleNamespace

import pytest

from scrapers import concursos_especificos as c
from scrapers.intake import intake_validate_offer

AHORA = datetime(2026, 12, 30, 9, tzinfo=c.CHILE)
SPA = "https://concursos.saludspa.cl/convocatoria/cp-salud-2026/"
ART = "https://1ta.cl/se-abren-concursos-publicos-para-relator-a-grado-10-y-asesor-a-en-ciencias-grado-10/"
PDF1 = "https://1ta.cl/wp-content/uploads/2026/12/Bases-Concurso-Relatora-G-10-11-12-2026.pdf"
PDF2 = "https://1ta.cl/wp-content/uploads/2026/12/Bases-Concurso-Asesora-Ciencias-G-10-11-12-2026.pdf"
CUNCO = "https://www.municunco.cl/noticias/municipalidad-de-cunco-abre-concurso-publico-para-cinco-cargos-del-programa-red-local-de-apoyos-y-cuidados/"

SPA_LIST = '<main><a href="/convocatoria/cp-salud-2026/">Convocatoria</a><a href="/convocatoria/cp-salud-2026/archivo/bases/">Bases</a><a href="https://externo.invalid/convocatoria/falsa/">Otro</a></main>'


def ficha(codigo, nombre, establecimiento, n):
    return f"""<a class="cargo-item" href="/convocatoria/cp-salud-2026/cargo/{codigo}/">
        <div class="codigo">{codigo} · Categoría A</div><h3>{nombre}</h3>
        <div class="datos">{establecimiento} · 44 h · {n} cargos</div></a>"""


SPA_HTML = """
<main><div class="encabezado-pagina"><span class="insignia abierta">Postulación abierta</span>
<h1>Concurso Público de Antecedentes 2026 — Cargos titulares con contrato indefinido</h1></div>
<div class="tarjeta"><h3>Plazo de postulación</h3><p>Desde el <b>02-12-2026 10:02</b><br>hasta el <b>04-01-2027 23:59</b></p></div>
<div class="tarjeta tarjeta-bases"><a href="/convocatoria/cp-salud-2026/archivo/bases/">Ver bases (PDF)</a></div>
""" + ficha("CSF-A-01", "Médico Cirujano", "CESFAM San Pedro de Atacama", 2) + ficha(
    "SUR-A-01", "Médico Cirujano", "SUR", 1) + ficha(
    "CSF-A-01", "Médico Cirujano", "CESFAM San Pedro de Atacama", 2) + "</main>"


def test_sanpedro_descubre_y_deduplica_por_codigo_no_vacantes():
    assert c.enlaces_sanpedro(SPA_LIST) == [SPA]
    ofertas = c.parse_sanpedro(SPA_HTML, SPA, AHORA)
    assert len(ofertas) == 2
    assert sum(o["numero_vacantes"] for o in ofertas) == 3
    assert len({o["cargo"] for o in ofertas}) == 2  # llave dedup difusa
    assert len({o["id_externo"] for o in ofertas}) == 2
    assert all(o["fecha_cierre"] == date(2027, 1, 4) and o["horas_semanales"] == 44
               and o["tipo_cargo"] is None for o in ofertas)
    assert all("Cargos titulares con contrato indefinido" in o["descripcion"] for o in ofertas)
    assert all(o["url_bases"] == SPA + "archivo/bases/" for o in ofertas)
    assert c.parse_sanpedro(SPA_HTML.replace("insignia abierta", "insignia cerrada"), SPA, AHORA) == []
    assert c.parse_sanpedro(SPA_HTML, SPA, datetime(2027, 1, 5, tzinfo=c.CHILE)) == []
    assert c.parse_sanpedro(SPA_HTML.replace("04-01-2027 23:59", "sin fecha"), SPA, AHORA) == []


@pytest.mark.parametrize("titulo", ["RELATOR/A ABOGADO/A GRADO N° 10",
                                    "PROFESIONAL ASESOR/A EN CIENCIAS\nGRADO N° 10"])
def test_tribunal_pdf_titulo_cierre_con_anio_partido_y_distinta_etapa(titulo):
    texto = f"""CONCURSO PÚBLICO
{titulo}
I. DESCRIPCIÓN DEL CARGO
Dependencias del Primer Tribunal Ambiental en
Lugar de desempeño : Antofagasta, con posibilidades de modalidad
híbrida (trabajo presencial y remoto).
Vacantes : 1
Régimen jurídico : Código del Trabajo.
Renta bruta aproximada de $ 4.958.473.-
42 horas semanales
Las postulaciones se recibirán hasta las 23:59 horas del 31 de diciembre de
2026.
Entrevistas hasta el 8 de enero de 2027.
"""
    publicada = datetime(2026, 12, 16, 8, tzinfo=c.CHILE)
    o = c.parse_tribunal(texto, PDF1, publicada, AHORA)
    assert o["fecha_cierre"] == date(2026, 12, 31)
    assert o["sector"] == "Judicial" and o["region"] == "Antofagasta"
    assert o["numero_vacantes"] == 1 and o["renta_bruta_min"] == 4958473
    assert o["tipo_cargo"] == "codigo_trabajo" and o["horas_semanales"] == 42
    assert c.parse_tribunal(texto, PDF1, publicada, datetime(2027, 1, 1, tzinfo=c.CHILE)) is None
    assert c.parse_tribunal(texto.replace("Las postulaciones se recibirán", "Las entrevistas serán"), PDF1, publicada, AHORA) is None
    assert c.parse_tribunal(texto.replace("Antofagasta", "Santiago"), PDF1, publicada, AHORA) is None


def test_tribunal_lista_bases_no_anexos_ni_resultados():
    posts = [{"title": {"rendered": "Se abren concursos públicos para relator/a y asesor/a"}, "link": ART,
              "date": "2026-12-16T08:00:00"},
             {"title": {"rendered": "Resultados de concursos públicos"}, "link": ART, "date": "2026-12-16T08:00:00"}]
    assert len(list(c.listado_tribunal(posts))) == 1
    html = f'<a href="{PDF1}">Bases Concurso Relator(a) G-10</a><a href="{PDF2}">Bases Concurso Asesor(a)</a><a href="{PDF2}">Descargar</a><a href="https://1ta.cl/wp-content/uploads/2026/12/Anexo.pdf">Anexo</a>'
    assert c.bases_tribunal(html, ART) == [PDF1, PDF2]


CUNCO_LIST = f"""<a href="{CUNCO}"><div class="noticias-bloque-in"><h3>Municipalidad de Cunco abre concurso público para cinco cargos</h3></div></a>
<a href="/noticias/subvenciones"><div class="noticias-bloque-in"><h3>Concurso público de subvenciones</h3></div></a>"""
CUNCO_HTML = """<section class="the_post"><div class="contenido">
<h2>Municipalidad de Cunco abre concurso público para cinco cargos del Programa Red Local de Apoyos y Cuidados</h2>
<h3>Cargos disponibles</h3><p>El concurso contempla cinco vacantes, con una jornada de 44 horas semanales y contratación bajo modalidad de honorarios.</p>
<ul><li><strong>Encargado/a de la Red Local de Apoyos y Cuidados:</strong> 1 vacante.</li>
<li><strong>Gestor/a Comunitario/a:</strong> 1 vacante.</li>
<li><strong>Coordinador/a de Servicios Especializados (SSEE):</strong> 1 vacante.</li>
<li><strong>Kinesiólogo/a:</strong> 1 vacante.</li>
<li><strong>Terapeuta Ocupacional:</strong> 1 vacante.</li></ul>
<h3>Plazos y lugar de postulación</h3><p>La convocatoria comienza el <strong>28 de diciembre de 2026</strong> y el plazo para presentar antecedentes finalizará el <strong>4 de enero de 2027, a las 13:30 horas</strong>.</p>
<h3>Bases del concurso</h3><p><a href="/wp-content/uploads/2026/12/decreto.pdf">DECRETO QUE AUTORIZA</a></p>
<p><a href="/wp-content/uploads/2026/12/doc04401420261228140816.pdf">doc04401420261228140816</a></p>
</div></section>"""


def test_cunco_perfiles_fecha_hora_y_entran_intake():
    assert c.enlaces_cunco(CUNCO_LIST) == [CUNCO]
    ofertas = c.parse_cunco(CUNCO_HTML, CUNCO, AHORA)
    assert len(ofertas) == 5
    assert len({o["url_original"] for o in ofertas}) == 5
    assert all(o["url_original"].startswith(CUNCO + "#:~:text=") for o in ofertas)
    assert all(o["numero_vacantes"] == 1 and o["horas_semanales"] == 44 and o["tipo_cargo"] == "honorarios" for o in ofertas)
    assert all(o["fecha_cierre"] == date(2027, 1, 4) for o in ofertas)
    assert all(o["url_bases"].endswith("doc04401420261228140816.pdf") for o in ofertas)
    assert all(not intake_validate_offer(dict(o, url_oferta=o["url_original"]), today=AHORA.date()).discard for o in ofertas)
    assert c.parse_cunco(CUNCO_HTML, CUNCO, datetime(2027, 1, 4, 13, 31, tzinfo=c.CHILE)) == []
    assert c.parse_cunco(CUNCO_HTML.replace("finalizará el", "evaluación el"), CUNCO, AHORA) == []


def test_ejecutar_dry_run_solo_ids_y_sin_persistir(monkeypatch):
    llamadas = []
    urls = {c.FUENTES[312][-1]: SPA_LIST, SPA: SPA_HTML}

    def get(session, url):
        llamadas.append(url)
        return SimpleNamespace(text=urls[url])

    monkeypatch.setattr(c, "_get", get)
    stats = c.ejecutar(dry_run=True, ids={312, 999}, delay=0, ahora=AHORA)
    assert llamadas == [c.FUENTES[312][-1], SPA]
    assert stats == dict(encontradas=2, nuevas=0, actualizadas=0, cerradas=0, errores=0)


def test_detalle_caido_no_invalida_oferta_valida(monkeypatch):
    import requests
    href = "/convocatoria/otra/"
    html = SPA_LIST.replace("</main>", f'<a href="{href}">Otra</a></main>')

    def get(session, url):
        if url == c.FUENTES[312][-1]:
            return SimpleNamespace(text=html)
        if url == SPA:
            return SimpleNamespace(text=SPA_HTML)
        raise requests.HTTPError("503")

    monkeypatch.setattr(c, "_get", get)
    stats = c.ejecutar(dry_run=True, ids={312}, delay=0, ahora=AHORA)
    assert stats["encontradas"] == 2 and stats["errores"] == 1 and stats["cerradas"] == 0


class RespuestaHTTP:
    def __init__(self, status=200, *, location=None, longitud=None, partes=()):
        self.status_code = status
        self.headers = {}
        if location:
            self.headers["Location"] = location
        if longitud is not None:
            self.headers["Content-Length"] = str(longitud)
        self.partes = partes
        self.encoding = "utf-8"

    def __enter__(self):
        return self

    def __exit__(self, *args):
        return False

    def raise_for_status(self):
        if self.status_code >= 400:
            import requests
            raise requests.HTTPError("HTTP error")

    def iter_content(self, chunk_size):
        yield from self.partes


class SesionHTTP:
    def __init__(self, respuestas):
        self.respuestas = iter(respuestas)
        self.llamadas = []

    def get(self, url, **kwargs):
        assert kwargs["allow_redirects"] is False
        assert kwargs["stream"] is True
        self.llamadas.append(url)
        return next(self.respuestas)


@pytest.mark.parametrize("destino", [
    "https://169.254.169.254/metadata",
    "http://1ta.cl/otra/",
    "https://1ta.cl:8443/otra/",
    "https://1ta.cl@privado.invalid/otra/",
    "https://usuario@1ta.cl/otra/",
    "https://www.municunco.cl/noticias/",
    "https://1ta.cl.evil.invalid/otra/",
    "//127.0.0.1/privado",
])
def test_redirect_inseguro_no_emite_segundo_get(destino):
    s = SesionHTTP([RespuestaHTTP(302, location=destino)])
    with pytest.raises(ValueError, match="URL no permitida"):
        c._get(s, PDF1)
    assert s.llamadas == [PDF1]


def test_redirect_alias_oficial_y_relativo():
    s = SesionHTTP([
        RespuestaHTTP(301, location="https://www.1ta.cl/bases/"),
        RespuestaHTTP(302, location="/destino/"),
        RespuestaHTTP(partes=[b'{"ok":true}']),
    ])
    r = c._get(s, PDF1)
    assert r.json() == {"ok": True}
    assert s.llamadas == [PDF1, "https://www.1ta.cl/bases/", "https://www.1ta.cl/destino/"]


def test_redirect_exceso_y_url_inicial_no_permitida():
    s = SesionHTTP([RespuestaHTTP(302, location="/otra/")] * (c.MAX_REDIRECTS + 1))
    with pytest.raises(ValueError, match="Demasiadas redirecciones"):
        c._get(s, PDF1)
    assert len(s.llamadas) == c.MAX_REDIRECTS + 1
    otro = SesionHTTP([])
    with pytest.raises(ValueError):
        c._get(otro, "https://127.0.0.1/")
    assert not otro.llamadas


def test_respuesta_limitada_por_anuncio_y_bytes(monkeypatch):
    monkeypatch.setattr(c, "MAX_RESPONSE_BYTES", 5)
    for r in (RespuestaHTTP(longitud=6), RespuestaHTTP(partes=[b"123", b"456"])):
        with pytest.raises(ValueError, match="tamaño máximo"):
            c._get(SesionHTTP([r]), PDF1)
    assert c._get(SesionHTTP([RespuestaHTTP(partes=[b"12345"])]), PDF1).text == "12345"


def test_tribunal_email_explicito_no_contacto_consultas():
    texto = """CONCURSO PÚBLICO
RELATOR/A ABOGADO/A GRADO N° 10
I. DESCRIPCIÓN DEL CARGO
Dependencias del Primer Tribunal Ambiental en Antofagasta.
Consultas: consultas@1ta.cl
Los/as postulantes deberán enviar los antecedentes de su postulación que se
indican más abajo a la casilla rrhh@1ta.cl (en un archivo PDF).
Las postulaciones se recibirán hasta las 23:59 horas del 31 de diciembre de 2026.
"""
    fecha = datetime(2026, 12, 16, 8, tzinfo=c.CHILE)
    assert c.parse_tribunal(texto, PDF1, fecha, AHORA)["email_postulacion"] == "rrhh@1ta.cl"
    assert c.parse_tribunal(texto.replace("enviar los antecedentes", "consultar requisitos"),
                           PDF1, fecha, AHORA)["email_postulacion"] is None


def test_sanpedro_area_se_clasifica_por_cargo_no_establecimiento():
    html = SPA_HTML.replace("</main>", 
        ficha("DSM-E-01", "Encargado/a de Finanzas", "Departamento de Salud Municipal", 1) +
        ficha("DSM-E-02", "Encargado/a de Adquisiciones", "Departamento de Salud Municipal", 1) +
        ficha("CSF-F-01", "Chofer", "CESFAM San Pedro de Atacama", 1) + "</main>")
    ofertas = c.parse_sanpedro(html, SPA, AHORA)
    areas = {o["cargo"].split(" — ")[0]: o["area_profesional"] for o in ofertas}
    assert areas["Encargado/a de Finanzas"] == "Finanzas"
    assert areas["Encargado/a de Adquisiciones"] == "Administración"
    assert areas["Chofer"] == "Servicios Generales"
    assert areas["Médico Cirujano"] == "Salud"

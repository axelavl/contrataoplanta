"""Regresiones de calidad municipal (auditoría 29-12-2026, sin red ni BD).

Los textos mínimos reproducen los formatos de las bases oficiales verificadas:
Viña (Piloto/Patrullero), Los Ángeles (Auxiliar y TNS), Valdivia (OLN y DESAM).
"""
from datetime import date
import re

import pytest
from scrapers import municipios as M
from scrapers import municipios_pdf as P


CASOS = [
    (
        "NOMBRE EL CARGO\nPiloto de dron\nPERFIL DEL CARGO\n"
        "POSTULACIÓN\nEnviar toda la documentación al correo electrónico "
        "empleos@ejemplo.cl hasta el\n25 de noviembre de 2026.",
        "Piloto de dron", date(2026, 11, 25), None,
    ),
    (
        "NOMBRE EL CARGO\nPatrullero(a) / Inspector(a) Municipal\n"
        "Enviar toda la documentación al correo electrónico empleos@ejemplo.cl "
        "hasta el 25 de\nnoviembre de 2026.",
        "Patrullero(a) / Inspector(a) Municipal", date(2026, 11, 25), None,
    ),
    (
        "Se requiere 01 Auxiliar Paramédico,\n44 Hrs Plazo Fijo,\nDiciembre 2026.\n"
        "Fecha de termino de recepción de antecedentes: Miércoles 09 de Diciembre, 23:59 hrs.",
        "Auxiliar Paramédico", date(2026, 12, 9), 1,
    ),
    (
        "BASES SELECCIÓN DE ANTECEDENTES 01 CARGO\nTÉCNICO NIVEL SUPERIOR, CESFAM ENTRE RÍOS\n"
        "La vigencia de esta hasta el 31 de diciembre del 2027.\n"
        "Fecha de Publicación. 03-12-2026 -\n"
        "Fecha Cierre de Recepción de Antecedentes. - 10-12-2026\nHasta las 23:59 Hrs.",
        "TÉCNICO NIVEL SUPERIOR, CESFAM ENTRE RÍOS", date(2026, 12, 10), 1,
    ),
    (
        "1. Cargo vacante:\n2 Gestor(a) de Caso:\nJornada Completa (44 hrs)\n"
        "Modalidad de contratación a Honorarios\nSueldo bruto $ 1.520.000.-\n"
        "Recepción de Antecedentes 28 de diciembre 2026 al 06 de enero\n2027\n"
        "Revisión Curricular 07 al 08 de enero de 2027",
        "Gestor(a) de Caso", date(2027, 1, 6), 2,
    ),
    (
        "BASES ADMINISTRATIVAS DEL CONCURSO PÚBLICO DE ANTECEDENTES PARA\n"
        "PROVEER EL CARGO DE DIRECTOR(A) DEL DEPARTAMENTO DE SALUD\nMUNICIPAL DE VALDIVIA\n"
        "La recepción se extenderá desde el 4 de enero hasta las 14:00 horas del 5 febrero de\n2027.\n"
        "04/01/2027 al 05/02/2027 (cierre a las\nRecepción de postulaciones\n14:00 horas)",
        "DIRECTOR(A) DEL DEPARTAMENTO DE SALUD MUNICIPAL DE VALDIVIA", date(2027, 2, 5), None,
    ),
]


@pytest.mark.parametrize("texto,cargo,cierre,vacantes", CASOS)
def test_bases_formatos_reales(texto, cargo, cierre, vacantes):
    assert P.extraer_fechas(texto)["fecha_cierre"] == cierre
    resultado = P.extraer_cargo(texto)
    assert resultado["cargo"] == cargo
    assert resultado.get("numero_vacantes") == vacantes


def test_fechas_distingue_inicio_y_publicacion():
    assert P.extraer_fechas(CASOS[4][0])["fecha_inicio"] == date(2026, 12, 28)
    assert P.extraer_fechas(CASOS[5][0])["fecha_inicio"] == date(2027, 1, 4)
    assert P.extraer_fechas(CASOS[3][0])["fecha_publicacion"] == date(2026, 12, 3)
    assert "fecha_publicacion" not in P.extraer_fechas(CASOS[4][0])


def test_fecha_no_inventa_anio_ni_confunde_otras_etapas():
    assert not P.extraer_fechas("Fecha de cierre de recepción de antecedentes: 9 de diciembre.")
    assert not P.extraer_fechas("Contrato vigente hasta el 31 de diciembre de 2027.\n"
                                 "Entrevistas 10 de enero de 2027.")
    assert not P.extraer_fechas("Fecha de cierre de recepción de antecedentes: 31/02/2027")
    assert not P.extraer_fechas("Fecha Cierre de Recepción de Antecedentes. 10-12-2026\n"
                                 "Fecha Cierre de Recepción de Antecedentes. 11-12-2026")


class Respuesta:
    status_code = 200

    def __init__(self, html="", contenido=b"%PDF-fake"):
        self.text = html
        self.content = contenido


class Sesion:
    def __init__(self, resp):
        self.resp = resp
        self.urls = []

    def get(self, url, **kwargs):
        self.urls.append(url)
        return self.resp


def _fuente(clave):
    return next(f for f in M.FUENTES if f["clave"] == clave)


def test_pdf_links_prioriza_nombre_bases_y_datos(monkeypatch):
    monkeypatch.setattr(M, "_pdf_texto", lambda _: CASOS[4][0])
    f = _fuente("valdivia")
    sesion = Sesion(Respuesta())
    items = M.extraer_pdf_links("<a href='/uploads/Concurso-GC-OLN-Dic-26.pdf'>Bases</a>", f,
                                sesion, delay=0)
    assert len(items) == 1
    oferta = M.construir_oferta(items[0], f)
    assert oferta["cargo"] == "Gestor(a) de Caso"
    assert oferta["fecha_cierre"] == date(2027, 1, 6)
    assert oferta["numero_vacantes"] == 2
    assert "$ 1.520.000" in oferta["renta_texto"]
    assert oferta["fecha_publicacion"] is None
    assert "Inicio de postulaciones: 2026-12-28" in oferta["descripcion"]


def test_pdf_expirado_no_ingresa_al_lote_vigente(monkeypatch):
    class Fecha(date):
        @classmethod
        def today(cls):
            return cls(2026, 12, 29)

    monkeypatch.setattr(M, "date", Fecha)
    monkeypatch.setattr(M, "_pdf_texto", lambda _: CASOS[0][0])
    f = _fuente("vina")
    sesion = Sesion(Respuesta())
    items = M.extraer_pdf_links("<a href='/uploads/Oferta-Piloto.pdf'>Bases</a>", f, sesion, 0)
    assert M._filtrar_items(items, f, sesion, 0, False) == []
    # Un dry-run --incluir-cerrados permite verificar y exportar la evidencia.
    assert M._filtrar_items(items, f, sesion, 0, True)[0]["fecha_cierre"] == date(2026, 11, 25)


def test_pdf_sin_texto_no_inventa_plazo(monkeypatch):
    monkeypatch.setattr(M, "_pdf_texto", lambda _: "")
    f = _fuente("valdivia")
    sesion = Sesion(Respuesta())
    items = M.extraer_pdf_links("<a href='/uploads/Bases-Analista.pdf'>Bases</a>", f, sesion, 0)
    assert len(items) == 1
    assert M.construir_oferta(items[0], f)["fecha_cierre"] is None


def test_enlace_twitter_home_y_query_no_son_detalle():
    # Este test aísla la validación de URLs; la lectura obligatoria de PDFs
    # de Renca tiene una batería propia en test_municipios_renca.py.
    f = dict(_fuente("renca"), pdf_con_texto=False, pdf_fechas_renca=False)
    sesion = Sesion(Respuesta("<main><h1>Analista</h1></main>"))
    html = (
        '<a href="https://twitter.com/home?status=https%3A//renca.cl/proceso-de-seleccion-falso/">X</a>'
        '<a href="https://externo.cl/?u=https://renca.cl/proceso-de-seleccion-falso/">Compartir</a>'
        '<a href="/proceso-de-seleccion-analista/">Analista</a>'
    )
    assert [i["cargo"] for i in M.extraer_enlaces_detalle(html, f, sesion, 0)] == ["Analista"]
    assert sesion.urls == ["https://renca.cl/proceso-de-seleccion-analista/"]


def test_villa_alemana_h1_y_empleador_explicito():
    f = _fuente("villalemana")
    detalle = "<h2>Comunidad Villa Alemana</h2><main><h1>Profesional social</h1>" \
              "<p>Empleador: Municipalidad de Villa Alemana</p></main>"
    html = '<a href="/ofertas-de-empleos/profesional-social/">Postula</a>'
    assert [i["cargo"] for i in M.extraer_enlaces_detalle(html, f, Sesion(Respuesta(detalle)), 0)] == [
        "Profesional social"
    ]


def test_villa_alemana_omil_privada_no_se_atribuye_al_municipio():
    f = _fuente("villalemana")
    detalle = "<h2>Comunidad Villa Alemana</h2><main><h1>EJECUTIVO VENDEDOR AUTOMOTRIZ</h1>" \
              "<p>OMIL Villa Alemana · Empresa privada</p></main>"
    html = '<a href="/ofertas-de-empleos/ejecutivo-vendedor-automotriz/">Postula</a>'
    assert M.extraer_enlaces_detalle(html, f, Sesion(Respuesta(detalle)), 0) == []


def _pdf_minimo():
    # PDF válido de una página digital, sin dependencia adicional.
    contenido = b"BT /F1 12 Tf 10 100 Td (Recepcion de antecedentes y texto auxiliar de prueba suficientemente extenso) Tj ET"
    objetos = [
        b"<< /Type /Catalog /Pages 2 0 R >>",
        b"<< /Type /Pages /Kids [3 0 R] /Count 1 >>",
        b"<< /Type /Page /Parent 2 0 R /MediaBox [0 0 612 792] /Resources << /Font << /F1 4 0 R >> >> /Contents 5 0 R >>",
        b"<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica >>",
        b"<< /Length " + str(len(contenido)).encode() + b" >>\nstream\n" + contenido + b"\nendstream",
    ]
    # El lector exige 80 caracteres alfanuméricos. Replicar la línea en el
    # stream de prueba con suficiente texto (contenido de fixture sintético).
    contenido = contenido.replace(b" ET", b" 0 -20 Td (Segunda linea para comprobar la capa de texto real sin depender de pypdf) Tj ET")
    objetos[-1] = b"<< /Length " + str(len(contenido)).encode() + b" >>\nstream\n" + contenido + b"\nendstream"
    data = bytearray(b"%PDF-1.4\n")
    offsets = [0]
    for i, obj in enumerate(objetos, 1):
        offsets.append(len(data))
        data.extend(f"{i} 0 obj\n".encode() + obj + b"\nendobj\n")
    inicio = len(data)
    data.extend(f"xref\n0 {len(offsets)}\n0000000000 65535 f \n".encode())
    for off in offsets[1:]:
        data.extend(f"{off:010} 00000 n \n".encode())
    data.extend(f"trailer\n<< /Size {len(offsets)} /Root 1 0 R >>\nstartxref\n{inicio}\n%%EOF\n".encode())
    return bytes(data)


def test_lector_pdfplumber_funciona_sin_pypdf(monkeypatch):
    from scrapers import bases_pdf
    monkeypatch.setattr(bases_pdf, "PdfReader", None)
    assert "Recepcion de antecedentes" in M._pdf_texto(_pdf_minimo())
    assert M._pdf_texto(b"contenido no PDF") == ""

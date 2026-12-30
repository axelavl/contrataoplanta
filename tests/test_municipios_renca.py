"""Regresiones de las bases oficiales de Renca: solo fixtures, sin red/BD."""
from datetime import date

import pytest

from scrapers import municipios as M
from scrapers import municipios_pdf as P


# Formatos de las diez bases de la auditoría 29/12/2026.
# Se preservan saltos de línea de la extracción PDF y los plazos, no datos
# innecesarios de los documentos completos.
CASOS = [
    (42079, "22 al 31 de DICIEMBRE de\nDifusión y Plazo de Postulación\n2026", date(2026, 12, 22), date(2026, 12, 31), date(2026, 12, 31)),
    (42080, "Difusión y Plazo de Postulación 21 al 27 de diciembre 2026", date(2026, 12, 21), date(2026, 12, 27), date(2026, 12, 24)),
    (42081, "Difusión y Plazo de Postulación 18 al 31 de Diciembre de 2026", date(2026, 12, 18), date(2026, 12, 31), date(2026, 12, 31)),
    (42082, "Difusión y Plazo de Postulación 17 de diciembre al 23 de diciembre 2026", date(2026, 12, 17), date(2026, 12, 23), date(2026, 12, 23)),
    (42083, "Difusión y Plazo de la Postulación 17 de diciembre 2026 al 23 diciembre 2026", date(2026, 12, 17), date(2026, 12, 23), date(2026, 12, 23)),
    (42084, "Difusión y Plazo de Postulación 17-12-2026 al 22-12-2026", date(2026, 12, 17), date(2026, 12, 22), date(2026, 12, 22)),
    (42085, "Difusión y Plazo de Postulación Desde el 2 al 7 de diciembre de 2026", date(2026, 12, 2), date(2026, 12, 7), date(2026, 12, 7)),
    (42086, "Difusión y Plazo de Postulación 12 al 17 de noviembre 2026", date(2026, 11, 12), date(2026, 11, 17), date(2026, 11, 17)),
    (42087, "DEL 11 AL 17 NOVIEMBRE\nDifusión y Plazo de Postulación\n2026", date(2026, 11, 11), date(2026, 11, 17), date(2026, 11, 17)),
    (42088, "Difusión y Plazo de Postulación 29 de octubre al 6 de noviembre 2026", date(2026, 10, 29), date(2026, 11, 6), date(2026, 11, 6)),
]


def _bases(fila, inicio, correo, oficina, *, bne=False):
    correo_str, oficina_str = correo.strftime("%d-%m-%Y"), oficina.strftime("%d-%m-%Y")
    inicio_str = inicio.strftime("%d-%m-%Y")
    deuda_correo = f" Debe además postular por BNE desde el {inicio_str} hasta el {correo_str}." if bne else ""
    deuda_oficina = f" Debe además postular por BNE desde el {inicio_str} hasta el {oficina_str}." if bne else ""
    return (
        "Fase Fechas\nPostulación\n" + fila + "\nSelección\n"
        "Proceso de Evaluación y Selección del Postulante 04 al 08 de Enero de 2027\n"
        "Finalización\nFinalización del Proceso 15 de Enero de 2027\n"
        "Mecanismo de Postulación\n"
        "1.- Los postulantes pueden presentar sus antecedentes digitalizados al correo\n"
        f"empleos@ejemplo.cl hasta las 20:00 horas del {correo_str}." + deuda_correo + "\n"
        "2.- Hacerlos llegar a la oficina de partes de la municipalidad hasta las\n"
        f"11:horas, {oficina_str}." + deuda_oficina + "\n"
        "Los/as postulantes deben presentar los siguientes antecedentes:\n"
        "Documentos de postulación.\n"
    )


@pytest.mark.parametrize("id_,fila,inicio,cierre,oficina", CASOS)
def test_renca_fechas_de_calendario_y_canales(id_, fila, inicio, cierre, oficina):
    t = _bases(fila, inicio, cierre, oficina, bne=id_ == 42080)
    assert P.extraer_fechas_renca(t) == {"fecha_inicio": inicio, "fecha_cierre": cierre}


def test_renca_fecha_solo_en_tabla_partida():
    assert P.extraer_fechas_renca(CASOS[0][1])["fecha_cierre"] == date(2026, 12, 31)
    assert not P.extraer_fechas_renca(
        "Difusión y Plazo de Postulación 22 al 31 de diciembre\n"
        "Selección\nProceso de Evaluación y Selección del Postulante 04 al 08 de enero de 2027"
    )


def test_renca_canales_sin_tabla_ultimo_dia_real():
    t = _bases("", date(2026, 12, 21), date(2026, 12, 27), date(2026, 12, 24), bne=True)
    assert P.extraer_fechas_renca(t) == {"fecha_cierre": date(2026, 12, 27)}


def test_renca_no_confunde_seleccion_ni_contrato():
    assert not P.extraer_fechas_renca(
        "Proceso de Evaluación y Selección del Postulante 04 al 08 de enero de 2027\n"
        "Finalización del Proceso 15 de enero de 2027\n"
        "Vigencia del contrato hasta el 31 de diciembre de 2027"
    )


def test_renca_discrepancia_no_inventa_fecha():
    t = _bases(CASOS[1][1], date(2026, 12, 21), date(2026, 12, 28), date(2026, 12, 24))
    assert not P.extraer_fechas_renca(t)
    # Una segunda vía con requisitos acumulativos de distinta fecha no es
    # prueba de que el plazo más largo permita efectivamente postular.
    t = _bases(CASOS[1][1], date(2026, 12, 21), date(2026, 12, 27), date(2026, 12, 24), bne=True)
    t = t.replace("desde el 21-12-2026 hasta el 27-12-2026.", "desde el 21-12-2026 hasta el 25-12-2026.")
    assert not P.extraer_fechas_renca(t)


def test_renca_canal_sin_anio_no_adivina():
    t = _bases(CASOS[1][1], date(2026, 12, 21), date(2026, 12, 27), date(2026, 12, 24))
    t = t.replace("11:horas, 24-12-2026.", "11:horas, 24 de diciembre.")
    assert not P.extraer_fechas_renca(t)


def test_renca_pypdf_espaciado_roto():
    t = _bases(CASOS[1][1], date(2026, 12, 21), date(2026, 12, 27), date(2026, 12, 24))
    t = t.replace("antecedentes digitalizados al correo", "anteced entes digitalizados al cor reo")
    t = t.replace("20:00 horas", "20:00 hor as")
    assert P.extraer_fechas_renca(t)["fecha_cierre"] == date(2026, 12, 27)


class Resp:
    def __init__(self, url, text="", content=None):
        self.url = url
        self.status_code = 200
        self.text = text
        self.content = content if content is not None else text.encode()


class Sesion:
    def __init__(self, respuestas):
        self.respuestas = respuestas
        self.urls = []

    def get(self, url, **kw):
        self.urls.append(url)
        return self.respuestas[url]


def _fuente(clave="renca"):
    return next(f for f in M.FUENTES if f["clave"] == clave)


def _index_y_detalles(clave, ids, *, bases_no_oficiales=False, sin_plazo=False):
    fuente = _fuente(clave)
    respuestas = {}
    enlaces = []
    for id_ in ids:
        _, fila, inicio, cierre, oficina = next(x for x in CASOS if x[0] == id_)
        titulo = {42079: "Trabajador/a Social – Asistencia Técnica Social Asentamientos Precarios",
                  42081: "Arquitecto/a Asistencia Técnica Asentamientos Precarios"}.get(id_, f"Profesional {id_}")
        detalle = f"https://renca.cl/proceso-de-seleccion-{id_}/"
        url_pdf = f"https://{'externo.cl' if bases_no_oficiales else 'renca.cl'}/wp-content/uploads/bases-{id_}.pdf"
        enlaces.append(f'<a href="{detalle}">{titulo}</a>')
        respuestas[detalle] = Resp(detalle, f"<main><h1>{titulo}</h1>"
                                   "<p>Código anunciado (SEC-DVPAP26). Contrato hasta el 30 de enero de 2028.</p>"
                                   f'<a href="{url_pdf}">Bases oficiales</a></main>')
        texto_pdf = "La fecha de evaluación es el 15 de enero de 2027." if sin_plazo else _bases(fila, inicio, cierre, oficina)
        respuestas[url_pdf] = Resp(url_pdf, content=texto_pdf.encode())
    respuestas[fuente["url"]] = Resp(fuente["url"], "<main>" + "".join(enlaces) + "</main>")
    return fuente, Sesion(respuestas)


def test_renca_ejecucion_por_fuente_8_vencidas_y_2_vigentes(monkeypatch):
    class Fecha(date):
        @classmethod
        def today(cls):
            return cls(2026, 12, 29)

    monkeypatch.setattr(M, "date", Fecha)
    monkeypatch.setattr(M, "_pdf_texto", lambda contenido: contenido.decode())
    for clave in ("renca", "renca_cat"):
        f, sesion = _index_y_detalles(clave, range(42079, 42089))
        assert f["pdf_con_texto"] and f["pdf_fechas_renca"]
        ofertas = M._procesar_fuente(f, sesion, 0, incluir_cerrados=False)
        assert len(ofertas) == 2
        assert {o["url_original"] for o in ofertas} == {
            "https://renca.cl/proceso-de-seleccion-42079/",
            "https://renca.cl/proceso-de-seleccion-42081/",
        }
        assert {o["fecha_cierre"] for o in ofertas} == {date(2026, 12, 31)}
        # Aunque ambas fichas anuncian igual código, URL y cargo siguen
        # diferenciando la identidad de los concursos.
        assert len({o["id_externo"] for o in ofertas}) == 2
        assert len({o["cargo"] for o in ofertas}) == 2


def test_renca_sin_plazo_no_usa_html_como_fallback(monkeypatch):
    monkeypatch.setattr(M, "_pdf_texto", lambda contenido: contenido.decode())
    f, sesion = _index_y_detalles("renca", [42079], sin_plazo=True)
    assert not M._procesar_fuente(f, sesion, 0, incluir_cerrados=False)


def test_renca_pdf_externo_no_se_descarga(monkeypatch):
    monkeypatch.setattr(M, "_pdf_texto", lambda contenido: contenido.decode())
    f, sesion = _index_y_detalles("renca", [42079], bases_no_oficiales=True)
    assert not M._procesar_fuente(f, sesion, 0, incluir_cerrados=False)
    assert all("externo.cl" not in url for url in sesion.urls)

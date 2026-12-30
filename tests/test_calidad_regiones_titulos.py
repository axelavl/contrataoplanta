"""Regresión de ubicación y títulos auditados el 30-12-2026; sin red ni BD."""
from datetime import date
import inspect
import re
import sqlite3

import pytest

from normalization.regiones_chile import region_chile, region_por_comuna
from db import database
from scrapers import base, fiscalia, laborum
from scrapers.empleos_publicos import EmpleosPublicosScraper


@pytest.mark.parametrize("dato", [
    "O'Higgins", "O’Higgins", "O Higgins",
    "Región del Libertador General Bernardo O'Higgins", "Lib. Gral. Bdo. O'Higgins",
    "LIB. GRAL. BDO. O’HIGGINS", "O'Higgins (VI)"
])
def test_alias_region_chile_en_ambos_normalizadores(dato):
    assert region_chile(dato) == "O'Higgins"
    assert database.normalizar_region(dato) == "O'Higgins"
    assert base.normalizar_region(dato) == "O'Higgins"


@pytest.mark.parametrize("ciudad", ["Rancagua", "Litueche", "Chimbarongo"])
def test_comuna_verificada_y_oferta_api_ep(ciudad):
    assert region_por_comuna(ciudad) == "O'Higgins"
    s = EmpleosPublicosScraper(dry_run=True, instituciones=[
        {"id": 901, "nombre": "Servicio de Salud O'Higgins", "region": "O'Higgins"}
    ])
    o = s._oferta_desde_api({
        "Cargo": "Profesional de Salud",
        "Institución / Entidad": "Servicio de Salud O'Higgins",
        "Región": "", "Ciudad": ciudad,
        "url": "https://www.empleospublicos.cl/pub/convocatorias/convpostularavisoTrabajo.aspx?i=145893"
    })
    assert o["region"] == "O'Higgins"
    assert o["ciudad"] == ciudad


def test_region_explicita_prevalece_y_ciudad_generica_no_infiere():
    assert EmpleosPublicosScraper._region_ep("Valparaíso", "Rancagua") == "Valparaíso"
    assert region_por_comuna("De acuerdo a tabla adjunta en las bases") is None
    assert region_por_comuna("Rancagua / Santiago") is None
    assert EmpleosPublicosScraper._region_ep("", "De acuerdo a tabla adjunta en las bases") is None
    assert region_chile("Equipo ECOH") is None


def test_fiscalia_ubicacion_no_geografica_no_es_nacional():
    o = fiscalia.construir_oferta({
        "id": "6166447", "jobTitle": "Profesional Honorarios",
        "fiscaliaRegional": "Equipo ECOH", "vacancies": 1, "validity": "05/01/2027"
    })
    assert o["region"] is None and o["ciudad"] is None
    assert o["region_no_geografica"] == "Equipo ECOH"
    assert "Equipo ECOH" in o["descripcion"]
    assert fiscalia._region_desde_fiscalia("") is None
    assert fiscalia._region_desde_fiscalia("Unidad Nacional ECOH") is None
    assert fiscalia._region_desde_fiscalia("Antofagasta (II)") == "Antofagasta"
    assert fiscalia._region_desde_fiscalia("Magallanes (XII)") == "Magallanes"
    assert fiscalia._region_desde_fiscalia("Metropolitana Oriente") == "Metropolitana de Santiago"
    assert fiscalia._region_desde_fiscalia("Fiscalía Nacional") == "Nacional"


def test_fiscalia_sql_acotado_mismo_aviso_preserva_region_valida():
    datos = {"region": None, "region_no_geografica": "Equipo ECOH", "institucion_id": 146,
             "url_original": "https://fiscaliadechile.trabajando.cl/offers/detail/6166447"}
    assert database._region_no_geografica_fiscalia(datos) == "Equipo ECOH"
    assert database._region_no_geografica_fiscalia({**datos, "institucion_id": 147}) is None
    assert database._region_no_geografica_fiscalia({**datos, "url_original": "https://otro.cl/offers/detail/6166447"}) is None
    assert database._region_no_geografica_fiscalia({**datos, "region": "Valparaíso"}) is None
    assert database._region_no_geografica_fiscalia({**datos, "region_no_geografica": "Valparaíso"}) is None
    # Evaluar literalmente la expresión CASE del UPDATE en memoria (sqlite
    # cuenta con las mismas comparaciones y registramos BTRIM de PostgreSQL).
    src = inspect.getsource(database.upsert_oferta)
    assert "WHERE url_hash = :h" in src
    expr = re.search(r"region\s*=\s*(CASE\b.*?\bEND),", src, re.S).group(1)
    with sqlite3.connect(":memory:") as conn:
        conn.create_function("BTRIM", 1, lambda value: value.strip() if value is not None else None)
        def resultado(vieja, entrada, marca):
            return conn.execute(f"SELECT {expr} FROM (SELECT :vieja AS region)",
                                {"vieja": vieja, "region": entrada, "region_descartar": marca}).fetchone()[0]
        assert resultado("Equipo Ecoh", None, "Equipo ECOH") is None
        assert resultado("O'Higgins", None, "Equipo ECOH") == "O'Higgins"
        assert resultado("Equipo Ecoh", None, None) == "Equipo Ecoh"
        assert resultado("Equipo Ecoh", "Valparaíso", None) == "Valparaíso"


TVN = laborum.PERFILES[280]
URL = "/empleos/auditor-a-senior-gerencia-de-contraloria-television-nacional-de-chile-1118701296.html"


def test_laborum_tvn_real_concatena_alias_y_cuerpo():
    card = {"href": URL, "text": (
        "Publicado hace 13 díasAuditor/a Senior - Gerencia de Contraloría"
        "TELEVISION NACIONAL DE CHILEEs la Televisión Pública de Chile. "
        "Una empresa autónoma del Estado, con personalidad jurídica de derecho público."
    )}
    item = laborum.parsear_tarjeta(card, TVN)
    assert item["cargo"] == "Auditor/a Senior - Gerencia de Contraloría"
    assert "Es la Televisión Pública" in item["descripcion"]
    oferta = laborum.construir_oferta(item, 280, TVN)
    assert oferta["cargo"] == item["cargo"] and oferta["institucion_id"] == 280


def test_laborum_titulo_semantico_preserva_mencion_empresa_y_longitud():
    titulo = "Productor de Televisión Nacional de Chile - Archivo Histórico"
    card = {"href": URL, "title": titulo,
            "text": f"Publicado hace 5 días{titulo}TELEVISION NACIONAL DE CHILEEs la Televisión Pública de Chile."}
    assert laborum.parsear_tarjeta(card, TVN)["cargo"] == titulo
    titulo_largo = "Profesional " + "especialista en producción y contenidos digitales " * 7
    assert 300 < len(titulo_largo) < 500
    card["title"] = titulo_largo.strip()
    assert laborum.parsear_tarjeta(card, TVN)["cargo"] == titulo_largo.strip()


def test_laborum_no_confunde_encabezado_de_empresa_con_titulo():
    card = {"href": URL, "title": "TELEVISION NACIONAL DE CHILE",
            "text": "Actualizado hace más de 4 díasAnalista de Sistemas"
                    "TELEVISION NACIONAL DE CHILEEs la Televisión Pública de Chile."}
    assert laborum.parsear_tarjeta(card, TVN)["cargo"] == "Analista de Sistemas"

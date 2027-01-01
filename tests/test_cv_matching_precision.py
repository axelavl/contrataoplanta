"""Regresiones de precisión: los CV de esta suite son íntegramente ficticios."""
from datetime import date

import pytest

from api.services import cv_matching as cm

HOY = date(2027, 1, 1)


def perfil(texto):
    return cm.perfil_desde_texto(texto, hoy=HOY)


def oferta(cargo, requisitos="", region="Metropolitana", id_=1):
    return {"id": id_, "cargo": cargo, "requisitos": requisitos, "region": region}


@pytest.mark.parametrize("texto,esperado", [
    ("Abogado\nEducación\nDerecho 2008 - 2013\nExperiencia\n2023 - 2024: Abogado junior", 1),
    ("Abogada\nExperiencia\n2010 - 2011: Abogada\n2024 - 2025: Abogada junior", 2),
    ("Experiencia\n01/2021 - 01/2024: Analista\n01/2022 - 01/2025: Analista", 4),
    ("Experiencia\nEnero 2020 - enero 2022: Analista\nMarzo 2021 - marzo 2023: Analista", 3),
    ("Experiencia\n01/2020 - 06/2020: Analista", 0),
    ("Educación\nDerecho 2008 - 2013\nCursos\nDiplomado 2014 - 2016", None),
    ("Abogado, Universidad de Chile 2008 - 2013", None),
    ("Experiencia\n2028 - actualidad: Analista\n2024 - 2022: Abogado", None),
    ("Abogado\nExperiencia\n2024 - 2025: Abogado\nPerfil\nTengo 20 años de experiencia.", 1),
])
def test_experiencia_por_periodos_laborales(texto, esperado):
    assert perfil(texto).anios_experiencia == esperado


def test_experiencia_declarada_se_identifica_sin_acreditar():
    p = perfil("Abogado\nTengo 8 años de experiencia laboral.")
    assert p.anios_experiencia == 8
    assert p.fuente_experiencia == "declaracion"
    r = cm.afinidad(p, oferta("Abogado", "Título de abogado. Mínimo 5 años de experiencia en litigación penal."))
    assert r.banda != "alta"
    assert any("declarados" in x for x in r.razones)
    assert not any("Cumples" in x or "acreditas" in x for x in r.razones)


@pytest.mark.parametrize("texto", [
    "Abogada\nExperiencia\n2010 - 2011: Abogada\n2024 - 2025: Abogada junior",
    "Abogado\nEducación\nDerecho 2008 - 2013\nExperiencia\n2023 - 2024: Abogado junior",
    "Abogado\nExperiencia\n2010 - actualidad: Abogado administrativo",
    "Abogado",
])
def test_experiencia_general_no_prueba_exigencia_especifica(texto):
    r = cm.afinidad(perfil(texto), oferta("Abogado", "Título de abogado. Mínimo 5 años de experiencia en litigación penal."))
    assert r.banda != "alta"
    assert not any("Cumples" in x for x in r.razones)


@pytest.mark.parametrize("texto,esperado", [
    ("Domicilio: Santiago, Chile\nIngeniera Industrial\n2021 - actualidad: Analista en Antofagasta", "Metropolitana"),
    ("San Pedro de Atacama, Chile\nAuxiliar de servicios", "Antofagasta"),
    ("Residencia: Santiago / Antofagasta\nAbogado", None),
    ("Abogado\nExperiencia\n2020 - actualidad: Abogado en Antofagasta", None),
    ("Nacional\nAbogado", "Nacional"),
])
def test_region_contextual(texto, esperado):
    assert perfil(texto).region == esperado


def test_nacional_no_penaliza_region():
    r = cm.afinidad(perfil("Abogado\nSantiago"), oferta("Abogado", "Título de Abogado", "Nacional"))
    assert not any("Se ubica en Nacional" in x for x in r.reparos)
    assert not any("Está en tu región" in x for x in r.razones)


def test_titulos_de_gestion_no_son_equivalentes_y_exclusion_explicita():
    p = perfil("Administrador Público\nSantiago\n2019 - actualidad: Analista de gestión de personas")
    excluida = oferta("Profesional de Gestión", "Título profesional de Ingeniero Comercial. No se aceptan Administradores Públicos.")
    assert not cm.afinidad(p, excluida).nucleo
    distinta = cm.afinidad(p, oferta("Profesional de gestión", "Título profesional de Ingeniero Comercial."))
    assert distinta.banda != "alta"
    assert not any("aceptan" in x for x in distinta.razones)
    assert any("título específico" in x for x in distinta.reparos)
    compatible = cm.afinidad(p, oferta("Profesional de gestión", "Título profesional de Administrador Público o Ingeniero Comercial."))
    assert compatible.nucleo and compatible.banda == "alta"


@pytest.mark.parametrize("texto", [
    "Egresada de Derecho (título pendiente)\n2023 - actualidad: Asistente jurídica",
    "Abogada\nEducación\nLicenciada en Derecho\nTítulo pendiente\nExperiencia\n2023 - actualidad: Abogada junior",
])
def test_titulacion_pendiente_no_es_alta(texto):
    r = cm.afinidad(perfil(texto), oferta("Abogado", "Título profesional de abogado"))
    assert r.banda != "alta"


@pytest.mark.parametrize("texto,cargo,req", [
    ("Administrador Público\nSantiago", "Profesor de matemática", "Título profesional de pedagogía y/o Administrador Público"),
    ("Ingeniera Civil Industrial\nSantiago", "Académico Ingeniería Industrial", "Título de Ingeniero Civil Industrial y doctorado"),
])
def test_docencia_o_academia_no_por_mencion_de_carrera(texto, cargo, req):
    assert not cm.afinidad(perfil(texto), oferta(cargo, req)).nucleo


def test_abogado_auxiliar_es_profesional():
    r = cm.afinidad(perfil("Abogado\nSantiago"), oferta("Abogado auxiliar", "Título de Abogado"))
    assert r.banda == "alta"
    assert not any("nivel técnico" in x for x in r.reparos)


def test_falta_requisitos_y_habilitantes_limita_banda_no_elimina():
    p = perfil("Técnico de Nivel Superior en Enfermería (TENS)\nSantiago")
    ofertas = [
        oferta("TENS UCI", "", id_=1),
        oferta("TENS atención primaria", "Título Técnico de Nivel Superior en Enfermería. Registro Superintendencia de Salud.", id_=2),
        oferta("TENS", "Título Técnico de Nivel Superior en Enfermería.", id_=3),
    ]
    resultados = cm.rankear(p, ofertas)
    assert {r.oferta["id"] for r in resultados} == {1, 2, 3}
    assert resultados[0].oferta["id"] == 3
    assert resultados[0].banda == "alta"
    assert all(r.banda != "alta" for r in resultados[1:])
    assert any("no publica requisitos" in x for x in cm.afinidad(p, ofertas[0]).reparos)


def test_no_promueve_descripcion_a_requisito():
    p = perfil("Abogado\nSantiago")
    o = oferta("Abogado")
    o["descripcion"] = "Título de Abogado. Grandes oportunidades."
    r = cm.afinidad(p, o)
    assert r.nucleo and r.banda != "alta"


def test_ingenieria_industrial_en_minas_no_equivale_automaticamente():
    p = perfil("Ingeniera Civil Industrial\nSantiago\n2020 - actualidad: Jefa de planificación")
    r = cm.afinidad(p, oferta("Jefe de Unidad Planificación Mina",
                             "Título profesional en Ingeniería Civil en Minas o Ingeniería Civil Industrial en Minas."))
    assert r.banda != "alta"
    assert any("Minas" in x for x in r.reparos)


def test_detecta_experiencia_en_etiqueta_de_requisitos():
    p = perfil("Administrador Público\nSantiago\n2020 - actualidad: Analista")
    r = cm.afinidad(p, oferta("Profesional de gestión",
                             "Título de Administrador Público. Experiencia: Posee al menos 1 año en el sector público."))
    assert r.banda != "alta"
    assert any("año solicitado" in x or "1 año" in x for x in r.razones + r.reparos)

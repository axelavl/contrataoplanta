"""Regresiones del DOM SISPARTIME verificado (fila exterior datos/acciones)."""
from datetime import date, datetime
from types import SimpleNamespace

import pytest

import scrapers.universidades_portal as U

FUENTE = next(f for f in U.FUENTES if f["clave"] == "unap")
BASE = FUENTE["url"]
PERFIL = "http://portal.unap.cl/kb/dewey/app/sispartime/presentacion/Docs_perfiles/"
NOMBRAMIENTOS = PERFIL + "Descriptor_Profesional_nombramientos_2.pdf"


def fila(codigo="3671", cargo="Profesional Sección De Nombramientos",
         perfil=NOMBRAMIENTOS, llamado="Externo", jornada="Jornada Completa",
         inicio="22-12-2026", fin="04-01-2027", sede="Iquique", extra="",
         postulacion="http://trabajo.unap.cl"):
    """HTML mínimo: estructura y etiquetas de la ficha oficial."""
    campos = [
        [("Cargo", cargo), ("Código", codigo), ("Tipo Llamado", llamado)],
        [("Facultad o Unidad", "Dirección De Gestión Personas"),
         ("Área", "Unidad De Nombramientos")],
        [("Sede", sede), ("Jornada", jornada)],
        [("Fecha Inicio", inicio), ("Fecha Fin", fin)],
    ]
    datos = "".join('<div class="row">' + "".join(
        f'<div class="col-sm-2"><strong>{k}</strong></div><div class="col-sm-4"><p>: {v}</p></div>'
        for k, v in grupo) + "</div>" for grupo in campos)
    acciones = f'<a href="javascript:CargaRequisitosBS({codigo}, 4);">Ver Requisitos</a>'
    if perfil:
        acciones += f'<a href="{perfil}" title="Click para Descargar Perfil">Perfil</a>'
    if postulacion:
        acciones += f'<a href="{postulacion}">Postule aquí</a>'
    return f'<div class="row"><div class="col-sm-10">{datos}</div><div class="col-sm-2">{acciones}{extra}</div></div>'


def html(*filas):
    return "<html><body>" + "".join(filas) + "</body></html>"


def test_perfil_se_asocia_a_su_propia_fila_aun_si_falta_otro():
    datos = U.parsear_unap(html(
        fila("3673", "Auxiliar De Portería", None),
        fila("3672", "Convocatoria Profesional Ingeniero(A) En Prevención De Riesgos",
             PERFIL + "Convocatoria_docentes_tnspr_1.pdf", jornada="Honorarios"),
        fila(),
    ), FUENTE)
    items = {x["codigo"]: x for x in datos}
    assert items["3673"]["perfil"] is None
    assert items["3672"]["perfil"].endswith("Convocatoria_docentes_tnspr_1.pdf")
    assert items["3671"]["perfil"] == NOMBRAMIENTOS
    o = U._construir_unap(items["3671"], FUENTE)
    assert o["cargo"] == "Profesional Sección De Nombramientos"
    assert o["url_original"] == BASE + "#:~:text=3671"
    assert o["url_bases"] == NOMBRAMIENTOS
    assert "Canal oficial de postulación: http://trabajo.unap.cl" in o["descripcion"]
    assert o["tipo_cargo"] is None and o["jornada"] == "Jornada Completa"
    assert o["fecha_publicacion"] == date(2026, 12, 22)
    assert o["fecha_cierre"] == date(2027, 1, 4)
    assert o["ciudad"] == "Iquique" and o["region"] == "Tarapacá"
    assert U._construir_unap(items["3672"], FUENTE)["tipo_cargo"] == "Honorarios"


def test_skip_perfil_externo_ambiguo_y_anexos_no_propios():
    casos = [
        fila("3671", perfil="https://other.example/perfil.pdf"),
        fila("3672", perfil=NOMBRAMIENTOS, extra=f'<a href="{PERFIL}otro.pdf">Perfil</a>'),
        fila("3673", perfil=None, extra=f'<a href="{PERFIL}otro.pdf">Anexo</a>'),
        fila("3674", perfil="http://portal.unap.cl:8443" + U._UNAP_PERFILES + "x.pdf"),
    ]
    items = U.parsear_unap(html(*casos), FUENTE)
    assert len(items) == 4
    assert all(it["perfil"] is None for it in items)


def test_excluye_internos_codigo_invalido_fecha_incompleta_o_postulacion_ajena():
    items = U.parsear_unap(html(
        fila("3671", llamado="Interno"), fila("", cargo="Sin código"), fila("3673", fin=""),
        fila("3674", fin="20-12-2026"), fila("3675", postulacion="https://otro.example/"),
        fila("3676", postulacion=None), fila("3677"),
    ), FUENTE)
    assert [it["codigo"] for it in items] == ["3677"]


def test_homonimos_tienen_identidades_distintas_y_vacantes_explicitas():
    items = U.parsear_unap(html(
        fila("3656", "Académico/A", PERFIL + "Farmacologia.pdf"),
        fila("3655", "Académico/A", PERFIL + "Toxicologia.pdf"),
        fila("3664", "Profesional Analista Contable Presupuestario (2 Vacantes)"),
        fila("3671"),
    ), FUENTE)
    ofertas = [U._construir_unap(it, FUENTE) for it in items]
    assert len({o["url_original"] for o in ofertas}) == 4
    assert len({o["id_externo"] for o in ofertas}) == 4
    assert len({o["cargo"] for o in ofertas}) == 4
    assert {o["cargo"] for o in ofertas if o["codigo_oficial_unap"] in ("3656", "3655")} == {
        "Académico/A (Código 3656)", "Académico/A (Código 3655)"}
    assert ofertas[2]["numero_vacantes"] == 2
    assert ofertas[3]["numero_vacantes"] is None


def test_codigo_duplicado_conflictivo_no_se_inventa_identidad():
    assert U.parsear_unap(html(fila(), fila(cargo="Otro cargo")), FUENTE) == []
    assert len(U.parsear_unap(html(fila(), fila()), FUENTE)) == 1


def test_latin1_y_sede_desconocida_no_inventa_region():
    datos = U.parsear_unap(html(fila(sede="Otra sede")).encode("latin-1"), FUENTE)
    o = U._construir_unap(datos[0], FUENTE)
    assert o["cargo"] == "Profesional Sección De Nombramientos"
    assert o["region"] is None and o["ciudad"] == "Otra sede"


class R:
    encoding = "ISO-8859-1"
    def __init__(self, status, headers=None, partes=()):
        self.status_code, self.headers, self.partes = status, headers or {}, partes
    def __enter__(self):
        return self
    def __exit__(self, *args):
        return False
    def iter_content(self, chunk_size):
        yield from self.partes


class Session:
    def __init__(self, rs):
        self.rs, self.llamadas = iter(rs), []
    def get(self, url, **kwargs):
        self.llamadas.append(url)
        assert kwargs["allow_redirects"] is False and kwargs["stream"] is True
        return next(self.rs)


@pytest.mark.parametrize("destino", [
    "http://127.0.0.1/", "http://portal.unap.cl:8080" + U._UNAP_INDICE,
    "http://portal.unap.cl@otro.example" + U._UNAP_INDICE,
    "http://portal.unap.cl/otro.php", "http://trabajo.unap.cl/",
])
def test_no_sigue_redirect_de_indice_fuera_de_ruta_host_oficial(destino):
    s = Session([R(302, {"Location": destino})])
    assert U._get_unap(s, BASE) is None
    assert s.llamadas == [BASE]


def test_get_perfil_tamano_y_redirect_seguro(monkeypatch):
    s = Session([R(302, {"Location": NOMBRAMIENTOS.replace("http:", "https:")}),
                 R(200, partes=[b"%PDF"])])
    assert U._get_unap(s, NOMBRAMIENTOS, perfil=True)[0] == b"%PDF"
    monkeypatch.setattr(U, "_UNAP_MAX_BYTES", 3)
    assert U._get_unap(Session([R(200, partes=[b"12", b"34"])]), BASE) is None
    assert U._get_unap(Session([R(200, {"Content-Length": "4"})]), BASE) is None


def test_procesar_filtro_fechas_en_chile_antes_de_descargar(monkeypatch):
    class Reloj(datetime):
        @classmethod
        def now(cls, tz=None):
            return cls(2026, 12, 30, 22, tzinfo=tz)
    monkeypatch.setattr(U, "datetime", Reloj)
    datos = html(fila(), fila("3672", fin="29-12-2026"), fila("3673", inicio="31-12-2026"))
    monkeypatch.setattr(U, "_get_unap", lambda *a, **kw: (datos.encode("latin-1"), "ISO-8859-1"))
    enriquecidas = []
    monkeypatch.setattr(U, "_enriquecer_unap", lambda o, s: enriquecidas.append(o["codigo_oficial_unap"]))
    ofertas = U._procesar_unap(FUENTE, object(), False)
    assert [o["codigo_oficial_unap"] for o in ofertas] == ["3671"]
    assert enriquecidas == ["3671"]


def test_enriquecimiento_no_infiere_tipo_fecha_o_canal(monkeypatch):
    from scrapers import enrich
    o = U._construir_unap(U.parsear_unap(html(fila()), FUENTE)[0], FUENTE)
    monkeypatch.setattr(U, "_get_unap", lambda *a, **kw: (b"%PDF", None))
    monkeypatch.setattr(enrich, "extraer_texto_pdf", lambda b: "Texto")
    def simular(o, **kw):
        assert kw["descargar_pdfs"] is False
        o.update(tipo_cargo="Contrata", fecha_cierre=date(2030, 1, 1),
                 email_postulacion="consultas@example.com", requisitos_texto="Requisito")
    monkeypatch.setattr(enrich, "enriquecer_oferta", simular)
    U._enriquecer_unap(o, object())
    assert o["tipo_cargo"] is None and o["fecha_cierre"] == date(2027, 1, 4)
    assert o["email_postulacion"] is None and o["requisitos_texto"] == "Requisito"


def test_ejecutar_unap_no_cierra_legado_por_ausencia(monkeypatch):
    o = U._construir_unap(U.parsear_unap(html(fila()), FUENTE)[0], FUENTE)
    db = SimpleNamespace(rollback=lambda: None, close=lambda: None)
    writes = []
    monkeypatch.setattr(U, "STANDALONE", False)
    monkeypatch.setattr(U, "SessionLocal", lambda: db)
    monkeypatch.setattr(U, "_session", lambda: object())
    monkeypatch.setattr(U, "_procesar", lambda *a: [o])
    def upsert(db, dato):
        writes.append(dato)
        return False, True
    monkeypatch.setattr(U, "upsert_oferta", upsert)
    monkeypatch.setattr(U, "registrar_log", lambda *a, **kw: None)
    def cierre(*a, **kw):
        pytest.fail("UNAP no debe cerrar el legado por ausencia durante migración de URL")
    monkeypatch.setattr(U, "marcar_ofertas_cerradas", cierre)
    stats = U.ejecutar(solo="unap")
    assert len(writes) == 1 and stats["actualizadas"] == 1 and stats["cerradas"] == 0


def test_redirect_a_otro_pdf_oficial_no_contamina_perfil():
    s = Session([R(302, {"Location": PERFIL + "otro.pdf"})])
    assert U._get_unap(s, NOMBRAMIENTOS, perfil=True) is None
    assert s.llamadas == [NOMBRAMIENTOS]

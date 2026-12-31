"""Identidad ATS conservadora y persistencia sin tocar PostgreSQL."""
from datetime import date

import pytest

from scrapers.identidad_trabajando import (
    identidad, equivalentes, resolver_aliases, refrescar_alias,
    adaptador_cursor, hashes_aliases_vistos, IdentidadOcupada,
)

BRAND = "https://cmfchile.trabajando.cl/trabajo/6166459-director-a-general-de-desarrollo-de-mercado"
PUBLIC = "https://www.trabajando.cl/trabajo-empleo/comisi%C3%B3n%20para%20el%20mercado%20financiero/trabajo/6166459-director-a-general-de-desarrollo-de-mercado"
PORTAL = "https://cmfchile.trabajando.cl"
NOMBRE = "Comisión para el Mercado Financiero"
CARGO = "Director/a General de Desarrollo de Mercado"
REGION = "Metropolitana de Santiago"
CIERRE = date(2027, 1, 20)


def _row(oid, url, *, title=CARGO, region=REGION, cierre=CIERRE,
         desc="", portal=PORTAL, nombre=NOMBRE, url_oferta=None):
    return (oid, f"hash{oid}", url, url_oferta, title, region, cierre,
            desc, nombre, portal)


class DB:
    def __init__(self, rows):
        self.rows = rows
        self.calls = []

    def execute(self, sql, params):
        self.calls.append((sql, params))
        return self

    def fetchall(self):
        return self.rows

    def fetchone(self):
        return (True,)


def test_alias_cmf_con_id_y_empresa_exactos():
    assert identidad(BRAND).aviso == identidad(PUBLIC).aviso == "6166459"
    assert equivalentes(identidad(BRAND), identidad(PUBLIC), nombre=NOMBRE, portal=PORTAL)


@pytest.mark.parametrize("url", [
    "https://otro.trabajando.cl/trabajo/6166459-cargo",
    BRAND.replace("6166459", "6166460"),
    PUBLIC.replace("comisi%C3%B3n%20para%20el%20mercado%20financiero", "otra-empresa"),
    "https://trabajando.cl.evil.test/trabajo/6166459-cargo",
    "https://usuario@cmfchile.trabajando.cl/trabajo/6166459-cargo",
    "https://cmfchile.trabajando.cl/trabajo-empleo/6166459-cargo",
    "https://www.trabajando.cl/trabajo/6166459-cargo",
    "https://fiscaliadechile.trabajando.cl/offers/detail/6166459",
    "https://empleospublicos.cl/trabajo/6166459-cargo",
])
def test_otro_shard_portal_empresa_o_id_no_es_alias(url):
    assert not equivalentes(identidad(BRAND), identidad(url), nombre=NOMBRE, portal=PORTAL)


def test_no_acepta_alias_publico_sin_portal_institucional_verificado():
    assert not equivalentes(identidad(BRAND), identidad(PUBLIC), nombre=NOMBRE, portal="https://www.cmfchile.cl")


def test_elige_fila_rica_institucional_no_borra_otra():
    db = DB([_row(42438, PUBLIC, desc=""), _row(42607, BRAND, desc="Descripción completa del concurso")])
    aliases = resolver_aliases(db.execute, 149, PUBLIC, CARGO, REGION, CIERRE)
    assert [a.id for a in aliases] == [42607, 42438]
    assert "pg_try_advisory_xact_lock" in db.calls[0][0]
    assert db.calls[1][1] == {"iid":149, "pat":"%/trabajo/6166459-%"}
    refrescar_alias(db.execute, aliases[0], {"descripcion":"", "fecha_cierre":CIERRE})
    sql, params = db.calls[-1]
    assert params["oid"] == 42607 and params["descripcion"] == ""
    assert "LENGTH(COALESCE(descripcion, ''))" in sql
    assert "url_original =" not in sql and "url_hash =" not in sql
    assert "url_oferta =" not in sql and "id_externo =" not in sql
    assert "DELETE" not in sql


@pytest.mark.parametrize("row", [
    _row(1, BRAND, title="Otro cargo"),
    _row(1, BRAND, region="Araucanía"),
    _row(1, BRAND, cierre=date(2027, 2, 20)),
    _row(1, BRAND, portal="https://otro.trabajando.cl"),
    _row(1, BRAND, nombre="Otra institución"),
])
def test_guardas_datos_discordantes(row):
    db = DB([row])
    assert resolver_aliases(db.execute, 149, PUBLIC, CARGO, REGION, CIERRE) == []


def test_sin_institucion_no_consulta_ni_fusiona():
    db = DB([])
    assert resolver_aliases(db.execute, None, PUBLIC, CARGO) == []
    assert db.calls == []


def test_legacy_url_oferta_sola():
    db = DB([_row(42438, None, url_oferta=PUBLIC)])
    assert resolver_aliases(db.execute, 149, BRAND, CARGO, REGION, CIERRE)[0].id == 42438


def test_cierre_por_ausencia_conserva_hash_alias_visto():
    db = DB([_row(42607, BRAND), _row(42438, PUBLIC),
             _row(234, BRAND.replace("6166459", "6166460"))])
    assert hashes_aliases_vistos(db.execute, 149, [PUBLIC]) == {"hash42607","hash42438"}


def test_adaptador_cursor_enlaza_parametros():
    class Cursor:
        def execute(self, sql, params):
            self.sql, self.params = sql, params
    cur = Cursor()
    assert adaptador_cursor(cur)("SELECT :lock, :iid", {"lock":1,"iid":149}) is cur
    assert cur.sql == "SELECT %(lock)s, %(iid)s" and cur.params["iid"] == 149

def test_contencion_no_consulta_aliases_ni_procede_insercion_o_cierre():
    class DBBusy(DB):
        def fetchone(self):
            return (False,)

    for operar in (
        lambda db: resolver_aliases(db.execute, 149, PUBLIC, CARGO, REGION, CIERRE),
        lambda db: hashes_aliases_vistos(db.execute, 149, [PUBLIC]),
    ):
        db = DBBusy([])
        with pytest.raises(IdentidadOcupada):
            operar(db)
        assert len(db.calls) == 1
        assert "pg_try_advisory_xact_lock" in db.calls[0][0]
        assert not any("INSERT" in sql or "UPDATE" in sql for sql, _ in db.calls)


def test_refrescar_region_faltante_sin_pisar_y_estado_explicito():
    db = DB([_row(42607, BRAND)])
    alias = resolver_aliases(db.execute, 149, PUBLIC, CARGO, REGION, CIERRE)[0]
    refrescar_alias(db.execute, alias, {"region": REGION, "estado": "cerrado"})
    sql, params = db.calls[-1]
    assert "region = COALESCE(NULLIF(region, ''), NULLIF(:region, ''))" in sql
    assert params["region"] == REGION and params["estado"] == "cerrado"


def test_sqlalchemy_writer_contencion_no_inserta_ni_cierra(monkeypatch):
    from types import SimpleNamespace
    from db import database as mod
    from scrapers import intake
    from extraction import renta_regional, renta_tipo

    monkeypatch.setattr(intake, "intake_validate_offer", lambda x: SimpleNamespace(discard=False))
    monkeypatch.setattr(mod, "normalizar_datos_oferta", lambda x: x)
    monkeypatch.setattr(renta_regional, "parse_renta_regional", lambda x: [])
    monkeypatch.setattr(renta_tipo, "resolver_tipo_renta", lambda *a: None)
    monkeypatch.setattr(renta_tipo, "anotar_renta_texto", lambda a, b: a)

    class Session(DB):
        def __init__(self, ocupado=True, previa=None):
            super().__init__([])
            self.ocupado = ocupado
            self.previa = previa
            self.info = {}
            self.rollbacks = 0

        def execute(self, sql, params):
            return super().execute(str(sql), params)

        def fetchone(self):
            if "pg_try_advisory" in self.calls[-1][0]:
                return (not self.ocupado,)
            return self.previa

        def rollback(self):
            self.rollbacks += 1

    datos = {"institucion_id": 149, "url_original": PUBLIC, "cargo": CARGO,
             "region": REGION, "fecha_cierre": CIERRE}
    ses = Session()
    with pytest.raises(IdentidadOcupada):
        mod.upsert_oferta(ses, dict(datos))
    assert ses.info["contencion_trabajando"] is True
    assert mod.marcar_ofertas_cerradas(ses, 149, [PUBLIC]) == 0
    assert len(ses.calls) == 1 and ses.rollbacks == 1
    for previa in [(999, CARGO), (149, "Otro cargo")]:
        ses = Session(ocupado=False, previa=previa)
        assert mod.upsert_oferta(ses, dict(datos)) == (False, False)
        assert not any("INSERT" in sql or "UPDATE" in sql for sql, _ in ses.calls)


@pytest.mark.parametrize("ocupado,previa", [(True, None), (False, (999, CARGO)), (False, (149, "Otro cargo"))])
def test_legacy_writer_no_inserta_cuando_ocupado_o_url_incompatible(ocupado, previa):
    from contextlib import contextmanager
    import logging
    from types import SimpleNamespace
    from scrapers.base import LegacyBaseScraper

    class Cursor:
        def __init__(self):
            self.calls = []

        def execute(self, sql, params=None):
            self.calls.append((sql, params))

        def fetchone(self):
            return (not ocupado,)

        def fetchall(self):
            if "JOIN instituciones" in self.calls[-1][0]:
                return []
            return [previa] if previa else []

    cur = Cursor()

    @contextmanager
    def cursor():
        yield cur

    cierres = []
    conn = SimpleNamespace(cursor=cursor, commit=lambda: None, rollback=lambda: None, close=lambda: None)
    worker = SimpleNamespace(
        get_connection=lambda: conn, normalize_offer=lambda x: x,
        _upsert_institucion_si_corresponde=lambda *a: None,
        logger=logging.getLogger(__name__), nombre="legacy",
        _mark_missing_offers_closed=lambda *a: cierres.append(a) or 0,
    )
    stats = LegacyBaseScraper.save_to_db(worker, [{
        "institucion_id": 149, "url_oferta": PUBLIC, "cargo": CARGO,
        "region": REGION, "fecha_cierre": CIERRE,
    }])
    assert stats["descartadas"] == 1 and stats["nuevas"] == stats["actualizadas"] == 0
    assert not any("INSERT INTO ofertas" in sql or "UPDATE ofertas" in sql for sql, _ in cur.calls)
    if ocupado:
        assert cierres == []


@pytest.mark.parametrize("ocupado", [True, False])
def test_base_writer_contencion_y_conflicto_no_reportan_exito(monkeypatch, ocupado):
    from contextlib import contextmanager
    import logging
    from types import SimpleNamespace
    from scrapers import base, intake
    from scrapers.evaluation import audit_store, quality_validator, models
    from extraction import renta_tipo

    monkeypatch.setattr(base, "es_vigente", lambda *a: True)
    monkeypatch.setattr(base, "normalizar_tipo_cargo", lambda x: x)
    monkeypatch.setattr(base, "canonizar_tipo_cargo", lambda x: x)
    monkeypatch.setattr(base, "normalizar_region", lambda x: x)
    monkeypatch.setattr(base, "sanear_oferta", lambda x: x)
    monkeypatch.setattr(base, "match_institucion", lambda *a, **k: 149)
    monkeypatch.setattr(base, "clasificar_area", lambda *a: None)
    monkeypatch.setattr(intake, "intake_validate_offer", lambda x: SimpleNamespace(discard=False))
    monkeypatch.setattr(renta_tipo, "resolver_tipo_renta", lambda *a: None)
    monkeypatch.setattr(renta_tipo, "anotar_renta_texto", lambda a, b: a)
    monkeypatch.setattr(audit_store, "AuditStore", lambda: SimpleNamespace(save_quality_event=lambda *a, **k: None))
    monkeypatch.setattr(quality_validator, "QualityValidator", lambda **k: SimpleNamespace(
        validate=lambda x: SimpleNamespace(decision=models.QualityDecision.PUBLISH)))

    class Cursor:
        def __init__(self):
            self.calls = []

        def execute(self, sql, params=None):
            self.calls.append((sql, params))

        def fetchone(self):
            if "pg_try_advisory" in self.calls[-1][0]:
                return (not ocupado,)
            # Simula PostgreSQL: ON CONFLICT no actualizó por guardas.
            return None

        def fetchall(self):
            return []

    cur = Cursor()

    @contextmanager
    def cursor():
        yield cur

    conn = SimpleNamespace(cursor=cursor)
    worker = SimpleNamespace(_confia_en_la_fuente=True, _hashes_vistos=set(), fuente_id=149,
                             log=logging.getLogger(__name__),
                             report=SimpleNamespace(guardadas=0, ya_existian=0, descartadas_duplicadas=0))
    raw = SimpleNamespace(url=PUBLIC, cargo=CARGO, descripcion="", fecha_cierre=CIERRE,
                          fecha_publicacion=date(2026, 12, 29), tipo_cargo=None, region=REGION,
                          renta_min=1_000_000, renta_max=None, grado_eus=None, renta_texto=None,
                          institucion_nombre=NOMBRE, sector="Autónomo/Regulador", url_bases=None,
                          area_profesional=None, nivel=None, ciudad="Santiago", id_externo="id")
    base.BaseScraper._procesar_una(worker, conn, raw)
    assert worker.report.guardadas == worker.report.ya_existian == 0
    assert worker.report.descartadas_duplicadas == 1
    if ocupado:
        assert worker._contencion_trabajando
        assert not any("INSERT" in sql for sql, _ in cur.calls)
        before = len(cur.calls)
        base.BaseScraper._cerrar_desaparecidas(worker, conn)
        assert len(cur.calls) == before
    else:
        sql, args = cur.calls[-1]
        assert "WHERE NOT %s OR (ofertas.institucion_id = EXCLUDED.institucion_id" in sql
        assert "LOWER(BTRIM(ofertas.cargo)) = LOWER(BTRIM(EXCLUDED.cargo))" in sql
        assert args[-1] is True

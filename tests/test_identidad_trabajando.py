"""Identidad ATS conservadora y persistencia sin tocar PostgreSQL."""
from datetime import date

import pytest

from scrapers.identidad_trabajando import (
    identidad, equivalentes, resolver_aliases, refrescar_alias,
    adaptador_cursor, hashes_aliases_vistos,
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
    assert "pg_advisory_xact_lock" in db.calls[0][0]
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

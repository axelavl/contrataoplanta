"""Pruebas de la depuración municipal; SQLite aislado, sin BD externa ni red."""
from __future__ import annotations

from dataclasses import replace
from datetime import date
from hashlib import sha256
import contextlib
import io
import json
import sqlite3
import unittest
from unittest.mock import patch

from scripts import depurar_municipales_verificadas as D

HOY = date(2026, 12, 29)


class SQLiteCursor:
    """Adapta los marcadores DB-API y el FOR UPDATE (sólo PostgreSQL)."""
    def __init__(self, conn):
        self.conn = conn
        self.inner = conn.db.cursor()
        self.rowcount = -1

    def __enter__(self): return self
    def __exit__(self, *args): self.inner.close()

    def execute(self, sql, params=()):
        self.conn.sql.append((sql, params))
        if sql.lstrip().startswith("UPDATE") and params[1] == self.conn.fail_id:
            self.rowcount = 0
            return
        q = sql.replace("%s", "?").replace(" FOR UPDATE", "")
        self.inner.execute(q, tuple(p.isoformat() if isinstance(p, date) else p
                                    for p in params))
        self.rowcount = self.inner.rowcount

    def fetchall(self):
        rows = []
        for raw in self.inner.fetchall():
            row = list(raw)
            pos = D.ROW_FIELDS.index("activa")
            if row[pos] is not None:
                row[pos] = bool(row[pos])
            rows.append(tuple(row))
        return rows


class SQLiteConn:
    autocommit = False

    def __init__(self):
        self.db = sqlite3.connect(":memory:")
        self.sql = []
        self.fail_id = None
        self.commits = 0
        self.rollbacks = 0
        self.closed = False
        self.db.execute("""CREATE TABLE ofertas (
            id INTEGER PRIMARY KEY, cargo TEXT, institucion_nombre TEXT,
            institucion_id INTEGER, sector TEXT, url_oferta TEXT,
            url_original TEXT, url_bases TEXT, fecha_cierre DATE,
            fecha_inicio DATE, fecha_publicacion DATE, activa BOOLEAN,
            estado TEXT, actualizada_en TEXT, fecha_cierre_detectada TEXT)""")
        for i, e in enumerate(D.EVIDENCIAS):
            # Los tres formatos legacy/modernos relevantes.
            url_oferta = e.url_oferta if i % 3 != 0 else None
            url_original = e.url_oferta if i % 3 != 1 else None
            # Los PDF directos pueden tener url_bases NULL.
            bases = e.url_bases if e.url_bases != e.url_oferta else None
            self.db.execute("INSERT INTO ofertas VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)", (
                e.id, e.cargo, e.institucion, None, "Municipalidad", url_oferta,
                url_original, bases, None, None, "2026-12-28", True, "activo",
                "antes", None,
            ))
        for protected in (42079, 42081, 99999):
            self.db.execute("INSERT INTO ofertas VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)", (
                protected, "No incluida", "Municipalidad de Renca", None, "Municipalidad",
                "https://renca.cl/otra-ficha-%s/" % protected, None, None,
                None, None, None, True, "activo", "antes", None,
            ))
        self.db.commit()

    def cursor(self): return SQLiteCursor(self)
    def commit(self):
        self.commits += 1
        self.db.commit()
    def rollback(self):
        self.rollbacks += 1
        self.db.rollback()
    def close(self):
        self.closed = True
    def rows(self):
        return self.db.execute("SELECT * FROM ofertas ORDER BY id").fetchall()
    def raw_update(self, sql, args=()):
        self.db.execute(sql, args)
        self.db.commit()


def run(conn, **kwargs):
    kwargs.setdefault("hoy", HOY)
    kwargs.setdefault("verificar", lambda e: "ok")
    return D.ejecutar(conn, **kwargs)


class CleanupTest(unittest.TestCase):
    def setUp(self):
        self.conn = SQLiteConn()
    def tearDown(self):
        self.conn.db.close()

    def test_manifest_exact_scope(self):
        ids = set(e.id for e in D.EVIDENCIAS)
        self.assertEqual(ids, {42088, 42087, 42086, 42085, 42084, 42083,
                               42082, 42080, 24064, 24065, 29354, 29077})
        self.assertFalse(ids & D.PROTEGIDAS)
        self.assertTrue(all(len(e.sha256) == 64 for e in D.EVIDENCIAS))
        bne = next(e for e in D.EVIDENCIAS if e.id == 42080)
        self.assertEqual(bne.fecha_cierre, date(2026, 12, 27))

    def test_diagnostico_por_defecto_no_escribe_y_contempla_urls_legacy(self):
        before = self.conn.rows()
        r = run(self.conn)
        self.assertEqual(r["modo"], "diagnostico")
        self.assertEqual(len(r["candidatas"]), 12)
        self.assertEqual(r["modificadas"], [])
        self.assertTrue(r["aplicable"])
        self.assertEqual(len(r["token"]), 64)
        self.assertEqual(before, self.conn.rows())
        self.assertEqual(self.conn.commits, 0)
        self.assertEqual(self.conn.rollbacks, 1)
        self.assertEqual(len(self.conn.sql), 1)
        self.assertNotIn("FOR UPDATE", self.conn.sql[0][0])

    def test_apply_exactamente_12_transaccional_idempotente_y_protegidas(self):
        preview = run(self.conn)
        before_protected = [r for r in self.conn.rows()
                            if r[0] in D.PROTEGIDAS or r[0] == 99999]
        result = run(self.conn, apply=True, confirmar=preview["token"], fuentes_revisadas=True)
        ids = sorted(e.id for e in D.EVIDENCIAS)
        self.assertEqual(result["modificadas"], ids)
        self.assertEqual(self.conn.commits, 1)
        self.assertTrue(any("FOR UPDATE" in q for q, _ in self.conn.sql))
        for e in D.EVIDENCIAS:
            r = self.conn.db.execute("SELECT fecha_cierre, activa, actualizada_en, fecha_cierre_detectada FROM ofertas WHERE id=?",
                                     (e.id,)).fetchone()
            self.assertEqual(r[0], e.fecha_cierre.isoformat())
            self.assertEqual(r[1], 0)
            self.assertNotEqual(r[2], "antes")
            self.assertIsNotNone(r[3])
        self.assertEqual(before_protected, [r for r in self.conn.rows()
                                            if r[0] in D.PROTEGIDAS or r[0] == 99999])
        before_again = self.conn.rows()
        again = run(self.conn, apply=True, confirmar=preview["token"], fuentes_revisadas=True)
        self.assertEqual(again["modificadas"], [])
        self.assertEqual(len(again["ya_inactivas_o_cerradas"]), 12)
        self.assertEqual(before_again, self.conn.rows())
        self.assertEqual(self.conn.commits, 1)

    def test_apply_require_opt_in_and_token_before_reads(self):
        for kwargs in ({"apply": True}, {"apply": True, "confirmar": "x"},
                       {"apply": True, "fuentes_revisadas": True}):
            with self.assertRaises(ValueError):
                run(self.conn, **kwargs)
        self.assertFalse(self.conn.sql)

    def assert_block_not_write(self, token):
        before = self.conn.rows()
        with self.assertRaises(D.CleanupBlocked):
            run(self.conn, apply=True, confirmar=token, fuentes_revisadas=True)
        self.assertEqual(before, self.conn.rows())
        self.assertEqual(self.conn.commits, 0)

    def test_guard_both_url_fields_not_only_public_coalesce(self):
        token = run(self.conn)["token"]
        e = D.EVIDENCIAS[1]
        self.conn.raw_update("UPDATE ofertas SET url_original=? WHERE id=?",
                             ("https://renca.cl/nuevo-proceso/", e.id))
        preview = run(self.conn)
        self.assertEqual(preview["bloqueadas"], [e.id])
        self.assertFalse(preview["aplicable"])
        self.assert_block_not_write(token)

    def test_fecha_mas_reciente_u_otra_no_se_reemplaza(self):
        token = run(self.conn)["token"]
        e = D.EVIDENCIAS[0]
        self.conn.raw_update("UPDATE ofertas SET fecha_cierre=? WHERE id=?", ("2027-01-05", e.id))
        self.assertEqual(run(self.conn)["bloqueadas"], [e.id])
        self.assert_block_not_write(token)

    def test_fecha_igual_permitida_y_no_reabre_inactiva(self):
        e = D.EVIDENCIAS[0]
        self.conn.raw_update("UPDATE ofertas SET fecha_cierre=? WHERE id=?", (e.fecha_cierre.isoformat(), e.id))
        another = D.EVIDENCIAS[1]
        self.conn.raw_update("UPDATE ofertas SET activa=FALSE WHERE id=?", (another.id,))
        before = self.conn.db.execute("SELECT * FROM ofertas WHERE id=?", (another.id,)).fetchone()
        r = run(self.conn)
        self.assertIn(e.id, r["candidatas"])
        self.assertIn(another.id, r["ya_inactivas_o_cerradas"])
        run(self.conn, apply=True, confirmar=r["token"], fuentes_revisadas=True)
        self.assertEqual(before, self.conn.db.execute("SELECT * FROM ofertas WHERE id=?", (another.id,)).fetchone())

    def test_identity_bases_sector_and_missing_row_block(self):
        token = run(self.conn)["token"]
        e = D.EVIDENCIAS[0]
        for col, wrong in (("cargo", "otro cargo"), ("institucion_nombre", "Otra institución"),
                           ("sector", "Otro sector"), ("url_bases", "https://renca.cl/otro.pdf"),
                           ("fecha_inicio", "2027-01-01"), ("activa", None)):
            row = self.conn.db.execute("SELECT " + col + " FROM ofertas WHERE id=?", (e.id,)).fetchone()
            self.conn.raw_update("UPDATE ofertas SET " + col + "=? WHERE id=?", (wrong, e.id))
            self.assert_block_not_write(token)
            self.conn.raw_update("UPDATE ofertas SET " + col + "=? WHERE id=?", (row[0], e.id))
        self.conn.raw_update("DELETE FROM ofertas WHERE id=?", (e.id,))
        self.assert_block_not_write(token)

    def test_corrida_con_fuente_modificada_no_aplica_parcialmente(self):
        token = run(self.conn)["token"]
        before = self.conn.rows()
        verifier = lambda e: "pdf_modificado" if e.id == 42088 else "ok"
        blocked = run(self.conn, verificar=verifier)
        self.assertEqual(blocked["bloqueadas"], [42088])
        with self.assertRaises(D.CleanupBlocked):
            run(self.conn, apply=True, confirmar=token,
                fuentes_revisadas=True, verificar=verifier)
        self.assertEqual(before, self.conn.rows())

    def test_no_cierra_el_dia_del_vencimiento(self):
        preview = run(self.conn, hoy=date(2026, 12, 27))
        self.assertIn(42080, preview["bloqueadas"])
        self.assertFalse(preview["aplicable"])

    def test_token_cambia_si_fila_cambia_aunque_siga_candidata(self):
        token = run(self.conn)["token"]
        self.conn.raw_update("UPDATE ofertas SET institucion_id=132 WHERE id=?", (42088,))
        self.assertTrue(run(self.conn)["aplicable"])
        self.assert_block_not_write(token)

    def test_rollback_en_falla_sql_despues_de_primera_fila(self):
        token = run(self.conn)["token"]
        self.conn.fail_id = D.EVIDENCIAS[1].id
        self.assert_block_not_write(token)
        self.assertTrue(any(q.lstrip().startswith("UPDATE") for q, _ in self.conn.sql))


class SourceAndCLI(unittest.TestCase):
    def test_pdf_hash_and_exact_link_or_additional_pdf(self):
        e = D.EVIDENCIAS[0]
        pdf = b"%PDF-1.4 example"
        e = replace(e, sha256=sha256(pdf).hexdigest())
        def fetch(url):
            if url == e.url_oferta:
                return ("<a href='" + e.url_bases + "'>Bases</a>").encode()
            return pdf
        self.assertEqual(D.verificar_fuente(e, fetch=fetch), "ok")
        def amended(url):
            if url == e.url_oferta:
                return ("<a href='" + e.url_bases + "'></a><a href='/prorroga.pdf'></a>").encode()
            return pdf
        self.assertEqual(D.verificar_fuente(e, fetch=amended), "bases_en_ficha_distintas")
        def other(url):
            return fetch(url) if url == e.url_oferta else b"%PDF-1.4 modificado"
        self.assertEqual(D.verificar_fuente(e, fetch=other), "pdf_modificado")
        def html(url):
            return fetch(url) if url == e.url_oferta else b"<html>not a pdf</html>"
        self.assertEqual(D.verificar_fuente(e, fetch=html), "respuesta_no_pdf")
        def unavailable(url):
            raise OSError("offline")
        self.assertEqual(D.verificar_fuente(e, fetch=unavailable), "fuente_no_verificable")

    def test_cli_solo_lectura_por_defecto_y_no_conecta_si_falta_confirmacion(self):
        conn = SQLiteConn()
        try:
            with patch.object(D, "_connect", return_value=conn) as connect, \
                 patch.object(D, "verificar_fuente", return_value="ok"), \
                 patch.object(D, "_hoy_chile", return_value=HOY), \
                 contextlib.redirect_stdout(io.StringIO()) as output:
                self.assertEqual(D.main([]), 0)
                self.assertEqual(len(json.loads(output.getvalue())["candidatas"]), 12)
                connect.assert_called_once_with(readonly=True)
                self.assertEqual(conn.commits, 0)
                self.assertTrue(conn.closed)
                connect.reset_mock()
                with contextlib.redirect_stderr(io.StringIO()), self.assertRaises(SystemExit):
                    D.main(["--apply"])
                connect.assert_not_called()
        finally:
            conn.db.close()


if __name__ == "__main__":
    unittest.main()

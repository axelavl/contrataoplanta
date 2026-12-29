"""Regression coverage for safe Integra/Aira reconciliation (no network/DB writes)."""
from datetime import datetime, timedelta, timezone
import sqlite3
import unittest
from unittest.mock import Mock, patch

from scrapers import aira_reconciliation as R
from scrapers import aira_integra as A

NOW = datetime(2026, 12, 29, 4, 0, tzinfo=timezone.utc)
HOST = "https://login.airavirtual.com/postula/"


def offer(key):
    return {"name": "Cargo " + key, "id": key, "link": HOST + key}


def snap(board, keys, stamp=NOW):
    return R.parse_board_snapshot(
        board, {"offers": [offer(key) for key in keys],
                "updated_at": stamp.isoformat()})


def snapshots():
    return [snap(board, keys) for board, keys in zip(R.AIRA_BOARDS, [["Aa"], ["Bb"], []])]


def report(ss=None, **kw):
    return R.snapshot_report(snapshots() if ss is None else ss, now=NOW, **kw)


def row(i, logical=None, legacy=None, inst=R.INTEGRA_ID):
    return {"id": i, "institucion_id": inst,
            "url_oferta": logical, "url_original": legacy}


class ReconciliacionTest(unittest.TestCase):
    def test_feed_empty_is_explicit_not_missing(self):
        self.assertIsNone(snap(R.AIRA_BOARDS[0], []).error)
        for payload in ({}, {"offers": None}, {"offers": {}}, [], None):
            self.assertEqual(R.parse_board_snapshot("x", payload).error, "formato_invalido")

    def test_malformed_offer_cannot_prove_complete_snapshot(self):
        payload = {"offers": [offer("Aa"), {"name": "bad"}, 7],
                   "updated_at": NOW.isoformat()}
        ss = snapshots()
        ss[0] = R.parse_board_snapshot(R.AIRA_BOARDS[0], payload)
        self.assertEqual(len(ss[0].offers), 1)
        self.assertIn("snapshot_incompleto", report(ss)["bloqueos"])
        result = R.compare_active_rows([row(1, HOST + "old")], report(ss))
        self.assertIsNone(result["ausentes_observadas"])
        self.assertEqual(result["candidatas_revision_ids"], [])

    def test_three_complete_fresh_feeds_including_empty_board(self):
        r = report()
        self.assertTrue(r["completo_estructural"])
        self.assertTrue(r["confiable_para_revision"])
        self.assertEqual(r["keys"], {"Aa", "Bb"})

    def test_partial_or_fallback_no_candidates(self):
        ss = snapshots()
        ss[1] = R.failed_snapshot(R.AIRA_BOARDS[1], "http_403")
        r = report(ss, fallback=True)
        self.assertIn("snapshot_incompleto", r["bloqueos"])
        self.assertIn("render_fallback", r["bloqueos"])
        result = R.compare_active_rows([row(1, HOST + "old")], r)
        self.assertIsNone(result["ausentes_observadas"])
        self.assertEqual(result["candidatas_revision_ids"], [])
        self.assertFalse(result["cierre_automatico"])

    def test_missing_board_no_candidates(self):
        self.assertFalse(report(snapshots()[:2])["completo_estructural"])

    def test_stale_empty_board_blocks_review_but_reports_difference(self):
        ss = snapshots()
        ss[2] = snap(R.AIRA_BOARDS[2], [], NOW - timedelta(days=27))
        r = report(ss)
        self.assertEqual(r["incidencias"][R.AIRA_BOARDS[2]], "feed_antiguo")
        self.assertTrue(r["completo_estructural"])
        result = R.compare_active_rows([row(1, HOST + "old")], r)
        self.assertEqual(result["ausentes_observadas"], 1)
        self.assertEqual(result["candidatas_revision_ids"], [])

    def test_future_or_naive_timestamp_is_not_authoritative(self):
        ss = snapshots()
        ss[0] = snap(R.AIRA_BOARDS[0], ["Aa"], NOW + timedelta(hours=2))
        self.assertEqual(report(ss)["incidencias"][R.AIRA_BOARDS[0]], "timestamp_futuro")
        ss[0] = snap(R.AIRA_BOARDS[0], ["Aa"], NOW.replace(tzinfo=None))
        self.assertEqual(report(ss)["incidencias"][R.AIRA_BOARDS[0]], "sin_timestamp_con_zona")

    def test_all_empty_and_limited_runs_block_review(self):
        ss = [snap(board, []) for board in R.AIRA_BOARDS]
        self.assertIn("union_vacia", report(ss)["bloqueos"])
        self.assertIn("corrida_limitada_o_filtrada", report(filtered=True)["bloqueos"])

    def test_exact_scope_and_legacy_original(self):
        rows = [
            row(1, legacy=HOST + "old"),                       # legacy absent
            row(2, HOST + "Aa", HOST + "Aa?tracking=abc"),   # seen
            row(3, "https://jobs.airavirtual.com/postula/Bb"),# other Aira subdomain
            row(4, "https://otro.cl/?q=login.airavirtual.com/postula/old"),
            row(5, HOST + "old", inst=7),                     # other institution
            row(6, HOST + "old", "https://trabajando.cl/1"), # conflicting source
            row(7, "https://login.airavirtual.com.evil/postula/old"),
            row(8, HOST + "aa"),                             # distinct case
            row(9, "https://login.airavirtual.com/landing"),  # no job token
        ]
        result = R.compare_active_rows(rows, report())
        self.assertEqual(result["activas_aira"], 4)
        self.assertEqual(result["url_original_sin_url_oferta"], 1)
        self.assertEqual(result["coincidentes"], 2)
        self.assertEqual(result["ausentes_observadas_ids"], [1, 8])
        self.assertEqual(result["candidatas_revision_ids"], [1, 8])
        self.assertEqual(result["ambiguas_ids"], [6])
        self.assertFalse(result["cierre_automatico"])

    def test_legacy_insert_and_real_select_in_memory(self):
        # Reproduce el caso del INSERT legado (url_original poblada y
        # url_oferta NULL). ILIKE en el campo NULL omite la fila; mismo
        # comportamiento NULL con LIKE en SQLite.
        with sqlite3.connect(":memory:") as db:
            db.row_factory = sqlite3.Row
            db.execute("""CREATE TABLE ofertas (
                id INTEGER, institucion_id INTEGER, url_oferta TEXT,
                url_original TEXT, activa BOOLEAN)""")
            db.executemany("INSERT INTO ofertas VALUES (?,?,?,?,?)", [
                (1, R.INTEGRA_ID, None, HOST + "old", True),
                (2, R.INTEGRA_ID, HOST + "Aa", None, True),
                (3, 7, HOST + "old", None, True),
                (4, R.INTEGRA_ID, HOST + "inactive", None, False),
                (5, R.INTEGRA_ID, "https://otra.cl/?q=" + HOST + "fake", None, True),
            ])
            old = db.execute("SELECT id FROM ofertas WHERE institucion_id=? AND activa=TRUE AND url_oferta LIKE ?",
                             (R.INTEGRA_ID, "%login.airavirtual.com%")).fetchall()
            self.assertNotIn(1, [r["id"] for r in old])
            before = db.total_changes
            rows = [dict(r) for r in db.execute(R.ACTIVE_INTEGRA_SQL, {"iid": R.INTEGRA_ID})]
            result = R.compare_active_rows(rows, report())
            self.assertEqual(result["candidatas_revision_ids"], [1])
            self.assertEqual(result["url_original_sin_url_oferta"], 1)
            self.assertEqual(db.total_changes, before)


class EntrypointTest(unittest.TestCase):
    def test_http_200_missing_offers_and_http_error(self):
        resp = Mock(status_code=200)
        resp.json.return_value = {"updated_at": NOW.isoformat()}
        sess = Mock()
        sess.get.return_value = resp
        self.assertEqual(A._feed_board(sess, R.AIRA_BOARDS[0]).error, "formato_invalido")
        resp.status_code = 403
        self.assertEqual(A._feed_board(sess, R.AIRA_BOARDS[0]).error, "http_403")

    def test_real_collection_preserves_partial_metadata_and_fallback(self):
        now = datetime.now(timezone.utc)
        ss = [snap(R.AIRA_BOARDS[0], ["Aa"], now),
              R.failed_snapshot(R.AIRA_BOARDS[1], "http_503"),
              snap(R.AIRA_BOARDS[2], [], now)]
        fallback_item = {"titulo": "Cargo recuperado", "url": HOST + "Cc",
                         "ctx": "", "board": R.AIRA_BOARDS[1]}
        collected_snapshots = []
        with patch.object(A.requests, "Session", return_value=Mock(headers={})), \
                patch.object(A, "_feed_board", side_effect=ss), \
                patch.object(A, "_render_board_playwright",
                             return_value=[fallback_item]) as render:
            offers = A.recolectar(None, 0, False, snapshots=collected_snapshots)
        self.assertEqual([o["url_original"] for o in offers],
                         [HOST + "Aa", HOST + "Cc"])
        self.assertEqual(collected_snapshots, ss)
        render.assert_called_once_with(R.AIRA_BOARDS[1])
        self.assertFalse(report(collected_snapshots, fallback=True)["confiable_para_revision"])

    def _run(self, *, dry_run=False, diagnostico=False, partial=False):
        # Se usa ejecutar() real, con sus dependencias externas sustituidas.
        db = Mock()
        now = datetime.now(timezone.utc)
        ss = [snap(board, keys, now) for board, keys in zip(
            R.AIRA_BOARDS, [["Aa"], ["Bb"], []])]
        if partial:
            ss[2] = R.failed_snapshot(R.AIRA_BOARDS[2], "http_503")
        def collect(*args, snapshots=None):
            snapshots.extend(ss)
            return [{"url_original": HOST + "Aa", "cargo": "Analista",
                     "region": "Nacional", "tipo_cargo": "Plazo fijo"}]
        db.execute.return_value.mappings.return_value = [
            row(1, legacy=HOST + "old"), row(2, HOST + "Aa")]
        with patch.object(A, "SessionLocal", return_value=db), \
                patch.object(A, "STANDALONE", False), \
                patch.object(A, "recolectar", side_effect=collect), \
                patch.object(A, "upsert_oferta", return_value=(False, True)) as upsert, \
                patch.object(A, "registrar_log") as log:
            result = A.ejecutar(dry_run=dry_run, diagnostico=diagnostico, delay=0)
        return result, db, upsert, log

    def test_explicit_diagnostic_only_select_no_upsert_log_or_commit(self):
        result, db, upsert, log = self._run(dry_run=True, diagnostico=True)
        self.assertEqual(result["errores"], 0)
        self.assertEqual(result["cerradas"], 0)
        self.assertEqual(result["reconciliacion"]["candidatas_revision_ids"], [1])
        upsert.assert_not_called()
        log.assert_not_called()
        db.commit.assert_not_called()
        db.close.assert_called_once()
        self.assertEqual(db.execute.call_count, 1)
        self.assertIn("SELECT", str(db.execute.call_args.args[0]))
        self.assertNotIn("UPDATE", str(db.execute.call_args.args[0]))

    def test_normal_run_ingests_and_does_not_close_even_valid_snapshot(self):
        result, db, upsert, log = self._run()
        self.assertEqual(result["errores"], 0)
        self.assertEqual(result["actualizadas"], 1)
        self.assertEqual(result["cerradas"], 0)
        self.assertFalse(result["reconciliacion"]["cierre_automatico"])
        upsert.assert_called_once()
        log.assert_called_once()
        self.assertEqual(db.execute.call_count, 1)

    def test_normal_partial_run_does_not_close(self):
        result, db, upsert, log = self._run(partial=True)
        self.assertEqual(result["cerradas"], 0)
        self.assertIn("snapshot_incompleto", result["reconciliacion"]["bloqueos"])
        self.assertEqual(result["reconciliacion"]["candidatas_revision_ids"], [])
        upsert.assert_called_once()

    def test_diagnostic_requires_dry_run(self):
        with self.assertRaises(ValueError):
            A.ejecutar(diagnostico=True)


if __name__ == "__main__":
    unittest.main()

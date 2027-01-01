"""Regresión sin DB ni red: funciones compartidas de vigencia."""
import ast
from datetime import date, datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo
import unittest


class FechaChileTests(unittest.TestCase):
    def test_vigencia_usa_dia_civil(self):
        path = Path(__file__).resolve().parents[1] / "scrapers" / "base.py"
        tree = ast.parse(path.read_text(encoding="utf-8"))
        defs = [n for n in tree.body if isinstance(n, ast.FunctionDef)
                and n.name in {"_hoy_chile", "es_vigente"}]
        self.assertEqual(len(defs), 2)

        for ts, fecha_cierre, vigente in [
            ("2027-01-01T02:59:59+00:00", date(2026, 12, 31), True),
            ("2027-01-01T03:00:00+00:00", date(2026, 12, 31), False),
            ("2026-07-02T03:59:59+00:00", date(2026, 7, 1), True),
            ("2026-07-02T04:00:00+00:00", date(2026, 7, 1), False),
        ]:
            instant = datetime.fromisoformat(ts)

            class Clock:
                @staticmethod
                def now(tz):
                    return instant.astimezone(tz)

            ns = {"date": date, "datetime": Clock, "ZoneInfo": ZoneInfo,
                  "timedelta": timedelta, "TOLERANCIA_DIAS_CIERRE": 0,
                  "VIDA_UTIL_SIN_CIERRE_DIAS": 60}
            exec(compile(ast.Module(body=defs, type_ignores=[]), str(path), "exec"), ns)
            self.assertEqual(ns["es_vigente"](fecha_cierre, None), vigente)


if __name__ == "__main__":
    unittest.main()

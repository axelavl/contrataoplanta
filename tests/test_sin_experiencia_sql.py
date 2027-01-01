"""Regresiones del filtro Sin experiencia (datos sintéticos, sin acceso a DB externa).

Para ejecutar las comprobaciones con el motor PostgreSQL WASM aislado:
  npm install --prefix /tmp/test-pg @electric-sql/pglite
  PGLITE_MODULE=/tmp/test-pg/node_modules/@electric-sql/pglite \\
    pytest -q tests/test_sin_experiencia_sql.py

Sin el módulo sólo se comprueba el contrato del builder. Ningún test usa
credenciales ni DATABASE_URL: PGlite ejecuta todo en memoria.
"""
import json
import os
import shutil
import subprocess

import pytest

from api.services.sql import build_ofertas_filters


# (requisitos, años estructurados, esperado, caso)
CASOS = [
    ("", None, False, "sin datos"),
    ("Experiencia: no requiere experiencia", None, True, "no explícito"),
    ("Se aceptan postulantes sin experiencia.", None, True, "sin experiencia"),
    ("Experiencia deseable: 2 años de experiencia", None, True, "deseable numérica"),
    ("Experiencia laboral previa no excluyente.", None, True, "no excluyente"),
    ("Experiencia requerida: No se requiere experiencia laboral previa", None, True, "encabezado no requisito"),
    ("No  se requiere experiencia.", None, True, "espacios dobles"),
    ("No   requiere experiencia.", None, True, "espacios dobles 2"),
    ("Experiencia: 0 a 2 años", None, True, "rango cero"),
    ("0 años de experiencia", None, True, "cero texto"),
    ("Experiencia: experiencia laboral mínima de 2 años (obligatoria). Experiencia Deseable: labores de terreno.", None, False, "caso real"),
    ("Experiencia deseable: práctica profesional exigible mínimo de 3 meses.", None, True, "caso práctica"),
    ("Experiencia deseable: trabajo en equipo; mínimo 2 años de experiencia laboral.", None, False, "contradicción numérica"),
    ("No se requiere experiencia específica pero experiencia laboral mínima de 2 años.", None, False, "contradicción pero"),
    ("No se requiere experiencia específica, experiencia laboral obligatoria.", None, False, "contradicción fuerte"),
    ("Experiencia: 2 años (no excluyente)", None, True, "no excluyente duración"),
    ("Experiencia: 2 años de experiencia (no excluyente)", None, True, "no excluyente duración 2"),
    ("Se requiere experiencia laboral. Experiencia deseable: manejo de herramientas.", None, False, "requisito explícito"),
    ("Experiencia requerida: 1 año o no se requiere experiencia.", None, True, "alternativa no requiere"),
    ("Título profesional con 2 años de experiencia o recién egresado sin experiencia.", None, True, "alternativa egresado"),
    ("Título 10 semestres sin experiencia o título de 8 semestres con 2 años de experiencia.", None, True, "alternativa título"),
    ("No se aceptan candidatos sin experiencia", None, False, "negación de sin"),
    ("Abstenerse candidatos sin experiencia.", None, False, "abstenerse"),
    ("No postular sin experiencia.", None, False, "no postular"),
    ("No se requieren conocimientos avanzados", None, False, "ausente"),
    ("Se requiere disponibilidad", 0, True, "estructurado cero"),
    ("Experiencia obligatoria: 2 años", 0, False, "estructurado contradicción"),
    ("Experiencia deseable", 2, False, "estructurado positivo"),
    ("Con o sin experiencia", 2, True, "estructurado alternativa"),
    ("Experiencia de 0 a 2 años", 2, True, "estructurado alternativa rango"),
    ("Experiencia deseable: práctica profesional. Se exige experiencia laboral mínima de 1 año.", None, False, "práctica con otro mínimo"),
    ("Experiencia: al menos seis meses de experiencia. Experiencia deseable: experiencia en el área.", None, False, "meses escritos"),
    ("No se exige experiencia", None, True, "negada"),
    ("Experiencia deseable: 2 años de experiencia no excluyente", None, True, "deseable no excluyente"),
    ("Experiencia requerida: 2 años; se acepta sin experiencia", None, False, "inconsistencia separada"),
    ("Experiencia deseable: práctica profesional y 2 años de experiencia mínima obligatoria", None, False, "práctica otra experiencia"),
    ("Candidatos sin experiencia no pueden postular.", None, False, "negativo invertido"),
    ("Experiencia de a lo menos 2 años. Experiencia deseable: experiencia en el cargo.", None, False, "a lo menos"),
    ("Se aceptan recién egresados sin experiencia laboral. Experiencia profesional de 0 a 2 años.", None, True, "egresado"),
]


def test_filtro_parametrizado_sin_normalizaciones_repetidas():
    where, params = build_ofertas_filters(sin_experiencia=True, solo_activas=False)
    assert where.count("%s") == len(params)
    assert where.count("regexp_split_to_table(") == 1
    assert "CASE WHEN" in where  # se separan cláusulas sólo de candidatas
    assert "o.requisitos, o.requisitos_texto" in where
    assert "o.experiencia_anos = 0" in where
    assert "translate(" not in where
    assert "o.experiencia_anos" not in build_ofertas_filters(sin_experiencia=False)[0]


# Matriz ejecutada en el motor real de PostgreSQL (WASM, sin red ni servidor).
_JS = r"""
const fs = require('fs');
const {PGlite} = require(process.argv[1]);
(async () => {
    const {where, params, rows} = JSON.parse(fs.readFileSync(0, 'utf8'));
    const db = new PGlite();
    const valores = [];
    const tuples = rows.map((row, n) => {
        const i = valores.length;
        valores.push(n, ...row);
        return '(' + ['int','text','text','text','text','int']
            .map((typ, j) => '$' + (i + j + 1) + '::' + typ).join(',') + ')';
    });
    let n = valores.length;
    const consulta = 'SELECT id FROM (VALUES ' + tuples.join(',') + ') '
        + 'AS o(id,cargo,descripcion,requisitos,requisitos_texto,experiencia_anos)'
        + where.replace(/%s/g, () => '$' + (++n));
    const rs = await db.query(consulta, [...valores, ...params]);
    process.stdout.write(JSON.stringify(rs.rows.map(r => r.id)));
    await db.close();
})().catch(e => { console.error(e); process.exit(1); });
"""


def test_regresiones_en_postgresql_aislado():
    modulo = os.environ.get("PGLITE_MODULE")
    if not modulo or not shutil.which("node"):
        pytest.skip("Configura PGLITE_MODULE para ejecutar PostgreSQL en memoria")
    where, params = build_ofertas_filters(sin_experiencia=True, solo_activas=False)
    rows = [("Cargo genérico", "", requisitos, "", anos)
            for requisitos, anos, _, _ in CASOS]
    detalle = [(esperado, caso) for _, _, esperado, caso in CASOS]
    # Mismos textos en distintas columnas: prevalece una exigencia explícita,
    # aunque haya requisitos de otra clase en la columna preferente.
    adicionales = [
        (("Sin experiencia", "", "Experiencia laboral mínima de 2 años.", "", None), False, "cargo vs requisitos"),
        (("Operario(a)", "", "Experiencia deseable: terreno.",
          "Experiencia requerida: 2 años obligatorios.", None), False, "requisitos vs requisitos_texto"),
        (("Cargo", "", "Disponibilidad.", "No se requiere experiencia previa", None), True, "positiva sólo en requisitos_texto"),
        (("Cargo", "Sin experiencia", "", "Experiencia profesional: mínimo 6 meses.", None), False, "descripción vs requisitos_texto"),
        (("Cargo", "No se requiere experiencia previa", "", "", None), True, "positiva sólo en descripción"),
        (("Cargo", None, "", None, None), False, "faltan datos"),
        (("Médico especialista", "", "No se requiere experiencia previa, basta la experiencia adquirida durante la beca de especialidad.", "", None), True, "especialidad no implica experiencia adicional"),
        (("Monitor/a", "", "Otras carreras pertinentes, siempre que la persona acredite experiencia en actividades educativas. Experiencia deseable: trabajo con niños.", "", None), True, "condición para otra carrera"),
    ]
    for fila, esperado, caso in adicionales:
        rows.append(fila)
        detalle.append((esperado, caso))
    salida = subprocess.run(
        ["node", "-e", _JS, modulo],
        input=json.dumps({"where": where, "params": params, "rows": rows}),
        text=True, capture_output=True, timeout=90,
    )
    assert salida.returncode == 0, salida.stderr
    incluidos = set(json.loads(salida.stdout))
    errores = [(caso, esperado, i in incluidos)
               for i, (esperado, caso) in enumerate(detalle) if (i in incluidos) != esperado]
    assert not errores, errores

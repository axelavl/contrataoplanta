'use strict';
const { test } = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const { PGlite } = require('@electric-sql/pglite');
const read = p => fs.readFileSync(path.join(__dirname, '..', p), 'utf8');

test('cierre automático con fecha civil Chile, SQL real PostgreSQL aislado', async () => {
  const base = read('scrapers/base.py').match(/def limpiar_vencidas\(conn\):?[\s\S]*?def generar_reporte/) ||
    read('scrapers/base.py').match(/def limpiar_vencidas\(conn\) -> int:[\s\S]*?def generar_reporte/);
  assert.ok(base);
  const update = base[0].match(/UPDATE ofertas[\s\S]*?(?=\n\s+""")/)[0];
  const schemaFunction = read('db/schema.sql').match(/CREATE OR REPLACE FUNCTION cerrar_ofertas_vencidas\(\)[\s\S]*?\$\$ LANGUAGE plpgsql;/)[0];
  const mig = read('db/migrations_alembic/versions/20270101_0001_cierre_cl.py');
  const hoy = mig.match(/def upgrade\(\) -> None:\s+_replace_function\("([^"]+)"\)/)[1];
  const migFunction = mig.match(/CREATE OR REPLACE FUNCTION cerrar_ofertas_vencidas\(\)[\s\S]*?\$\$ LANGUAGE plpgsql;/)[0].replace('{today_sql}', hoy);
  const db = new PGlite();
  try {
    await db.exec('CREATE TABLE ofertas(id int, activa boolean, fecha_cierre date, actualizada_en timestamptz, fecha_cierre_detectada timestamptz)');
    for (const sessionTz of ['UTC','America/Los_Angeles','Asia/Tokyo']) {
      await db.exec("SET TIME ZONE '" + sessionTz + "'");
      for (const [instant, cierre, esperado] of [
        ['2027-01-01 02:59:59+00','2026-12-31',true],
        ['2027-01-01 03:00:00+00','2026-12-31',false],
        ['2026-07-02 03:59:59+00','2026-07-01',true],
        ['2026-07-02 04:00:00+00','2026-07-01',false],
        ['2026-09-06 03:59:59+00','2026-09-05',true],
        ['2026-09-06 04:00:00+00','2026-09-05',false],
      ]) {
        for (const [sql, esFuncion] of [[update,false],[schemaFunction,true],[migFunction,true]]) {
          await db.exec('TRUNCATE ofertas; INSERT INTO ofertas VALUES (1,true,DATE \''+cierre+'\',NULL,NULL),(2,true,NULL,NULL,NULL),(3,false,DATE \''+cierre+'\',NULL,NULL);');
          // Sustitución solo del reloj, no del predicado ni la zona horaria.
          const frozen = sql.replace(/NOW\(\)/g, "TIMESTAMPTZ '" + instant + "'");
          await db.exec(frozen);
          if (esFuncion) await db.query('SELECT cerrar_ofertas_vencidas()');
          const result = await db.query('SELECT activa FROM ofertas ORDER BY id');
          assert.deepEqual(result.rows.map(r=>r.activa),[esperado,true,false], sessionTz+' '+instant);
        }
      }
    }
  } finally { await db.close(); }
});

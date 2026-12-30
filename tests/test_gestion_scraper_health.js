'use strict';
const test = require('node:test');
const assert = require('node:assert/strict');
const ui = require('../web/gestion-scraper-health.js');

function entry(overrides = {}) {
  return {run_id: 19, marca: '2026-12-30T03:00:00Z', tipo_marca: 'registro_corrida',
    estado: 'positivo', encontradas: 2, guardadas: 0, actualizadas: 2,
    errores: 0, errores_red: null, atribucion: 'nombre_literal', ...overrides};
}
function source(i) {
  const e = entry();
  return {id:i, nombre:'Institución '+i, estado:'positivo', ultimo_intento:e,
    ultimo_exito:e, edad_horas:4, historial:[e], observaciones_en_ventana:1};
}
function fixture() {
  return {modulos:[{...source(1), nombre:'municipios', ambito:'lote_configurado'}],
    fuentes:Array.from({length:51}, (_,i)=>source(i+1)), corridas:[{id:19, registro:'2026-12-30T03:00:00Z'}],
    catalogo_disponible:true, evaluaciones_disponibles:true, corridas_en_ventana:1,
    generado_en:'2026-12-30T04:00:00Z', desde:'2026-12-30T03:00:00Z', hasta:'2026-12-30T03:00:00Z',
    umbral_registro_antiguo_horas:30, extractores_dinamicos:['WordPressScraper']};
}
function docFixture() {
  const nodes = new Map();
  const doc = {getElementById(id) {
    if (!nodes.has(id)) nodes.set(id, {value:'', innerHTML:'',textContent:'',disabled:false});
    return nodes.get(id);
  }};
  doc.getElementById('health-limit').value = '20';
  return doc;
}
test('cero explícito no es desconocido; nominal positivo no se pinta verde', () => {
  assert.equal(ui.number(0), '0');
  assert.equal(ui.number(null), '—');
  assert.match(ui.badge('sin_resultados'), /sin confirmar/);
  assert.match(ui.badge('positivo', true), /pill yellow/);
  assert.doesNotMatch(ui.badge('positivo', true), /pill green/);
});
test('todas las cadenas remotas se escapan al renderizar fuentes', () => {
  const row = source(7);
  row.nombre = '<img src=x onerror=evil()>';
  row.catalogo_estado = '<script>alert(1)</script>';
  row.evaluacion = {decision:'<svg onload=evil()>', disponibilidad:'ok'};
  const html = ui.sourceRow(row);
  assert.doesNotMatch(html, /<img|<script|<svg/);
  assert.match(html, /&lt;img/);
  assert.match(html, /Coincidencia nominal sin ID/);
  assert.match(html, /Registro de corrida/);
});
test('carga una ventana y pagina fuentes sin nuevas solicitudes', async () => {
  const doc = docFixture();
  let calls = [];
  await ui.load(doc, async path => { calls.push(path); return fixture(); });
  assert.deepEqual(calls, ['/scraper-health?limit=20']);
  assert.match(doc.getElementById('health-window').textContent, /1 corridas/);
  assert.match(doc.getElementById('health-sources-tbody').innerHTML, /Institución 50/);
  assert.doesNotMatch(doc.getElementById('health-sources-tbody').innerHTML, /Institución 51/);
  ui.paginate(doc, 1);
  assert.match(doc.getElementById('health-sources-tbody').innerHTML, /Institución 51/);
  doc.getElementById('health-search').value = 'Institución 22';
  ui.filter(doc);
  assert.match(doc.getElementById('health-sources-tbody').innerHTML, /Institución 22/);
  assert.doesNotMatch(doc.getElementById('health-sources-tbody').innerHTML, /Institución 51/);
  assert.equal(calls.length, 1);
});
test('reset al cerrar sesión invalida respuesta pendiente y elimina datos', async () => {
  const doc = docFixture();
  await ui.load(doc, async () => fixture());
  assert.match(doc.getElementById('health-modules-tbody').innerHTML, /municipios/);
  let resolve;
  const pending = ui.load(doc, () => new Promise(r => { resolve = r; }));
  ui.reset(doc);
  resolve(fixture());
  await pending;
  assert.equal(doc.getElementById('health-modules-tbody').innerHTML, '');
  assert.equal(doc.getElementById('health-sources-tbody').innerHTML, '');
});
test('fallo o sesión cambiada no pinta datos antiguos', async () => {
  const doc = docFixture();
  await ui.load(doc, async () => fixture());
  await ui.load(doc, async () => { throw new Error('<secreto>'); });
  assert.equal(doc.getElementById('health-modules-tbody').innerHTML, '');
  assert.match(doc.getElementById('health-window').textContent, /No se pudo/);
  assert.doesNotMatch(doc.getElementById('health-window').textContent, /secreto/);
  await ui.load(doc, async () => fixture(), () => false);
  assert.equal(doc.getElementById('health-modules-tbody').innerHTML, '');
});

test('lote persistente con red no medida no se presenta verde', () => {
  const e = entry({estado:'persistencia_red_no_medida', atribucion:'lote'});
  const row = {...source(1), estado:e.estado, ultimo_intento:e, ultimo_exito:e, historial:[e]};
  const html = ui.moduleRow(row);
  assert.match(html, /pill yellow/);
  assert.doesNotMatch(html, /pill green/);
  assert.match(html, /red no medida/i);
  assert.match(html, /Red no medida o no informada/);
  assert.match(ui.summary({...fixture(), modulos:[row]}), /Persistencia con red no medida/);
});
test('un 401 atrasado no cierra una sesión nueva; el 401 actual sí', async () => {
  const fs = require('node:fs');
  const vm = require('node:vm');
  const src = fs.readFileSync(require.resolve('../web/gestion.js'), 'utf8');
  const code = src.slice(src.indexOf('async function api(endpoint'), src.indexOf('// ── Toast'));
  const ctx = vm.createContext({});
  vm.runInContext("let _creds = {header:'old'}; let logouts=0; let reply; const API_BASE=''; const ADMIN_PATH='x'; function logout(){ logouts++; _creds=null;} function fetch(){return new Promise(r=>{reply=r;});}" + code, ctx);
  const stale = vm.runInContext("api('/scraper-health')", ctx);
  vm.runInContext("_creds={header:'new'}; reply({status:401});", ctx);
  await assert.rejects(stale, /Sesión expirada/);
  assert.equal(vm.runInContext('logouts', ctx), 0);
  assert.equal(vm.runInContext('_creds.header', ctx), 'new');
  const active = vm.runInContext("api('/scraper-health')", ctx);
  vm.runInContext("reply({status:401});", ctx);
  await assert.rejects(active, /Sesión expirada/);
  assert.equal(vm.runInContext('logouts', ctx), 1);
  assert.equal(vm.runInContext('_creds', ctx), null);
});

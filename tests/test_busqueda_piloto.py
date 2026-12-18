"""Prueba del piloto sin conectarse a Railway, Umami ni a un Postgres real."""
import json
import re
import shutil
import sqlite3
import subprocess
from contextlib import contextmanager
from pathlib import Path
from html.parser import HTMLParser

import pytest

from api.services import analitica

ROOT = Path(__file__).resolve().parents[1]


def _node(source, payload=None):
    node = shutil.which("node")
    if not node:
        pytest.skip("La prueba del navegador requiere Node")
    run = subprocess.run(
        [node, "-e", source], cwd=ROOT, input=json.dumps(payload),
        text=True, capture_output=True, timeout=15,
    )
    assert run.returncode == 0, run.stderr
    return json.loads(run.stdout)


def test_busqueda_del_navegador_a_la_tabla(monkeypatch):
    beacons = _node(r"""
const {readFileSync} = require('node:fs');
const vm = require('node:vm');
const sent = [], requests = [];
const window = {};
const document = {querySelector: () => null, getElementById: () => ({})};
const navigator = {sendBeacon: (_, blob) => { sent.push(blob.text()); return true; }};
const context = vm.createContext({
    window, document, navigator, Blob, URLSearchParams,
    location: {hostname: 'localhost', pathname: '/'},
    estado: {pagina: 1, por_pagina: 10, orden: 'recientes', vista_listado: 'vigentes',
        q: 'texto-prueba-que-no-se-guarda', comunas: [], tipos: []},
    fetchApi: () => new Promise((res, rej) => requests.push({res, rej})),
    getOfertaEstado: () => ({key: 'active'}), renderItem: () => '',
    _nuevasBaseline() {}, renderEsqueletos() {}, renderPaginacion() {},
    renderVacio() {}, renderError() {}, _marcarDescripcionesExpandibles() {},
    clearTimeout() {}, _reintentoTimer: 0, _reintentoIntervalo: 0, _reintentosConsecutivos: 0,
    _ofertasPorId: new Map(), isValidHttpUrl: s => typeof s === 'string' && s.startsWith('https://'),
});
vm.runInContext(readFileSync('web/analytics.js', 'utf8'), context);
const app = readFileSync('web/app.js', 'utf8');
function segment(start, end) {
    const i = app.indexOf(start), j = app.indexOf(end, i);
    if (i < 0 || j < 0) throw new Error('No se encontró la función que se prueba');
    return app.slice(i, j);
}
vm.runInContext(segment('let _solicitudOfertas =', '// ── Estadísticas del sidebar') +
    segment('function registrarClicPostular(', 'function _totalClicsSectores('), context);
const grupo = {region: '02', familia: 'admin'};
const aviso = {id: 7, url_oferta: 'https://ejemplo.cl/aviso'};
const load = () => context.cargarOfertas({medicion: grupo});
const ok = (i, total, ofertas) => requests[i].res({ok: true, json: async () => ({total, ofertas})});
(async () => {
    const obsolete = load();
    const latest = load();
    ok(1, 1, [aviso]);
    await latest;
    ok(0, 0, []);
    await obsolete;
    context.registrarClicPostular(aviso, 'https://ejemplo.cl/bases.pdf');
    context.registrarClicPostular(aviso, aviso.url_oferta);
    context.registrarClicPostular(aviso, aviso.url_oferta);
    const empty = load();
    ok(2, 0, []);
    await empty;
    const failed = load();
    requests[3].rej(new Error('offline'));
    await failed;
    console.log(JSON.stringify((await Promise.all(sent)).map(JSON.parse)
        .filter(e => e.evento && e.evento.startsWith('busqueda_'))));
})().catch(e => { console.error(e); process.exitCode = 1; });
""")
    assert [event["evento"] for event in beacons] == [
        "busqueda_con_resultados", "busqueda_click_oficial", "busqueda_sin_resultados",
    ]
    assert {event["path"] for event in beacons} == {"/_medicion/busqueda/02/admin"}
    assert all(set(event) == {"tipo", "evento", "path"} for event in beacons)

    with sqlite3.connect(":memory:") as db:
        db.row_factory = sqlite3.Row
        db.execute("""CREATE TABLE web_eventos (
            tipo TEXT, path TEXT, evento TEXT, oferta_id INTEGER, referrer_host TEXT,
            dispositivo TEXT, sesion TEXT, excluida BOOLEAN, pais TEXT, ciudad TEXT,
            ts TEXT DEFAULT CURRENT_TIMESTAMP
        )""")

        class Cursor:
            def execute(self, sql, params):
                db.execute(sql.replace("%s", "?"), params)

        @contextmanager
        def cursor():
            yield db, Cursor()

        def fetch_all(sql, params):
            if "GROUP BY path ORDER BY intentos" not in sql:
                return []
            compatible = re.sub(
                r"NOW\(\) - make_interval\(days => %s\)",
                "datetime('now', '-' || ? || ' days')", sql,
            )
            return [dict(row) for row in db.execute(compatible, params)]

        monkeypatch.setattr(analitica, "get_cursor", cursor)
        monkeypatch.setattr(analitica, "_ips_excluidas", lambda: {"192.0.2.20"})
        monkeypatch.setattr(analitica, "execute_fetch_one", lambda *_: {})
        monkeypatch.setattr(analitica, "execute_fetch_all", fetch_all)

        def guardar(event, ip="192.0.2.10"):
            return analitica.registrar_evento(
                **event, oferta_id=7, referrer="https://ejemplo.cl/pagina",
                ip=ip, user_agent="Mozilla/5.0", pais="CL", ciudad="Antofagasta",
            )

        for event in beacons:
            assert guardar(event)
        assert guardar(beacons[-1], ip="192.0.2.20")
        assert not guardar({**beacons[-1], "path": "/_medicion/busqueda/02/admin?texto=privado"})
        assert db.execute("""
            SELECT COUNT(*) FROM web_eventos WHERE oferta_id IS NOT NULL OR sesion IS NOT NULL
               OR referrer_host IS NOT NULL OR pais IS NOT NULL OR ciudad IS NOT NULL
        """).fetchone()[0] == 0
        filas = analitica.resumen_interno(dias=14)["busquedas"]
        assert filas == [{
            "region": "Antofagasta", "familia": "Administración y RR.HH.",
            "intentos": 2, "sin_resultados": 1, "clic_oficial": 1,
        }]
        assert analitica.resumen_interno(dias=14, excluir_propias=False)["busquedas"][0]["intentos"] == 3

    html = _node(r"""
const {readFileSync} = require('node:fs');
const vm = require('node:vm');
const rows = JSON.parse(readFileSync(0, 'utf8'));
const js = readFileSync('web/gestion.js', 'utf8');
const root = readFileSync('web/gestion.html', 'utf8');
if (!root.includes('id="an-resultados-busqueda"')) throw new Error('Falta la tabla');
const start = js.indexOf('function renderResultadosBusqueda(');
const end = js.indexOf('function _pctCambio(', start);
const el = {};
vm.runInNewContext(js.slice(start, end) + '\nrenderResultadosBusqueda(rows);', {
  rows, document: {getElementById: () => el}, esc: s => s.replaceAll('&', '&amp;'),
});
console.log(JSON.stringify(el.innerHTML));
""", filas)
    assert "<td>Antofagasta</td>" in html
    assert "<td>2</td><td>1</td><td>1</td>" in html


def test_controles_del_panel_son_html_validos():
    class Controles(HTMLParser):
        def __init__(self):
            super().__init__()
            self.ids = {}
            self.periodo = False
            self.dias = []

        def handle_starttag(self, tag, attrs):
            atributos = dict(attrs)
            if "id" in atributos:
                self.ids[atributos["id"]] = (tag, atributos)
            if tag == "select":
                self.periodo = atributos.get("id") == "an-dias"
            if tag == "option" and self.periodo:
                self.dias.append(atributos.get("value"))

        def handle_endtag(self, tag):
            if tag == "select":
                self.periodo = False

    p = Controles()
    p.feed((ROOT / "web" / "gestion.html").read_text(encoding="utf-8"))
    assert p.ids["tab-estadisticas"][1]["class"] == "tab-panel"
    assert p.ids["an-dias"][1]["data-change"] == "analitica"
    assert p.ids["an-resultados-busqueda"][0] == "tbody"
    assert "14" in p.dias


def test_botones_profesion_miden_la_busqueda_sin_cambiar_el_listado():
    resultado = _node(r"""
const {readFileSync} = require('node:fs');
const vm = require('node:vm');
const sent = [], requests = [];
const window = {};
const elements = new Map();
const chips = {addEventListener: (type, action) => { if (type === 'click') chips.click = action; }};
elements.set('chips-profesion', chips);
elements.set('filtro-region', {options: [
    {value: '', dataset: {}},
    {value: 'Antofagasta', dataset: {codigo: '2'}},
    {value: 'Atacama', dataset: {codigo: '3'}},
], value: 'Atacama'});
for (const id of ['count-num', 'count-sub', 'lista-ofertas']) elements.set(id, {});
const estado = {pagina: 4, por_pagina: 10, orden: 'recientes', vista_listado: 'vigentes',
    region: 'Antofagasta', comunas: [], tipos: []};
const document = {querySelector: () => null, getElementById: id => elements.get(id)};
const navigator = {sendBeacon: (_, blob) => { sent.push(blob.text()); return true; }};
const context = vm.createContext({
    window, document, navigator, Blob, URLSearchParams, estado,
    location: {hostname: 'localhost', pathname: '/'},
    fetchApi: url => new Promise(res => requests.push({url, res})),
    getOfertaEstado: () => ({key: 'active'}), renderItem: () => '',
    _nuevasBaseline() {}, renderEsqueletos() {}, renderPaginacion() {},
    renderVacio() {}, renderVacioDestacadas() {}, renderError() {}, _marcarDescripcionesExpandibles() {},
    clearTimeout() {}, _reintentoTimer: 0, _reintentoIntervalo: 0, _reintentosConsecutivos: 0,
    _ofertasPorId: new Map(), isValidHttpUrl: s => typeof s === 'string' && s.startsWith('https://'),
});
for (const file of ['web/analytics.js', 'web/integracion/profesiones.js']) {
    vm.runInContext(readFileSync(file, 'utf8'), context);
}
context.Profesiones = window.Profesiones;
const app = readFileSync('web/app.js', 'utf8');
function segment(start, end) {
    const i = app.indexOf(start), j = app.indexOf(end, i);
    if (i < 0 || j < 0) throw new Error('No se encontró la función que se prueba');
    return app.slice(i, j);
}
vm.runInContext(segment('let _solicitudOfertas =', '// ── Estadísticas del sidebar') +
    segment('function buscar(', '// Atajos de selección única') +
    segment('function registrarClicPostular(', 'function _totalClicsSectores(') +
    segment('function _initIntegracion(', '// Delegación: abrir la ficha') +
    '\n_initIntegracion();', context);
const aviso = {id: 7, url_oferta: 'https://ejemplo.cl/aviso'};
async function tocar(familia, ofertas) {
    const valor = chips.innerHTML.includes('data-fam="' + familia + '"');
    if (!valor) throw new Error('El botón no existe');
    chips.click({target: {closest: () => ({dataset: {fam: familia}})}});
    const req = requests.at(-1);
    req.res({ok: true, json: async () => ({total: ofertas.length, ofertas})});
    await new Promise(setImmediate);
}
(async () => {
    await tocar('salud', [aviso]);
    context.registrarClicPostular(aviso, 'https://ejemplo.cl/bases.pdf');
    context.registrarClicPostular(aviso, aviso.url_oferta);
    context.registrarClicPostular(aviso, aviso.url_oferta);
    await tocar('all', []);  // queda el filtro regional
    estado.region = '';
    await tocar('all', [aviso]);  // sin ningún criterio
    context.registrarClicPostular(aviso, aviso.url_oferta);
    estado.vista_listado = 'destacadas';
    await tocar('salud', []);
    console.log(JSON.stringify({
        requests: requests.map(r => r.url),
        events: (await Promise.all(sent)).map(JSON.parse).filter(e => e.evento?.startsWith('busqueda_')),
    }));
})().catch(e => { console.error(e); process.exitCode = 1; });
""")
    assert all("pagina=1&" in url for url in resultado["requests"])
    assert "profesion=salud" in resultado["requests"][0]
    assert "region=Antofagasta" in resultado["requests"][0]
    assert "profesion=" not in resultado["requests"][1]
    assert "region=Antofagasta" in resultado["requests"][1]
    assert "destacadas=true" in resultado["requests"][3]
    assert resultado["events"] == [
        {"tipo": "evento", "evento": "busqueda_con_resultados", "path": "/_medicion/busqueda/02/salud"},
        {"tipo": "evento", "evento": "busqueda_click_oficial", "path": "/_medicion/busqueda/02/salud"},
        {"tipo": "evento", "evento": "busqueda_sin_resultados", "path": "/_medicion/busqueda/02/sin-clasificar"},
    ]

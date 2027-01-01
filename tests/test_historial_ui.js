'use strict';
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const vm = require('node:vm');
const source = fs.readFileSync(require.resolve('../web/historial.js'), 'utf8');

const offer = (overrides = {}) => ({id: 42, estado: 'closed', cargo: 'Analista', institucion:'Municipio',
  region:'Antofagasta', tipo_contrato:'contrata', dias_restantes:8, descripcion:'extracto corto',
  url_oferta:'https://example.invalid/avisos/42', url_bases:'https://example.invalid/bases.pdf', ...overrides});
const page = (historial, total = historial.length, paginas = total ? 1 : 0) => ({historial, total, paginas});
const response = (data, status = 200) => ({ok: status >= 200 && status < 300, status, json: async () => data});
const tick = () => new Promise(r => setImmediate(r));

function harness() {
  const nodes = new Map(), pending = [], opened = [], windows = [];
  function node(id) {
    if (!nodes.has(id)) nodes.set(id, {
      value:'', textContent:'', innerHTML:'', style:{}, listeners:{}, options:[{}],
      appendChild(o) { this.options.push(o); }, remove(i) { this.options.splice(i,1); },
      addEventListener(name, fn) { this.listeners[name] = fn; },
    });
    return nodes.get(id);
  }
  const document = {getElementById:node, createElement: () => ({})};
  const window = {location:{hostname:'localhost',origin:'http://localhost'}, scrollTo() {},
    FichaOferta:{abrir(data, ctx){opened.push({data,ctx});}, cerrar() {}},
    richText:{buildSemanticSections(x){return {objetivo:x.descripcion};}},
    open(...args){windows.push(args);}};
  const fetch = url => new Promise((resolve,reject) => pending.push({url,resolve,reject}));
  const ctx = vm.createContext({window, document, fetch, URL, URLSearchParams, alert(){},
    localStorage:{getItem(){return '[]';},setItem(){}}});
  vm.runInContext(source, ctx);
  const run = code => vm.runInContext(code, ctx);
  const req = (fragment, index = 0) => pending.filter(p => p.url.includes(fragment))[index];
  req('/api/regiones').resolve(response([]));
  return {node, pending, opened, windows, run, req};
}

test('contrato historial, total global y q enviado al servidor; paginación', async () => {
  const h = harness();
  h.req('/api/historial').resolve(response(page([offer()],101,3)));
  await tick();
  assert.match(h.node('lista').innerHTML, /Analista/);
  assert.match(h.node('total-label').textContent, /101 concursos/);
  assert.match(h.node('paginacion').innerHTML, /data-pagina="3"/);
  h.node('f-q').value = 'Ingeniería clínica & salud';
  h.node('f-region').value = 'Antofagasta';
  h.node('f-tipo').value = 'contrata';
  h.node('btn-filtrar').listeners.click();
  let u = new URL(h.req('/api/historial',1).url);
  assert.equal(u.searchParams.get('q'), 'Ingeniería clínica & salud');
  assert.equal(u.searchParams.get('region'), 'Antofagasta');
  assert.equal(u.searchParams.get('tipo'), 'contrata');
  assert.equal(u.searchParams.get('pagina'), '1');
  // Coincidencia por descripción no por cargo: no debe filtrarse en el cliente.
  h.req('/api/historial',1).resolve(response(page([offer({cargo:'Profesional'})],101,3)));
  await tick();
  assert.match(h.node('lista').innerHTML, /Profesional/);
  h.run('irPagina(2)');
  u = new URL(h.req('/api/historial',2).url);
  assert.equal(u.searchParams.get('pagina'), '2');
  assert.equal(u.searchParams.get('q'), 'Ingeniería clínica & salud');
});

test('una respuesta anterior no reemplaza una búsqueda nueva; error distinto del vacío', async () => {
  const h = harness();
  h.node('f-q').value = 'nuevo';
  h.run('buscar()');
  h.req('/api/historial',1).resolve(response(page([],0,0)));
  await tick();
  h.req('/api/historial').resolve(response(page([offer()])));
  await tick();
  assert.equal(h.node('total-label').textContent, '0 resultados');
  assert.match(h.node('lista').innerHTML, /No se encontraron/);
  h.run('buscar()');
  h.req('/api/historial',2).resolve(response({ofertas:[],total:0,paginas:0}));
  await tick();
  assert.equal(h.node('total-label').textContent,'Historial no disponible');
  assert.match(h.node('lista').innerHTML,/Reintentar/);
  h.run('buscar()');
  h.req('/api/historial',3).reject(new Error('offline'));
  await tick();
  assert.equal(h.node('total-label').textContent,'Historial no disponible');
});

test('render escapa texto, ID y enlaces; no recupera bases inválidas o genéricas', () => {
  const h = harness();
  const html = h.run(`renderCard({id:'42" onclick="evil()', cargo:'<img src=x onerror=evil()>',
    institucion:'<script>alert(1)</script>', region:'<svg>', tipo_cargo:'<b>',
    fecha_cierre:'<img>', estado:'closed', url_oferta:'javascript:alert(1)',
    url_bases:'https://www.empleospublicos.cl/'})`);
  assert.doesNotMatch(html, /<img|<script|<svg|onclick=|javascript:|href=/);
  assert.match(html, /&lt;img/);
  assert.match(html, /Cerrada/);
  assert.equal(h.run("linksHist({url_oferta:'https://example.invalid/a',url_oferta_valida:false,url_bases:'https://example.invalid/a'}).basesUrl"), null);
  assert.equal(h.run("urlHist('https://user:password@example.invalid/a')"), null);
  assert.equal(h.run("urlHist('data:text/html,test',true)"), null);
  assert.equal(h.run("urlHist('https://example.invalid/a?x=1&y=2',true)"), 'https://example.invalid/a?x=1&y=2');
});

test('ficha consulta detalle completo aunque tarjeta esté en caché, estado cerrado, links y datos estructurados', async () => {
  const h = harness();
  h.req('/api/historial').resolve(response(page([offer()])));
  await tick();
  const button = {dataset:{id:'42'}};
  h.node('lista').listeners.click({target:{closest(sel){return sel === '.hist-detalle' ? button : null;}}});
  const request = h.req('/api/ofertas/42');
  assert.ok(request);
  assert.equal(h.opened.length,0);
  request.resolve(response(offer({descripcion:'Detalle íntegro que no aparecía en el extracto',
    renta_bruta_max:1000000,renta_tipo:'liquida',email_postulacion:'recluta@example.invalid',
    email_consultas:'consulta@example.invalid'})));
  await tick();
  const {data,ctx} = h.opened[0];
  assert.equal(data.id,42); assert.equal(data.estado,'closed'); assert.equal(data.diasRestantes,8);
  assert.equal(data.objetivo,'Detalle íntegro que no aparecía en el extracto');
  assert.match(data.renta,/Hasta/); assert.equal(data.rentaTipo,'liquida');
  assert.equal(data.email,'recluta@example.invalid'); assert.equal(data.emailConsultas,'consulta@example.invalid');
  assert.equal(h.node('cop-plazo-v').textContent,'Postulaciones cerradas');
  assert.match(h.node('cop-apply').textContent,/Ver aviso oficial/);
  ctx.onPostular();
  assert.equal(h.windows[0][0],'https://example.invalid/avisos/42');
});

test('detalle atrasado/error no abre otro aviso ni reemplaza con extracto', async () => {
  const h = harness();
  h.req('/api/historial').resolve(response(page([offer()])));
  await tick();
  h.run('abrirFichaHist(42)'); h.run('abrirFichaHist(43)');
  h.req('/api/ofertas/43').resolve(response(offer({id:43,url_oferta:'javascript:bad',url_bases_valida:false})));
  await tick();
  h.req('/api/ofertas/42').resolve(response(offer()));
  await tick();
  assert.equal(h.opened.length,1);
  assert.equal(h.opened[0].data.id,43);
  assert.equal(h.node('cop-apply').hidden,true);
  h.opened[0].ctx.onPostular(); h.opened[0].ctx.onBases();
  assert.equal(h.windows.length,0);
  h.run('abrirFichaHist(42)'); h.req('/api/ofertas/42',1).resolve(response(null,404));
  await tick();
  assert.equal(h.opened.length,1);
  assert.match(h.node('detalle-estado').textContent,/ya no está disponible/);
  h.run('abrirFichaHist(42)'); h.run('buscar()');
  h.req('/api/ofertas/42',2).resolve(response(offer()));
  await tick();
  assert.equal(h.opened.length,1);
});

// Entrada de usuario real: HTML versionado + scripts compartidos, no red.
test('integración DOM real: click carga detalle y conserva cerrado con fecha futura', async () => {
  const {JSDOM} = require('jsdom');
  const path = require('node:path');
  const read = file => fs.readFileSync(path.join(__dirname, '..', 'web', file), 'utf8');
  const dom = new JSDOM(read('historial.html'), {url:'http://localhost/historial',
    runScripts:'outside-only',pretendToBeVisual:true});
  const w = dom.window, requests = [];
  const o = offer({descripcion:'Objetivo del cargo: Evaluar antecedentes municipales',
    fecha_cierre:'2027-01-12', dias_restantes:10, renta_tipo:'liquida', renta_bruta_max:2000000});
  w.fetch = async url => {
    requests.push(url);
    return response(url.includes('/regiones') ? [] : url.includes('/ofertas/42') ? o :
      page([{...o,descripcion:'extracto'}],51,2));
  };
  w.scrollTo = () => {};
  w.open = () => assert.fail('No abrir enlaces durante QA');
  try {
    for (const file of ['rich-text.js','integracion/profesiones.js','integracion/ficha-oferta.js']) w.eval(read(file));
    w.eval(source);
    await tick();
    assert.match(w.document.getElementById('total-label').textContent,/51 concursos/);
    w.document.querySelector('.hist-detalle').click();
    await tick();
    assert.ok(requests.some(x => x.endsWith('/api/ofertas/42')));
    assert.match(w.document.querySelector('#cop-id').textContent,/42/);
    assert.equal(w.document.querySelector('#cop-plazo-v').textContent,'Postulaciones cerradas');
    assert.match(w.document.querySelector('#cop-apply').textContent,/Ver aviso oficial/);
    assert.match(w.document.querySelector('#cop-body').textContent,/Renta líquida/);
  } finally { dom.window.close(); }
});

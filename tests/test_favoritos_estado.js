'use strict';
const { test } = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const { JSDOM } = require('jsdom');
const WEB = path.join(__dirname, '..', 'web');
const read = p => fs.readFileSync(path.join(WEB, p), 'utf8');
const seed = { id: 42121, cargo: '<img src=x onerror=alert(1)>', institucion: '<b>Org</b>', fecha_cierre: '2027-01-06', region: '<svg onload=alert(1)>', guardado_en: '2026-12-28T12:00:00Z' };
const closed = { ...seed, estado: 'closed', dias_restantes: 5, url_oferta: 'https://example.org/aviso', url_bases: 'https://example.org/bases.pdf' };
const tick = () => new Promise(resolve => setTimeout(resolve, 5));

function setup(page) {
  const dom = new JSDOM(read(page), { url: 'https://example.org/' + page, runScripts: 'outside-only' });
  const w = dom.window;
  const opened = [];
  w.open = (...args) => opened.push(args);
  w.rutaOferta = id => '/oferta/' + id;
  w.eval(read('integracion/ficha-oferta.js'));
  return { dom, w, d: w.document, opened };
}

test('ficha compartida usa estado API, resetea CTA y valida enlaces', () => {
  const { dom, w, d, opened } = setup('favoritos.html');
  const apply = () => d.querySelector('#cop-apply');
  const label = () => d.querySelector('#cop-plazo-v').textContent;
  let postulaciones = 0;
  const fields = { id: 42121, diasRestantes: 5, fechaCierre: '6 de enero de 2027', portalUrl: closed.url_oferta, basesUrl: closed.url_bases };
  w.FichaOferta.abrir({ ...fields, estado: 'closed' }, { onPostular: () => postulaciones++ });
  assert.match(label(), /cerradas según el portal/);
  assert.doesNotMatch(label(), /Cierra en/);
  assert.match(apply().textContent, /Ver aviso oficial/);
  apply().click();
  assert.equal(postulaciones, 0);
  assert.equal(opened[0][0], closed.url_oferta);
  for (const estado of ['upcoming', 'unknown', undefined]) {
    w.FichaOferta.abrir({ ...fields, estado });
    assert.doesNotMatch(apply().textContent, /postulación/);
    assert.doesNotMatch(label(), /Cierra en/);
  }
  w.FichaOferta.abrir({ ...fields, estado: 'active' }, { onPostular: () => postulaciones++ });
  assert.match(label(), /Cierra en 5 días/);
  assert.match(apply().textContent, /postulación/);
  apply().click();
  assert.equal(postulaciones, 1);
  w.FichaOferta.abrir({ ...fields, estado: 'closing_today', diasRestantes: 0 });
  assert.match(label(), /confirma la hora/);
  w.FichaOferta.abrir({ ...fields, estado:'active', portalUrl: 'javascript:alert(1)', basesUrl:'https://www.empleospublicos.cl/index.aspx' });
  assert.equal(apply().disabled, true);
  assert.equal(d.querySelector('#cop-bases').hidden, true);
  w.FichaOferta.abrir({ ...fields, estado:'closed', portalUrl: null, basesUrl: closed.url_bases, email:'evil@example.org" onclick="alert(1)' });
  assert.equal(d.querySelector('#cop-bases').hidden, false);
  assert.equal(d.querySelector('.cop-mail'), null);
  d.querySelector('#cop-bases').click();
  assert.equal(opened.at(-1)[0], closed.url_bases);
  dom.window.close();
});

test('favoritos: GET revalida estado, conserva IDs con 404/red y escapa texto; detalle cerrado no postula', async () => {
  const { dom, w, d, opened } = setup('favoritos.html');
  const stored = [seed, { ...seed, id: 42 }, { ...seed, id: 43 }];
  const key = 'fav_contrataoplanta';
  w.localStorage.setItem(key, JSON.stringify(stored));
  let requests = 0;
  w.fetch = async url => {
    requests++;
    const id = Number(url.split('/').pop());
    await tick();
    if (id === 42) return { ok:false, status:404 };
    if (id === 43) throw new Error('offline');
    return { ok:true, json:async()=>closed };
  };
  w.eval(read('favoritos.js'));
  assert.match(d.querySelector('#favs-grid').textContent, /Estado no confirmado/);
  assert.equal(d.querySelector('#favs-grid img, #favs-grid svg[onload]'), null);
  for (let i=0;i<100 && d.querySelector('#fav-refresh').disabled;i++) await tick();
  assert.equal(requests, 3);
  assert.match(d.querySelector('#fav-card-42121').textContent, /cerradas según el portal/);
  assert.match(d.querySelector('#fav-card-42').textContent, /Aviso no encontrado/);
  assert.match(d.querySelector('#fav-card-43').textContent, /Estado no disponible/);
  assert.deepEqual(JSON.parse(w.localStorage.getItem(key)), stored);
  d.querySelector('[data-fav-detalle="42121"]').click();
  for(let i=0;i<100 && !d.querySelector('#cop-apply');i++) await tick();
  assert.match(d.querySelector('#cop-apply').textContent, /Ver aviso oficial/);
  d.querySelector('#cop-apply').click();
  assert.equal(opened[0][0], closed.url_oferta);
  assert.deepEqual(JSON.parse(w.localStorage.getItem(key)), stored);
  dom.window.close();
});

test('favoritos: lote máximo 50, concurrencia cuatro, siguiente tanda y sin pérdida', async () => {
  const { dom, w, d } = setup('favoritos.html');
  const stored = Array.from({length:55}, (_,i)=>({ ...seed, id:i+1 }));
  w.localStorage.setItem('fav_contrataoplanta', JSON.stringify(stored));
  let count=0, inflight=0, peak=0;
  w.fetch=async url=>{
    count++; peak=Math.max(peak,++inflight); await tick(); inflight--;
    const id=Number(url.split('/').pop());
    return {ok:true,json:async()=>({...closed,id,estado:'upcoming'})};
  };
  w.eval(read('favoritos.js'));
  for(let i=0;i<200 && d.querySelector('#fav-refresh').disabled;i++) await tick();
  assert.equal(count,50); assert.ok(peak<=4);
  assert.match(d.querySelector('#fav-card-55').textContent, /Estado no confirmado/);
  d.querySelector('#fav-refresh').click();
  for(let i=0;i<100 && d.querySelector('#fav-refresh').disabled;i++) await tick();
  assert.equal(count,55);
  assert.match(d.querySelector('#fav-card-55').textContent, /Próximamente/);
  assert.equal(JSON.parse(w.localStorage.getItem('fav_contrataoplanta')).length,55);
  dom.window.close();
});

test('entrada principal: normalizador no convierte un closed con plazo futuro en oferta abierta', async () => {
  const { dom, w, d, opened } = setup('index.html');
  w.matchMedia = () => ({ matches:false, addListener(){}, removeListener(){}, addEventListener(){}, removeEventListener(){} });
  w.IntersectionObserver = class { observe(){} unobserve(){} disconnect(){} };
  w.fetch = async url => ({ ok:true, status:200, json:async()=>String(url).includes('/api/ofertas/42121') ? closed : String(url).includes('/regiones') ? [] : {}, text:async()=>'' });
  w.eval(read('ui-strings.js'));
  w.eval(read('rich-text.js'));
  w.eval(read('app.js'));
  assert.equal(w.normalizarOferta(closed).estado, 'closed');
  assert.equal(w.normalizarOferta({ ...closed, estado: undefined }).estado, 'unknown');
  assert.equal(w.normalizarOferta({ ...closed, url_oferta:'javascript:alert(1)', url_oferta_valida:true }).portalUrl, null);
  w.track = () => { throw Error('No debe registrar postulación al abrir aviso cerrado'); };
  await w.abrirFichaOferta(42121);
  assert.match(d.querySelector('#cop-plazo-v').textContent, /cerradas según el portal/);
  d.querySelector('#cop-apply').click();
  assert.equal(opened[0][0], closed.url_oferta);
  dom.window.close();
});

test('comparador no presenta días de postulación para ofertas cerradas o futuras', async () => {
  const { dom, w, d } = setup('favoritos.html');
  w.eval(read('integracion/comparador.js'));
  w.Comparador.toggle(1); w.Comparador.toggle(2);
  await w.Comparador.abrir({
    fetchOferta: async id => ({ id }),
    normalizar: o => ({ cargo: 'Cargo', estado: o.id === 1 ? 'closed' : 'upcoming', diasRestantes: 5 })
  });
  const plazos = [...d.querySelectorAll('.cop-cmp-plazo')].map(el=>el.textContent);
  assert.match(plazos[0], /cerradas/);
  assert.match(plazos[1], /Próximamente/);
  assert.doesNotMatch(plazos.join(' '), /5 días/);
  dom.window.close();
});

test('activos mezclados: el componente compartido anterior no rompe favoritos/comparador', async () => {
  const { dom, w, d } = setup('favoritos.html');
  delete w.FichaOferta.diasLabel;
  w.eval(read('rich-text.js'));
  w.eval(read('integracion/comparador.js'));
  w.localStorage.setItem('fav_contrataoplanta', JSON.stringify([seed]));
  w.fetch = async () => ({ ok:true, json:async()=>closed });
  w.eval(read('favoritos.js'));
  for(let i=0;i<100 && d.querySelector('#fav-refresh').disabled;i++) await tick();
  assert.match(d.querySelector('#fav-card-42121').textContent, /cerradas según el portal/);
  d.querySelector('[data-fav-detalle="42121"]').click();
  for(let i=0;i<100 && !d.querySelector('#modal').classList.contains('open');i++) await tick();
  assert.match(d.querySelector('#modal-cierre').textContent, /cerradas según el portal/);
  assert.match(d.querySelector('#modal-btn-postular').textContent, /Ver aviso oficial/);
  w.Comparador.toggle(42121); w.Comparador.toggle(42);
  await w.Comparador.abrir({
    fetchOferta: async id => ({ id }),
    normalizar: o => ({ cargo:'Cargo', estado:'closed', diasRestantes:5 })
  });
  assert.match(d.querySelector('.cop-cmp-plazo').textContent, /cerradas según el portal/);
  dom.window.close();
});

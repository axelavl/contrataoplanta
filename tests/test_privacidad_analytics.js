'use strict';
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const vm = require('node:vm');
const web = path.join(__dirname, '..', 'web');
const read = name => fs.readFileSync(path.join(web, name), 'utf8');

function analytics(dnt, configured = true, hasBeacon = true, windowDnt) {
  const calls = { sent: [], scripts: [], umami: [] };
  const window = { doNotTrack: windowDnt, umami: { track: (...args) => calls.umami.push(args) } };
  const document = {
    referrer: 'https://example.org/path',
    querySelector: selector => configured ? {
      getAttribute: () => selector.includes('umami-url') ? 'https://example.invalid/umami.js' : 'test-id'
    } : null,
    createElement: () => ({setAttribute() {}}),
    head: { appendChild: script => calls.scripts.push(script.src) }
  };
  const navigator = {doNotTrack: dnt};
  if (hasBeacon) navigator.sendBeacon = (url, blob) => calls.sent.push({url, body: JSON.parse(blob.parts[0])});
  const fetch = (url, opts) => { calls.sent.push({url, body: JSON.parse(opts.body)}); return Promise.resolve({ok:true}); };
  const context = {window, navigator, document, location:{hostname:'localhost',pathname:'/'},
    Blob: class { constructor(parts){ this.parts=parts; } }, fetch};
  vm.runInNewContext(read('analytics.js'),context);
  window.track('offer-view',{id:7});
  window.trackBusquedaMedida('busqueda_con_resultados',{region:'13',familia:'salud'});
  return calls;
}

test('DNT suppresses own analytics, fallback fetch and external Umami bootstrap/events', () => {
  for (const calls of [analytics('1'),analytics('1',true,false),analytics('yes'),analytics('0',true,true,'1')]) {
    assert.deepEqual(calls, {sent:[],scripts:[],umami:[]});
  }
});
test('without DNT pageview, normal event and private pilot still work', () => {
  for (const hasBeacon of [true,false]) {
    const c = analytics('0',true,hasBeacon);
    assert.equal(c.sent.length,3);
    assert.equal(c.sent[0].body.tipo,'pageview');
    assert.equal(c.sent[1].body.evento,'ver_oferta');
    assert.deepEqual(c.sent[2].body,{tipo:'evento',evento:'busqueda_con_resultados',path:'/_medicion/busqueda/13/salud'});
    assert.equal(c.scripts.length,1);
    assert.equal(c.umami.length,1);
  }
});

async function ads({dnt='0', response={ok:true,json:async()=>({config:{}})}}={}) {
  const scripts = [];
  const calls = [];
  const window={};
  vm.runInNewContext(read('ads-config.js'),{window});
  vm.runInNewContext(read('ads.js'), {
    window,navigator:{doNotTrack:dnt},location:{hostname:'localhost'},
    document:{getElementById:()=>null,createElement:()=>({}),head:{appendChild:s=>scripts.push(s.src)},querySelectorAll:()=>[]},
    fetch:async u=>{calls.push(u);if(response instanceof Error) throw response;return response;}
  });
  await new Promise(resolve=>setImmediate(resolve));
  return {scripts,calls};
}
test('ads respects DNT, explicit off, failed and malformed config', async () => {
  for (const opts of [
    {dnt:'1'},
    {response:{ok:true,json:async()=>({config:{ads_enabled:'0'}})}},
    {response:{ok:false}},
    {response:new Error('network')},
    {response:{ok:true,json:async()=>({wrong:{}})}}
  ]) assert.deepEqual((await ads(opts)).scripts,[]);
});
test('valid empty config keeps the existing default and enabled override supplies the client', async () => {
  const c=await ads();
  assert.equal(c.scripts.length,1);
  assert.match(c.scripts[0],/client=ca-pub-9396873058904461/);
  const override=await ads({response:{ok:true,json:async()=>({config:{ads_enabled:'1',ads_client:'ca-pub-test'}})}});
  assert.match(override.scripts[0],/client=ca-pub-test/);
});
test('all HTML pages with ads bootstrap use a verification meta tag, not direct external loader', () => {
  const pages = fs.readdirSync(web).filter(name=>name.endsWith('.html'));
  let checked=0;
  for(const page of pages) {
    const html=read(page);
    assert.doesNotMatch(html,/<script[^>]+src=["']https:\/\/pagead2\.googlesyndication\.com\/pagead\/js\/adsbygoogle\.js/);
    if (/<script[^>]+src=["'][^"']*ads\.js/.test(html)) {
      checked++;
      assert.match(html,/<meta name="google-adsense-account" content="ca-pub-9396873058904461">/);
    }
  }
  assert.equal(checked,8);
  assert.match(read('ads.txt'),/pub-9396873058904461/);
});

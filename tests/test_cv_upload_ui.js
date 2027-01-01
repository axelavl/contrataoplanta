'use strict';
const {test}=require('node:test');
const assert=require('node:assert/strict');
const fs=require('node:fs');
const path=require('node:path');
const {JSDOM}=require('jsdom');
const WEB=path.join(__dirname,'..','web');
const tick=()=>new Promise(r=>setTimeout(r,10));
const body=(p)=>({ok:true,json:async()=>({perfil:{profesiones:[p]},evaluadas:2,resultados:[]})});

for(const name of ['mi-cv.html','index.html']) test(name+' cancela cargas obsoletas y borra CV y resultados',async()=>{
 const dom=new JSDOM(fs.readFileSync(path.join(WEB,name),'utf8'),{url:'https://example.invalid/'+name,runScripts:'outside-only'});
 try {
  const w=dom.window,doc=w.document;
  w.HTMLElement.prototype.scrollIntoView=()=>{};
  w.HTMLDialogElement.prototype.showModal=function(){this.open=true};
  w.HTMLDialogElement.prototype.close=function(){this.open=false};
  const queue=[];
  // Simula incluso respuestas que llegan pese a abortar: sin ninguna red.
  w.fetch=(url,opts)=>new Promise((resolve,reject)=>queue.push({url,opts,resolve,reject}));
  w.eval(fs.readFileSync(path.join(WEB,'cv-match.js'),'utf8'));
  await tick();
  const form=doc.querySelector('[data-cv-form]'),input=form.querySelector('[data-cv-archivo]'),consent=form.querySelector('[data-cv-consent]'),btn=form.querySelector('[data-cv-btn]'),dest=doc.querySelector(form.dataset.cvDestino),state=form.querySelector('[data-cv-estado]');
  const event=(node,t)=>node.dispatchEvent(new w.Event(t,{bubbles:true,cancelable:true}));
  const file=(name,size=500)=>{Object.defineProperty(input,'files',{configurable:true,value:[new w.File([new Uint8Array(size)],name)]});event(input,'change')};
  const auth=x=>{consent.checked=x;event(consent,'change')};
  const submit=()=>event(form,'submit');
  assert.equal(btn.disabled,true); assert.equal(consent.checked,false);
  file('mal.txt'); assert.equal(btn.disabled,true);
  file('empty.pdf',0); assert.equal(btn.disabled,true);
  file('first.pdf'); assert.equal(btn.disabled,true);
  auth(true); assert.equal(btn.disabled,false);
  submit(); submit(); assert.equal(queue.length,1);assert.equal(btn.disabled,true);
  assert.equal(queue[0].opts.body.get('archivo').name,'first.pdf');
  assert.equal(queue[0].opts.cache,'no-store');
  file('second.pdf'); assert.equal(queue[0].opts.signal.aborted,true);
  assert.equal(dest.hidden,true); assert.equal(dest.textContent,'');
  submit(); assert.equal(queue.length,2);
  queue[1].resolve(body('Perfil Nuevo')); await tick();
  assert.ok(dest.textContent.includes('Perfil Nuevo')); assert.equal(btn.disabled,true);
  queue[0].resolve(body('Perfil Antiguo')); await tick();
  assert.ok(!dest.textContent.includes('Perfil Antiguo')); assert.ok(dest.textContent.includes('Perfil Nuevo'));
  if(name==='index.html'){
   const d=dest.closest('dialog');
   d.close();
   const reabrir=Array.from(form.querySelectorAll('button')).find(b=>b.textContent==='Ver de nuevo mis ofertas sugeridas');
   assert.equal(reabrir.hidden,false); reabrir.click();assert.equal(d.open,true);
   d.close();
  }
  auth(false);
  assert.equal(dest.textContent,'');assert.equal(dest.hidden,true);assert.equal(btn.disabled,true);
  auth(true);submit();assert.equal(queue.length,2); // no archivo retenido tras retirar permiso
  file('third.pdf');submit();assert.equal(queue.length,3);
  const cancel=Array.from(form.querySelectorAll('button')).find(b=>b.textContent==='Cancelar búsqueda');
  assert.equal(cancel.hidden,false);cancel.click();
  assert.equal(queue[2].opts.signal.aborted,true);assert.equal(btn.disabled,true); assert.equal(consent.checked,false);
  queue[2].resolve(body('Anulado'));await tick();assert.equal(dest.textContent,'');
  assert.match(state.textContent,/Cancelamos la búsqueda/);
  file('retry.pdf');auth(true);submit();assert.equal(queue.length,4);
  queue[3].reject(new Error('Failed to fetch'));await tick();
  assert.match(state.textContent,/conectar con el servidor/);assert.equal(btn.disabled,false);
  submit();assert.equal(queue.length,5);queue[4].resolve(body('Reintento'));await tick();
  assert.ok(dest.textContent.includes('Reintento'));
  w.dispatchEvent(new w.Event('pagehide'));assert.equal(dest.textContent,'');assert.equal(consent.checked,false);
 } finally {dom.window.close();}
});

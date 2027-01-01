/* ============================================================================
 * ficha-oferta.js — Ficha (modal) de detalle de oferta para contrata o planta
 * ----------------------------------------------------------------------------
 * - Estructura jerárquica fija: cabecera → motivo de coincidencia → plazo →
 *   resumen → objetivo → requisitos → funciones → condiciones → cómo postular.
 * - OCULTA automáticamente los títulos cuyo dato no existe o llega vacío.
 * - Si la oferta llegó por una búsqueda (palabra clave / profesión / región),
 *   RESALTA en el texto lo que el usuario buscó y explica por qué aparece.
 * Vanilla JS. Expone window.FichaOferta. Requiere profesiones.js (opcional,
 * para resaltar por familia) y estilos.css.
 *
 * Esquema de `oferta` (mapealo desde tu API; los vacíos se ocultan):
 *   {
 *     cargo, institucion, verificada:Boolean, sector, tipo, region, comuna,
 *     jornada, renta:Number|null, fechaPublicacion:String, fechaCierre:String,
 *     estado: 'active'|'closing_today'|'upcoming'|'closed'|'unknown',
 *     diasRestantes:Number|null, portal:String, portalUrl:String, basesUrl:String|null,
 *     objetivo:String|null,
 *     funciones:[String],
 *     requisitos:{ obligatorios:[], formacion:[], experiencia:[],
 *                  especialidades:[], competencias:[], documentos:[], deseables:[] },
 *     condiciones:[String],
 *     comoPostular:[String]
 *   }
 *
 * Uso:
 *   FichaOferta.abrir(oferta, {
 *     query: 'abogada',          // texto que buscó el usuario (opcional)
 *     profesion: 'juridico',     // familia seleccionada (opcional)
 *     region: 'Metropolitana',   // región filtrada (opcional)
 *     onPostular: (oferta) => location.assign(oferta.portalUrl)
 *   });
 * ========================================================================== */
(function (global) {
  'use strict';

  const norm = (s) => (s || '').toString().toLowerCase().normalize('NFD').replace(/[\u0300-\u036f]/g, '').trim();
  const escHtml = (s) => String(s == null ? '' : s)
    .replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;').replace(/"/g, '&quot;').replace(/'/g, '&#39;');
  const escRx = (s) => s.replace(/[.*+?^${}()|[\]\\]/g, '\\$&');
  // Acepta Number (lo formatea) o String ya formateado (lo deja tal cual,
  // p.ej. rangos "$1.200.000 – $1.800.000" o con grado EUS). null => oculta.
  const fmtRenta = (n) => {
    if (n == null) return null;
    if (typeof n === 'string') { const s = n.trim(); return s || null; }
    return isNaN(n) ? null : '$' + Number(n).toLocaleString('es-CL');
  };

  // ── Reconocimiento de correo de contacto ──────────────────────────────
  // Opera sobre el texto ya scrapeado (descripción + requisitos), así sirve
  // para CUALQUIER fuente. Clasifica por contexto: postulación / consultas /
  // contacto, y devuelve el más relevante.
  const _EMAIL_RX = /[a-z0-9._%+\-]+@[a-z0-9.\-]+\.[a-z]{2,}/ig;
  const _HINTS_POST = ['enviar antecedentes', 'remitir postulac', 'recepc', 'postular', 'hacer llegar', 'enviar cv', 'enviar su cv', 'enviar documentos', 'curriculum a', 'cv a', 'antecedentes a'];
  const _HINTS_CONS = ['consulta', 'duda', 'informaci', 'contacto', 'escribir a', 'comunicarse', 'mesa de ayuda'];
  const _normTxt = (s) => (s || '').toString().toLowerCase().normalize('NFD').replace(/[̀-ͯ]/g, '');
  function extraerCorreoOferta(texto) {
    const src = texto || '';
    if (!src) return null;
    const out = [];
    let m;
    _EMAIL_RX.lastIndex = 0;
    while ((m = _EMAIL_RX.exec(src)) !== null) {
      const email = m[0].toLowerCase();
      if (out.some((e) => e.email === email)) continue;
      const ctx = _normTxt(src.slice(Math.max(0, m.index - 90), m.index + email.length + 60));
      let tipo = 'contacto';
      if (_HINTS_POST.some((h) => ctx.indexOf(h) >= 0)) tipo = 'postulacion';
      else if (_HINTS_CONS.some((h) => ctx.indexOf(h) >= 0)) tipo = 'consultas';
      out.push({ email, tipo });
    }
    if (!out.length) return null;
    const orden = { postulacion: 0, consultas: 1, contacto: 2 };
    out.sort((a, b) => orden[a.tipo] - orden[b.tipo]);
    const best = out[0];
    const label = best.tipo === 'postulacion' ? 'Postular por correo'
      : best.tipo === 'consultas' ? 'Consultas'
        : 'Correo de contacto';
    return { email: best.email, tipo: best.tipo, label };
  }
  global.extraerCorreoOferta = extraerCorreoOferta;

  let TERMS = [];
  function hl(text) {
    const out = escHtml(text);
    if (!TERMS.length) return out;
    try {
      const rx = new RegExp('(' + TERMS.map(escRx).join('|') + ')', 'gi');
      return out.replace(rx, '<mark class="cop-hl">$1</mark>');
    } catch (e) { return out; }
  }

  // Humaniza valores de máquina a etiquetas legibles. Nunca debe sobrevivir
  // snake_case en la UI (Parte 1.4). Mapa explícito para los casos conocidos
  // y fallback genérico (guion_bajo → "Palabras Capitalizadas") para el resto.
  var _VALOR_LABELS = {
    codigo_trabajo: 'Código del Trabajo',
    planta: 'Planta', contrata: 'Contrata', honorarios: 'Honorarios',
    suplencia: 'Suplencia', reemplazo: 'Reemplazo', otro: 'Otro',
    no_informa: 'No informa', sin_datos: '', no_aplica: '',
  };
  function humanizarValor(v) {
    if (v == null) return '';
    var s = String(v).trim();
    if (!s) return '';
    var key = s.toLowerCase();
    if (Object.prototype.hasOwnProperty.call(_VALOR_LABELS, key)) return _VALOR_LABELS[key];
    // Fallback: sólo para valores de máquina (con guion bajo o todo minúscula);
    // los textos ya legibles se devuelven tal cual.
    if (s.indexOf('_') !== -1 || s === s.toLowerCase()) {
      return s.replace(/_+/g, ' ').replace(/\s+/g, ' ').trim()
        .replace(/\b\w/g, function (c) { return c.toUpperCase(); });
    }
    return s;
  }

  // --- helpers de bloques (devuelven '' si no hay datos => se ocultan) ---
  const kv = (k, v, isRenta) => v ? `<div class="cop-kv"><div class="cop-kv-k">${k}</div><div class="cop-kv-v${isRenta ? ' is-renta' : ''}">${escHtml(v)}</div></div>` : '';
  const sub = (t, items) => (items && items.length)
    ? `<div class="cop-sub"><h6>${t}</h6><ul class="cop-list">${items.map((x) => `<li>${hl(x)}</li>`).join('')}</ul></div>` : '';
  // Sección abierta por defecto: el cuerpo se muestra completo y solo se recorta
  // (clamp por altura + "Ver más") cuando excede la altura estándar. Antes las
  // secciones nacían colapsadas y parecían vacías (solo el título).
  const sec = (t, items, check) => (items && items.length)
    ? `<div class="cop-sec"><div class="cop-sec-t">${t}</div><div class="cop-sec-body cop-clamp"><ul class="cop-list${check ? ' is-check' : ''}">${items.map((x) => `<li>${hl(x)}</li>`).join('')}</ul></div><button class="cop-desc-toggle" type="button" hidden>Ver más</button></div>` : '';

  const ICONO_VERIF = '<svg viewBox="0 0 24 24" width="14" height="14" fill="currentColor" aria-hidden="true"><path d="M12 2 4 5v6c0 5 3.4 8.5 8 11 4.6-2.5 8-6 8-11V5l-8-3Z" opacity=".22"/><path d="m9.5 12 1.8 1.8 3.4-3.6" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"/></svg>';

  let overlay = null;
  function montar() {
    if (overlay) return;
    overlay = document.createElement('div');
    overlay.className = 'cop-modal-overlay';
    overlay.innerHTML = `
      <div class="cop-modal" role="dialog" aria-modal="true" aria-labelledby="cop-cargo">
        <div class="cop-head">
          <button class="cop-close" type="button" aria-label="Cerrar">✕</button>
          <button class="cop-id-chip" id="cop-id" type="button" hidden title="ID de la oferta — clic para copiar" aria-label="Copiar ID de la oferta"></button>
          <div class="cop-kicker" id="cop-kicker"></div>
          <div class="cop-inst" id="cop-inst"></div>
          <h2 class="cop-cargo" id="cop-cargo"></h2>
          <div class="cop-tags" id="cop-tags"></div>
        </div>
        <div class="cop-why" id="cop-why" hidden></div>
        <div class="cop-plazo" id="cop-plazo">
          <div class="cop-plazo-ic"><svg viewBox="0 0 24 24" width="19" height="19" fill="none" stroke="currentColor" stroke-width="2.2" stroke-linecap="round"><circle cx="12" cy="12" r="9"/><path d="M12 7v5l3 2"/></svg></div>
          <div><div class="cop-plazo-l">Postulaciones</div><div class="cop-plazo-v" id="cop-plazo-v"></div></div>
        </div>
        <div class="cop-body" id="cop-body"></div>
        <div class="cop-actions">
          <button class="cop-apply" id="cop-apply" type="button">Ir al portal de postulación →</button>
          <div class="cop-actions-sec">
            <button class="cop-btn2" id="cop-bases" type="button">Ver bases</button>
            <button class="cop-btn2" id="cop-cmp" type="button" hidden>⇆ Comparar</button>
            <button class="cop-btn2" id="cop-share" type="button">↗ Compartir</button>
            <button class="cop-btn2" id="cop-fav" type="button">♡ Guardar</button>
          </div>
          <p class="cop-portal" id="cop-portal"></p>
        </div>
      </div>`;
    document.body.appendChild(overlay);
    overlay.querySelector('.cop-close').addEventListener('click', cerrar);
    // Copiar el ID de la oferta al portapapeles (mismo gesto que el chip de la
    // tarjeta): útil para pegarlo en el buscador del panel admin.
    overlay.addEventListener('click', (e) => {
      const chip = e.target.closest && e.target.closest('.cop-id-chip');
      if (!chip) return;
      const id = chip.dataset.id || (chip.textContent || '').replace(/^#/, '');
      if (!id) return;
      const _ok = () => {
        const prev = chip.textContent;
        chip.textContent = '¡Copiado!';
        setTimeout(() => { chip.textContent = prev; }, 1200);
      };
      if (navigator.clipboard && navigator.clipboard.writeText) {
        navigator.clipboard.writeText(id).then(_ok).catch(_ok);
      } else { _ok(); }
    });
    overlay.addEventListener('click', (e) => { if (e.target === overlay) cerrar(); });
    // Expandir/contraer texto largo (objetivo) recortado a una altura estándar.
    overlay.addEventListener('click', (e) => {
      const btn = e.target.closest && e.target.closest('.cop-desc-toggle');
      if (!btn) return;
      const sec = btn.closest('.cop-sec');
      const p = sec && sec.querySelector('.cop-clamp');
      if (!p) return;
      const expandida = p.classList.toggle('cop-expandida');
      btn.textContent = expandida ? 'Ver menos' : 'Ver más';
    });
    // Contraer/expandir una sección completa al tocar su título. El chevron
    // (CSS ::after en .cop-sec-t) rota y el cuerpo se oculta vía .is-collapsed.
    const _toggleSec = (titulo) => {
      const sec = titulo.closest('.cop-sec');
      if (!sec) return;
      const colapsada = sec.classList.toggle('is-collapsed');
      titulo.setAttribute('aria-expanded', colapsada ? 'false' : 'true');
    };
    overlay.addEventListener('click', (e) => {
      const titulo = e.target.closest && e.target.closest('.cop-sec-t');
      if (titulo) _toggleSec(titulo);
    });
    overlay.addEventListener('keydown', (e) => {
      if (e.key !== 'Enter' && e.key !== ' ' && e.key !== 'Spacebar') return;
      const titulo = e.target.closest && e.target.closest('.cop-sec-t');
      if (!titulo) return;
      e.preventDefault();
      _toggleSec(titulo);
    });
    document.addEventListener('keydown', (e) => { if (e.key === 'Escape' && overlay.classList.contains('is-open')) cerrar(); });
  }

  // La fecha no acredita que una convocatoria esté abierta. El estado de
  // la API tiene prioridad; sin estado, únicamente se informa el plazo.
  function diasLabel(d, fecha, estadoApi) {
    let estado = 'unknown', txt = 'Estado no confirmado';
    if (estadoApi === 'closed') { estado = 'closed'; txt = 'Postulaciones cerradas según el portal'; }
    else if (estadoApi === 'upcoming') { txt = 'Próximamente · aún no abre postulaciones'; }
    else if (estadoApi === 'closing_today') { estado = 'urg'; txt = 'Cierra hoy · confirma la hora en las bases'; }
    else if (estadoApi === 'active') {
      estado = 'ok';
      if (!Number.isInteger(d) || d < 0) txt = 'Disponible según el portal · confirma el plazo';
      else if (d === 0) { estado = 'urg'; txt = 'Cierra hoy · confirma la hora en las bases'; }
      else if (d === 1) { estado = 'urg'; txt = 'Cierra mañana'; }
      else { estado = d <= 5 ? 'mid' : 'ok'; txt = 'Cierra en ' + d + ' días'; }
    } else if (Number.isInteger(d) && d < 0) {
      txt = 'Fecha informada ya pasada · estado no confirmado';
    }
    if (fecha) txt += ' · Fecha de cierre informada: ' + fecha;
    return { estado, txt };
  }

  function urlHttp(valor) {
    try {
      const url = new URL(valor);
      return (url.protocol === 'https:' || url.protocol === 'http:') && !url.username && !url.password ? url.href : null;
    } catch { return null; }
  }

  function urlBases(valor, portal) {
    const base = urlHttp(valor);
    if (!base || base === urlHttp(portal)) return null;
    const url = new URL(base);
    return ['www.empleospublicos.cl', 'empleospublicos.cl'].includes(url.hostname) &&
      !url.search && ['/', '/index.aspx'].includes(url.pathname.toLowerCase()) ? null : base;
  }

  function abrir(oferta, ctx) {
    montar();
    ctx = ctx || {};

    // términos a resaltar + razones de coincidencia
    TERMS = [];
    const razones = [];
    const q = (ctx.query || '').trim();
    if (q.length >= 2) {
      TERMS.push(q);
      razones.push(['Palabra clave', q]);
      if (global.Profesiones) {
        const fam = global.Profesiones.detectar(q);
        if (fam) TERMS.push.apply(TERMS, global.Profesiones.terminos(fam));
      }
    }
    if (ctx.profesion && global.Profesiones && global.Profesiones.FAMILIAS[ctx.profesion]) {
      TERMS.push.apply(TERMS, global.Profesiones.terminos(ctx.profesion));
      razones.push(['Profesión', global.Profesiones.FAMILIAS[ctx.profesion].label]);
    }
    if (ctx.region) { TERMS.push(ctx.region); razones.push(['Región', ctx.region]); }

    const $ = (id) => overlay.querySelector('#' + id);

    // cabecera
    // ID de la oferta (para identificarla / copiar al panel admin).
    const _ofId = oferta.id != null ? oferta.id : (oferta.ID != null ? oferta.ID : null);
    const _idChip = $('cop-id');
    if (_idChip) {
      if (_ofId != null && _ofId !== '') {
        _idChip.textContent = '#' + _ofId;
        _idChip.dataset.id = String(_ofId);
        _idChip.hidden = false;
      } else {
        _idChip.hidden = true;
      }
    }
    $('cop-kicker').textContent = [oferta.sector, oferta.tipo].filter(Boolean).join(' · ');
    $('cop-inst').innerHTML = hl(oferta.institucion || '') +
      (oferta.verificada ? ` <span class="cop-vf" title="Institución verificada">${ICONO_VERIF}</span>` : '');
    $('cop-cargo').innerHTML = hl(oferta.cargo || '');
    const ubic = [oferta.region, oferta.comuna].filter(Boolean).join(' · ');
    $('cop-tags').innerHTML = [oferta.tipo, ubic, oferta.jornada].filter(Boolean)
      .map((t) => `<span class="cop-tag">${escHtml(t)}</span>`).join('');

    // motivo de coincidencia
    const why = $('cop-why');
    if (razones.length) {
      why.hidden = false;
      why.innerHTML = `<svg viewBox="0 0 24 24" width="16" height="16" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round"><circle cx="12" cy="12" r="9"/><path d="M12 11v5M12 7.5h.01"/></svg>
        <div>Coincide con tu búsqueda: ${razones.map((r) => `<span class="cop-qk">${escHtml(r[1])}</span>`).join(' · ')} — lo resaltamos más abajo.</div>`;
    } else { why.hidden = true; why.innerHTML = ''; }

    // plazo
    const pl = diasLabel(oferta.diasRestantes, oferta.fechaCierre, oferta.estado);
    const mp = $('cop-plazo'); mp.className = 'cop-plazo is-' + pl.estado;
    $('cop-plazo-v').textContent = pl.txt;

    // resumen (oculta lo vacío)
    // Modalidad ya viene humanizada (oferta.tipo); calidad jurídica puede
    // llegar cruda ("codigo_trabajo") → humanizar. 6.4: si ambas coinciden,
    // no repetir el mismo valor en dos campos (mostramos sólo Modalidad).
    const _modalidadLbl = oferta.tipo || '';
    const _calidadLbl = humanizarValor(oferta.calidadJuridica);
    const _calidadMostrar = (_calidadLbl && _calidadLbl.toLowerCase() === String(_modalidadLbl).toLowerCase())
      ? '' : _calidadLbl;
    // 6.5: vacantes 0 → "No especificado" (no "0"); ausente → se oculta.
    const _vacantesLbl = oferta.numeroVacantes === 0 ? 'No especificado'
      : (oferta.numeroVacantes != null ? String(oferta.numeroVacantes) : '');
    const grid = `<div class="cop-grid">
      ${kv(((oferta.rentaTipo || '').toLowerCase() === 'liquida' ? 'Renta líquida' : 'Renta bruta'), fmtRenta(oferta.renta), true)}
      ${kv('Jornada', oferta.jornada)}
      ${kv('Modalidad', _modalidadLbl)}
      ${kv('Calidad jurídica', _calidadMostrar)}
      ${kv('Estamento', humanizarValor(oferta.estamento))}
      ${kv('Vacantes', _vacantesLbl)}
      ${kv('Ubicación', ubic)}
      ${kv('Lugar de desempeño', oferta.lugarDesempenio)}
      ${kv('Publicación', oferta.fechaPublicacion)}
    </div>`;

    const objetivo = oferta.objetivo
      ? `<div class="cop-sec"><div class="cop-sec-t">Objetivo del cargo</div><p class="cop-objetivo cop-clamp">${hl(oferta.objetivo)}</p><button class="cop-desc-toggle" type="button" hidden>Ver más</button></div>` : '';

    // Correo de contacto (reconocido del texto de la oferta).
    const esAbierta = ['active', 'closing_today'].includes(oferta.estado);
    const emailSeguro = (s) => typeof s === 'string' && /^[a-z0-9._%+\-]+@[a-z0-9.\-]+\.[a-z]{2,}$/i.test(s);
    const correoLabel = !esAbierta && /postul/i.test(oferta.emailLabel || '') ? 'Correo informado en el aviso' : (oferta.emailLabel || 'Correo');
    const contacto = emailSeguro(oferta.email)
      ? `<div class="cop-sec cop-contacto"><div class="cop-sec-t">Contacto</div><p class="cop-contacto-p">${escHtml(correoLabel)}: <a class="cop-mail" href="mailto:${escHtml(oferta.email)}">${escHtml(oferta.email)}</a></p>${emailSeguro(oferta.emailConsultas) ? `<p class="cop-contacto-p">Correo de consultas: <a class="cop-mail" href="mailto:${escHtml(oferta.emailConsultas)}">${escHtml(oferta.emailConsultas)}</a></p>` : ''}</div>` : '';

    const rq = oferta.requisitos || {};
    const reqInner = sub('Obligatorios', rq.obligatorios) + sub('Formación', rq.formacion) +
      sub('Experiencia', rq.experiencia) + sub('Licencias y certificaciones', rq.especialidades) +
      sub('Competencias y habilidades', rq.competencias) + sub('Documentos exigidos', rq.documentos) +
      sub('Deseables', rq.deseables);
    // Los subgrupos fluyen en 2 columnas (.cop-subgrid) para reducir la altura.
    const requisitos = reqInner
      ? `<div class="cop-sec"><div class="cop-sec-t">Requisitos para postular</div><div class="cop-sec-body cop-clamp"><div class="cop-subgrid">${reqInner}</div></div><button class="cop-desc-toggle" type="button" hidden>Ver más</button></div>` : '';

    // Parte 6.6 — tabla compacta de renta por región (solo si el backend la
    // entregó parseada; si no, queda el campo "Renta bruta" del grid).
    const _rentaReg = Array.isArray(oferta.rentaRegional) ? oferta.rentaRegional : [];
    const _fmtPesos = (n) => (n == null ? '—' : '$' + Number(n).toLocaleString('es-CL'));
    const _thS = 'padding:6px 8px;border-bottom:1px solid var(--borde,#e5e5e5);color:var(--texto3,#6b7280);font-weight:700;font-size:11px;text-transform:uppercase;letter-spacing:.4px';
    const _tdS = 'padding:6px 8px;border-bottom:1px solid var(--borde,#eee);font-size:13px';
    const rentaTabla = _rentaReg.length
      ? `<div class="cop-sec"><div class="cop-sec-t">Renta por región</div><div class="cop-sec-body cop-clamp">`
        + `<table style="width:100%;border-collapse:collapse;margin-top:4px">`
        + `<thead><tr><th style="${_thS};text-align:left">Región</th><th style="${_thS};text-align:right">Sin bono</th><th style="${_thS};text-align:right">Con bono</th></tr></thead>`
        + `<tbody>` + _rentaReg.map((r) =>
            `<tr><td style="${_tdS}">${escHtml(r.region || '—')}</td>`
            + `<td style="${_tdS};text-align:right">${_fmtPesos(r.sin_bono)}</td>`
            + `<td style="${_tdS};text-align:right">${_fmtPesos(r.con_bono)}</td></tr>`).join('')
        + `</tbody></table></div><button class="cop-desc-toggle" type="button" hidden>Ver más</button></div>`
      : '';

    // Las secciones arrancan ABIERTAS (texto visible): si una excede la altura
    // estándar se recorta con "Ver más" (clamp por altura, se mide tras abrir).
    // El título sigue permitiendo contraer/expandir la sección completa.
    $('cop-body').innerHTML = grid + rentaTabla + contacto + objetivo + requisitos +
      sec('Funciones principales', oferta.funciones, false) +
      sec('Condiciones del cargo', oferta.condiciones, false) +
      sec(esAbierta ? 'Cómo postular' : 'Instrucciones del aviso (referencia)', oferta.comoPostular, true);

    // Cada título de sección es un botón de contraer/expandir (accesible por
    // teclado). El chevron y el ocultamiento del cuerpo los maneja el CSS.
    overlay.querySelectorAll('.cop-sec-t').forEach((titulo) => {
      const sec = titulo.closest('.cop-sec');
      const colapsada = sec && sec.classList.contains('is-collapsed');
      titulo.setAttribute('role', 'button');
      titulo.setAttribute('tabindex', '0');
      titulo.setAttribute('aria-expanded', colapsada ? 'false' : 'true');
    });

    // acciones
    const portalUrl = urlHttp(oferta.portalUrl);
    const basesUrl = urlBases(oferta.basesUrl, portalUrl);
    const aplicar = $('cop-apply');
    aplicar.hidden = false;
    aplicar.disabled = !portalUrl;
    aplicar.style.display = '';
    aplicar.textContent = portalUrl
      ? (esAbierta ? 'Ir al portal de postulación →' : 'Ver aviso oficial ↗')
      : 'Enlace al aviso no disponible';
    aplicar.onclick = portalUrl ? () => {
      if (esAbierta && ctx.onPostular) ctx.onPostular(oferta);
      else window.open(portalUrl, '_blank', 'noopener,noreferrer');
    } : null;
    $('cop-bases').hidden = !basesUrl;
    $('cop-bases').style.display = basesUrl ? '' : 'none';
    $('cop-bases').disabled = !basesUrl;
    $('cop-bases').onclick = basesUrl ? () => (ctx.onBases ? ctx.onBases(oferta) : window.open(basesUrl, '_blank', 'noopener,noreferrer')) : null;
    $('cop-portal').textContent = portalUrl
      ? ('Enlace externo: ' + new URL(portalUrl).hostname + ' · confirma las condiciones en la fuente.')
      : 'Consulta las bases si están disponibles.';
    // Botón guardar: refleja estado inicial (ctx.guardada) y alterna al click.
    let _guardada = !!ctx.guardada;
    const _btnFav = $('cop-fav');
    const _pintarFav = () => {
      _btnFav.innerHTML = _guardada ? '♥ Guardada' : '♡ Guardar';
      _btnFav.classList.toggle('is-activo', _guardada);
    };
    _pintarFav();
    _btnFav.onclick = () => {
      if (ctx.onGuardar) ctx.onGuardar(oferta);
      _guardada = !_guardada;
      _pintarFav();
    };

    // Botón comparar (solo si el host pasó onComparar): alterna agregar/quitar.
    const _btnCmp = $('cop-cmp');
    if (ctx.onComparar) {
      _btnCmp.hidden = false;
      let _cmp = !!ctx.comparando;
      const _pintarCmp = () => {
        _btnCmp.innerHTML = _cmp ? '✓ Comparar oferta' : '⇆ Comparar oferta';
        _btnCmp.classList.toggle('is-activo', _cmp);
      };
      _pintarCmp();
      _btnCmp.onclick = () => {
        // onComparar devuelve el nuevo estado (true=en comparador, false=fuera).
        _cmp = ctx.onComparar(oferta) === true;
        _pintarCmp();
      };
    } else {
      _btnCmp.hidden = true;
    }

    // Compartir: navigator.share nativo o copia el enlace al portapapeles.
    const _btnShare = $('cop-share');
    _btnShare.textContent = '↗ Compartir';
    _btnShare.onclick = () => {
      const url = urlHttp(oferta.shareUrl) || portalUrl || (global.location && global.location.href) || '';
      const titulo = oferta.cargo || 'Oferta de empleo público';
      const texto = titulo + (oferta.institucion ? ' — ' + oferta.institucion : '');
      if (ctx.onCompartir) { ctx.onCompartir(oferta); return; }
      if (global.navigator && global.navigator.share) {
        global.navigator.share({ title: titulo, text: texto, url: url }).catch(function () {});
      } else if (global.navigator && global.navigator.clipboard && url) {
        global.navigator.clipboard.writeText(url).then(function () {
          _btnShare.textContent = '✓ Enlace copiado';
          setTimeout(function () { _btnShare.textContent = '↗ Compartir'; }, 1800);
        }).catch(function () {});
      }
    };

    overlay.classList.add('is-open');
    overlay.scrollTop = 0;
    document.body.style.overflow = 'hidden';

    // Mostrar "Ver más" del objetivo solo si el texto excede el recorte. Se
    // mide ya con el modal visible (is-open) para tener layout real.
    const _objP = overlay.querySelector('.cop-objetivo.cop-clamp');
    const _objBtn = _objP && _objP.parentElement.querySelector('.cop-desc-toggle');
    if (_objP && _objBtn) _objBtn.hidden = _objP.scrollHeight <= _objP.clientHeight + 2;

    // Secciones (funciones, condiciones, cómo postular, requisitos, renta por
    // región): abiertas por defecto. El cuerpo nace con .cop-clamp (recorte por
    // altura); si NO excede la altura estándar se quita el clamp para mostrarlo
    // completo sin degradado; si excede, se deja recortado y aparece "Ver más".
    overlay.querySelectorAll('.cop-sec-body.cop-clamp').forEach((body) => {
      const btn = body.parentElement.querySelector('.cop-desc-toggle');
      const excede = body.scrollHeight > body.clientHeight + 2;
      if (excede) {
        if (btn) btn.hidden = false;
      } else {
        body.classList.remove('cop-clamp');
        if (btn) btn.hidden = true;
      }
    });
  }

  function cerrar() {
    if (!overlay) return;
    overlay.classList.remove('is-open');
    document.body.style.overflow = '';
  }

  global.FichaOferta = { abrir, cerrar, diasLabel, urlHttp, urlBases };
})(window);

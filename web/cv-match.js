// Componente "Buscar ofertas con mi CV" (POST /api/cv/match).
//
// Se monta sobre cualquier <form data-cv-form> que contenga:
//   input[type=file][data-cv-archivo], [data-cv-drop], [data-cv-nombre],
//   input[type=checkbox][data-cv-consent], button[data-cv-btn], [data-cv-estado]
// y el atributo data-cv-destino="#id" con el contenedor donde se pintan el
// perfil y las ofertas. Si el destino está dentro de un <dialog>, se abre
// como ventana (index); si no, se muestra en la página (mi-cv.html).
//
// El archivo se libera al terminar o retirar autorización; los resultados
// permanecen sólo en la página hasta invalidarlos. Todo el texto se
// inserta con textContent (nunca innerHTML con datos de la API).
(function () {
  'use strict';

  var RAILWAY_BACKEND = 'https://contrataoplanta-production.up.railway.app';
  var host = window.location.hostname;
  var esLocal = host === 'localhost' || host === '127.0.0.1' || host === '';
  var forzada = (typeof window.__API_BASE === 'string' ? window.__API_BASE.trim() : '');
  var API_BASE = forzada ? forzada.replace(/\/+$/, '') : (esLocal ? 'http://localhost:8000' : RAILWAY_BACKEND);
  var MAX_BYTES = 5 * 1024 * 1024;
  var ETIQUETA_BANDA = { alta: 'Afinidad alta', media: 'Afinidad media', baja: 'Afinidad baja' };

  function el(tag, cls, texto) {
    var n = document.createElement(tag);
    if (cls) n.className = cls;
    if (texto != null) n.textContent = texto;
    return n;
  }

  function fechaLarga(iso) {
    if (!iso) return '';
    var d = new Date(iso + 'T12:00:00');
    if (isNaN(d)) return '';
    return d.toLocaleDateString('es-CL', { day: 'numeric', month: 'long' });
  }

  function rutaOferta(o) {
    if (typeof window.rutaOferta === 'function') return window.rutaOferta(o.id, o.cargo);
    return '/oferta/' + encodeURIComponent(o.id);
  }

  function pintarPerfil(p) {
    var sec = el('section', 'cv-perfil');
    sec.appendChild(el('h2', 'cv-subtitulo', 'Lo que leímos en tu CV'));
    var dl = el('dl');
    var profesiones = (p.profesiones || []).join(' · ');
    [
      profesiones ? ['Profesión', profesiones] : ['Área', (p.areas || []).join(', ')],
      ['Áreas de trabajo', (p.funciones || []).join(' · ')],
      ['Formación', (p.titulos || []).join(' · ')],
      ['Experiencia', p.anios_experiencia ? '~' + p.anios_experiencia + ' años' : ''],
      ['Región', p.region || ''],
      ['Cargos previos', (p.cargos_previos || []).join(' · ')],
    ].forEach(function (f) {
      dl.appendChild(el('dt', null, f[0]));
      dl.appendChild(el('dd', null, f[1] || 'No detectado'));
    });
    sec.appendChild(dl);
    if (!profesiones) {
      sec.appendChild(el('p', 'cv-perfil-aviso',
        'No identificamos tu profesión en el CV, así que las sugerencias son menos precisas. Escribe tu título completo cerca del inicio (por ejemplo «Técnico en Enfermería de Nivel Superior» o «Ingeniera Comercial»).'));
    }
    sec.appendChild(el('p', 'cv-perfil-nota',
      'Si algo no corresponde, revisa que tu CV indique claramente tu título, tus cargos con sus años (por ejemplo «2019 – actualidad: Analista…») y tu ciudad.'));
    return sec;
  }

  // En el index, la ficha de la oferta se abre ahí mismo (app.js expone
  // abrirModal) y una píldora permite volver a los resultados.
  var pildora = null;
  function volverAResultados(dialog) {
    if (!pildora) {
      pildora = el('button', 'cv-volver', '← Volver a tus ofertas sugeridas');
      pildora.type = 'button';
      pildora.hidden = true;
      document.body.appendChild(pildora);
    }
    pildora.onclick = function () {
      pildora.hidden = true;
      try { if (window.FichaOferta) window.FichaOferta.cerrar(); } catch (e) { /* noop */ }
      try { if (typeof window.cerrarModal === 'function') window.cerrarModal(null, true); } catch (e) { /* noop */ }
      dialog.showModal();
    };
    pildora.hidden = false;
  }

  function enlazarOferta(a, o, destino) {
    var dialog = destino.closest('dialog');
    if (!dialog || typeof window.abrirModal !== 'function') return;
    a.addEventListener('click', function (e) {
      if (e.ctrlKey || e.metaKey || e.shiftKey || e.button === 1) return;  // nueva pestaña
      e.preventDefault();
      dialog.close();
      window.abrirModal(o.id);
      volverAResultados(dialog);
    });
  }

  function pintarResultados(data, destino) {
    var sec = el('section', 'cv-res');
    var res = data.resultados || [];
    sec.appendChild(el('h2', 'cv-subtitulo', 'Ofertas sugeridas'));
    if (res.length) {
      sec.appendChild(el('p', 'cv-res-sub', 'Revisamos ' + data.evaluadas +
        ' ofertas vigentes. Estas son las más afines; confirma siempre los requisitos en las bases antes de postular.'));
      sec.appendChild(el('p', 'cv-leyenda',
        'Afinidad alta: el cargo pide tu profesión y calzan otros requisitos. Media: calce parcial o cargo afín a tu formación. Baja: vale revisarla, pero hay reparos.'));
    }
    var lista = el('ol', 'cv-lista');
    if (!res.length) {
      lista.appendChild(el('li', 'cv-vacio',
        'No encontramos ofertas vigentes con suficiente afinidad. Prueba más adelante (se publican ofertas nuevas a diario) o usa el buscador.'));
    }
    res.forEach(function (r) {
      var o = r.oferta || {};
      var li = el('li', 'cv-item');
      var top = el('div', 'cv-item-top');
      var info = el('div');
      info.appendChild(el('div', 'cv-item-inst', o.institucion || ''));
      var h = el('h3', 'cv-item-cargo');
      var a = el('a', null, o.cargo || 'Oferta');
      a.href = rutaOferta(o);
      enlazarOferta(a, o, destino);
      h.appendChild(a);
      info.appendChild(h);
      top.appendChild(info);
      top.appendChild(el('span', 'cv-banda cv-banda--' + r.banda, ETIQUETA_BANDA[r.banda] || r.banda));
      li.appendChild(top);
      var meta = [o.region, o.tipo_contrato, o.fecha_cierre ? 'Cierra el ' + fechaLarga(o.fecha_cierre) : '']
        .filter(Boolean).join(' · ');
      if (meta) li.appendChild(el('div', 'cv-item-meta', meta));
      var ul = el('ul', 'cv-motivos');
      (r.razones || []).forEach(function (t) { ul.appendChild(el('li', 'si', t)); });
      (r.reparos || []).forEach(function (t) { ul.appendChild(el('li', 'no', t)); });
      li.appendChild(ul);
      lista.appendChild(li);
    });
    sec.appendChild(lista);
    return sec;
  }

  function montar(form) {
    var q = function (s) { return form.querySelector(s); };
    var input = q('[data-cv-archivo]');
    var drop = q('[data-cv-drop]');
    var nombre = q('[data-cv-nombre]');
    var consent = q('[data-cv-consent]');
    var btn = q('[data-cv-btn]');
    var estado = q('[data-cv-estado]');
    var destino = document.querySelector(form.getAttribute('data-cv-destino'));
    var dialog = destino && destino.closest('dialog');
    if (!input || !consent || !btn || !destino) return;
    var archivo = null;
    var generacion = 0;
    var solicitud = null;
    var tieneResultado = false;
    var cancelar = el('button', 'cv-reabrir', 'Cancelar búsqueda');
    cancelar.type = 'button';
    cancelar.hidden = true;
    form.appendChild(cancelar);

    // Tras cerrar la ventana, un botón en el formulario permite reabrirla
    // sin volver a subir el CV.
    var reabrir = null;
    function mostrarReabrir() {
      if (reabrir) { reabrir.hidden = false; return; }
      reabrir = el('button', 'cv-reabrir', 'Ver de nuevo mis ofertas sugeridas');
      reabrir.type = 'button';
      reabrir.addEventListener('click', function () {
        if (!tieneResultado || !consent.checked) return;
        if (pildora) pildora.hidden = true;
        if (!dialog.open) dialog.showModal();
      });
      form.appendChild(reabrir);
    }

    function setEstado(msg, esError) {
      estado.textContent = msg || '';
      estado.classList.toggle('cv-estado--error', !!esError);
    }
    function actualizarBoton() {
      btn.disabled = !!solicitud || !(archivo && consent.checked);
      cancelar.hidden = !solicitud;
      destino.setAttribute('aria-busy', solicitud ? 'true' : 'false');
    }

    function limpiarArchivo() {
      archivo = null;
      input.value = '';
      nombre.textContent = '';
    }

    function invalidar() {
      generacion++;
      if (solicitud && solicitud.controller) solicitud.controller.abort();
      solicitud = null;
      tieneResultado = false;
      if (reabrir) reabrir.hidden = true;
      if (pildora) { pildora.hidden = true; pildora.onclick = null; }
      if (dialog && dialog.open) dialog.close();
      destino.textContent = '';
      destino.hidden = true;
      actualizarBoton();
    }

    function retirar(mensaje) {
      invalidar();
      limpiarArchivo();
      consent.checked = false;
      setEstado(mensaje);
      actualizarBoton();
    }

    // También limpia al navegar fuera: el navegador puede conservar el DOM
    // en la caché de navegación (bfcache) y restaurarlo al volver atrás.
    window.addEventListener('pagehide', function () { retirar(''); });

    cancelar.addEventListener('click', function () {
      retirar('Cancelamos la búsqueda en esta página y quitamos el archivo seleccionado. Si el envío ya llegó al servidor, su procesamiento puede terminar.');
    });

    function elegir(f, desdeInput) {
      invalidar();
      archivo = null;
      if (!desdeInput) input.value = '';
      nombre.textContent = '';
      setEstado('');
      if (f) {
        if (!/\.(pdf|docx)$/i.test(f.name)) {
          setEstado('Formato no soportado: sube un PDF o un Word (.docx).', true);
        } else if (!f.size) {
          setEstado('El archivo está vacío.', true);
        } else if (f.size > MAX_BYTES) {
          setEstado('El archivo supera los 5 MB.', true);
        } else {
          archivo = f;
          nombre.textContent = f.name;
        }
      }
      if (!archivo) input.value = '';
      actualizarBoton();
    }

    input.addEventListener('change', function () { elegir(input.files && input.files[0], true); });
    consent.addEventListener('change', function () {
      if (!consent.checked) {
        retirar('Retiraste la autorización. Quitamos el archivo y los resultados de esta página. Si el envío ya llegó al servidor, su procesamiento puede terminar.');
      } else actualizarBoton();
    });
    if (drop) {
      ['dragenter', 'dragover'].forEach(function (ev) {
        drop.addEventListener(ev, function (e) { e.preventDefault(); drop.classList.add('is-over'); });
      });
      ['dragleave', 'drop'].forEach(function (ev) {
        drop.addEventListener(ev, function (e) { e.preventDefault(); drop.classList.remove('is-over'); });
      });
      drop.addEventListener('drop', function (e) {
        elegir(e.dataTransfer && e.dataTransfer.files && e.dataTransfer.files[0]);
      });
    }

    form.addEventListener('submit', function (e) {
      e.preventDefault();
      if (!archivo || !consent.checked || solicitud) return;
      invalidar();
      var fd = new FormData();
      fd.append('consentimiento', 'true');
      fd.append('archivo', archivo, archivo.name);
      var token = { generation: generacion, controller: typeof AbortController === 'function' ? new AbortController() : null };
      solicitud = token;
      function vigente() { return solicitud === token && generacion === token.generation && consent.checked; }
      actualizarBoton();
      setEstado('Leyendo tu CV y comparándolo con las ofertas vigentes…');
      var opciones = { method: 'POST', body: fd, cache: 'no-store' };
      if (token.controller) opciones.signal = token.controller.signal;

      fetch(API_BASE + '/api/cv/match', opciones)
        .then(function (resp) {
          if (!vigente()) return null;
          return resp.json().catch(function () { return {}; }).then(function (body) {
            if (!resp.ok) {
              var msg = typeof body.detail === 'string' ? body.detail : '';
              if (resp.status === 429) msg = 'Hiciste varias búsquedas seguidas. Espera unos minutos y vuelve a intentarlo.';
              throw new Error(msg || 'No pudimos procesar tu CV. Intenta de nuevo.');
            }
            if (!body.perfil || !Array.isArray(body.resultados)) throw new Error('Respuesta incompleta. Intenta de nuevo.');
            return body;
          });
        })
        .then(function (data) {
          if (!vigente()) return;
          limpiarArchivo();
          tieneResultado = true;
          setEstado('Búsqueda completada. Puedes consultar las ofertas sugeridas.');
          destino.textContent = '';
          destino.appendChild(pintarPerfil(data.perfil || {}));
          destino.appendChild(pintarResultados(data, destino));
          destino.hidden = false;
          if (dialog) mostrarReabrir();
          if (dialog && typeof dialog.showModal === 'function') {
            if (!dialog.open) dialog.showModal();
            dialog.scrollTop = 0;
          } else {
            destino.scrollIntoView({ behavior: 'smooth', block: 'start' });
          }
        })
        .catch(function (err) {
          if (!vigente()) return;
          var msg = err && err.message;
          if (!msg || /Failed to fetch|NetworkError|Load failed/i.test(msg)) {
            msg = 'No pudimos conectar con el servidor. Revisa tu conexión e intenta de nuevo.';
          }
          setEstado(msg, true);
        })
        .finally(function () {
          if (solicitud !== token) return;
          solicitud = null;
          actualizarBoton();
        });
    });
  }

  function montarDialogos() {
    document.querySelectorAll('dialog.cv-dialog').forEach(function (d) {
      d.querySelectorAll('[data-cv-cerrar]').forEach(function (b) {
        b.addEventListener('click', function () { d.close(); });
      });
      // Clic en el fondo (fuera del panel) cierra.
      d.addEventListener('click', function (e) { if (e.target === d) d.close(); });
    });
  }

  function iniciar() {
    document.querySelectorAll('form[data-cv-form]').forEach(montar);
    montarDialogos();
  }
  if (document.readyState === 'loading') document.addEventListener('DOMContentLoaded', iniciar);
  else iniciar();
})();

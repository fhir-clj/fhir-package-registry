// FHIR Package Registry — client behaviour.
//
// The app is server-rendered and navigates through htmx. Everything here exists to
// make the state of a request visible: a top progress bar while anything is in flight,
// a dimmed region while it is being replaced, and a toast when a request fails.

(function () {
  'use strict';

  var inFlight = 0;
  var doneTimer = null;

  function progress() { return document.getElementById('progress'); }

  function startProgress() {
    var bar = progress();
    if (!bar) return;
    clearTimeout(doneTimer);
    if (inFlight++ > 0) return;
    bar.classList.remove('is-done', 'is-loading');
    void bar.offsetWidth; // restart the width transition from zero
    bar.classList.add('is-loading');
  }

  function stopProgress() {
    var bar = progress();
    if (!bar) return;
    inFlight = Math.max(0, inFlight - 1);
    if (inFlight > 0) return;
    bar.classList.remove('is-loading');
    bar.classList.add('is-done');
    doneTimer = setTimeout(function () { bar.classList.remove('is-done'); }, 450);
  }

  function toast(message, detail) {
    var host = document.getElementById('toasts');
    if (!host) return;
    var el = document.createElement('div');
    el.className = 'toast pointer-events-auto flex w-80 items-start gap-3 rounded-md border ' +
      'border-border-error-secondary bg-bg-primary p-3 shadow-dropdown';
    el.setAttribute('role', 'alert');
    var dot = document.createElement('span');
    dot.className = 'mt-1.5 size-2 shrink-0 rounded-full bg-dot-error';
    var body = document.createElement('div');
    body.className = 'min-w-0 flex-1';
    var title = document.createElement('div');
    title.className = 'typo-ui-label text-text-primary';
    title.textContent = message;
    body.appendChild(title);
    if (detail) {
      var sub = document.createElement('div');
      sub.className = 'typo-ui-caption mt-0.5 break-words text-text-secondary';
      sub.textContent = detail;
      body.appendChild(sub);
    }
    el.appendChild(dot);
    el.appendChild(body);
    host.appendChild(el);
    setTimeout(function () { el.remove(); }, 6000);
  }

  function busyTarget(evt) {
    var target = evt.detail && evt.detail.target;
    return target && target !== document.body ? target : null;
  }

  // A preload (see below) is a request htmx starts and the preload extension cancels
  // right after this event, to send it quietly: no progress, no afterRequest.
  function isPreload(evt) {
    var config = evt.detail && evt.detail.requestConfig;
    return !!(config && config.headers && config.headers['HX-Preloaded'] === 'true');
  }

  document.addEventListener('htmx:beforeRequest', function (evt) {
    if (isPreload(evt)) return;
    startProgress();
    var target = busyTarget(evt);
    if (target) target.setAttribute('aria-busy', 'true');
  });

  document.addEventListener('htmx:afterRequest', function (evt) {
    stopProgress();
    var target = busyTarget(evt);
    if (target) target.removeAttribute('aria-busy');
  });

  function sortedQuery(pairs) {
    return pairs.map(function (p) { return p[0] + '=' + p[1]; }).sort().join('&');
  }

  document.addEventListener('htmx:configRequest', function (evt) {
    var params = evt.detail.parameters;
    if (!params || evt.detail.verb !== 'get') return;

    // Drop empty form fields so pushed URLs stay clean (/canonicals?search=foo, not &resource-type=).
    Object.keys(params).forEach(function (key) {
      if (params[key] === '') delete params[key];
    });

    // A search whose results are already on screen is not sent again. Search forms push
    // their URL, so "already on screen" means "same path and query as the address bar".
    // This catches the queued request that fires after typing has already been answered.
    var elt = evt.detail.elt;
    if (elt && elt.getAttribute && elt.getAttribute('role') === 'search' &&
        evt.detail.path === location.pathname) {
      var wanted = sortedQuery(Object.keys(params).map(function (k) { return [k, String(params[k])]; }));
      var shown = sortedQuery(Array.from(new URLSearchParams(location.search).entries()));
      if (wanted === shown) evt.preventDefault();
    }
  });

  // A failed page navigation still shows the server's error page instead of doing nothing.
  document.addEventListener('htmx:beforeSwap', function (evt) {
    var xhr = evt.detail.xhr;
    if (!xhr || xhr.status < 400) return;
    var isHtml = (xhr.getResponseHeader('content-type') || '').indexOf('text/html') >= 0;
    var isPage = evt.detail.target === document.body;
    if (isHtml && isPage) {
      evt.detail.shouldSwap = true;
      evt.detail.isError = false;
    }
  });

  document.addEventListener('htmx:responseError', function (evt) {
    var xhr = evt.detail.xhr;
    toast('Request failed', (xhr.status || '') + ' ' + (xhr.statusText || '') + ' — ' +
      (evt.detail.pathInfo ? evt.detail.pathInfo.requestPath : ''));
  });

  document.addEventListener('htmx:sendError', function () {
    toast('Network error', 'The server could not be reached. Check your connection and try again.');
  });

  document.addEventListener('htmx:timeout', function () {
    toast('Request timed out', 'The server took too long to respond.');
  });

  document.addEventListener('htmx:historyRestore', function () {
    inFlight = 0;
    var bar = progress();
    if (bar) bar.classList.remove('is-loading', 'is-done');
    document.querySelectorAll('[aria-busy]').forEach(function (el) { el.removeAttribute('aria-busy'); });
  });

  // Links to our own pages start loading when the pointer rests on them for 100 ms (or
  // on touch), so the page is on its way before the click. The server lets the browser
  // keep htmx responses for a minute, and the click is answered from that cache.
  // Downloads, new tabs and other sites are left alone.
  function preloadable(a) {
    var href = a.getAttribute('href') || '';
    if (a.hasAttribute('preload') || href === '' || href.charAt(0) === '#') return false;
    if (a.target === '_blank' || a.hasAttribute('download') || a.origin !== location.origin) return false;
    var boost = a.closest('[hx-boost]');
    return !!boost && boost.getAttribute('hx-boost') === 'true';
  }

  // Runs before the preload extension sees the same event, which then picks the links up.
  document.addEventListener('htmx:afterProcessNode', function (evt) {
    var root = evt.target;
    if (!root || !root.querySelectorAll) return;
    var links = Array.from(root.querySelectorAll('a[href]'));
    if (root.matches && root.matches('a[href]')) links.push(root);
    links.forEach(function (a) { if (preloadable(a)) a.setAttribute('preload', 'mouseover'); });
  });

  // "/" focuses the page search, like most registries.
  document.addEventListener('keydown', function (evt) {
    if (evt.key !== '/' || evt.metaKey || evt.ctrlKey || evt.altKey) return;
    var tag = (evt.target.tagName || '').toLowerCase();
    if (tag === 'input' || tag === 'textarea' || tag === 'select' || evt.target.isContentEditable) return;
    var input = document.querySelector('input[type="search"]');
    if (input) { evt.preventDefault(); input.focus(); input.select(); }
  });

  // Copy the text of #id; the button flips to a confirmation for two seconds.
  window.copyCode = function (id, button) {
    var source = document.getElementById(id);
    if (!source || !navigator.clipboard) return;
    navigator.clipboard.writeText(source.innerText).then(function () {
      button.setAttribute('data-copied', 'true');
      setTimeout(function () { button.removeAttribute('data-copied'); }, 2000);
    }, function () {
      toast('Copy failed', 'Your browser blocked clipboard access.');
    });
  };
})();

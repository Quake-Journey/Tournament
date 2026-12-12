'use strict';
module.exports = `
(function () {
  var logo = document.querySelector('[data-qpx-electric-logo]');
  var brand = document.querySelector('.qpx-tour-brand');
  if (!logo || !brand) return;
  var header = brand.closest('header');
  var logoStage = logo.parentElement;
  var finalWords = Array.from(document.querySelectorAll('.qpx-final-word'));
  var DEPART_MS = 1100, ARRIVE_MS = 850, LOGO_TURN_MS = 2300;
  var LOGO_INTERVAL = 22000, WORD_INTERVAL = 12000, FIRST_WORD_DELAY = 5000;
  var ns = 'http://www.w3.org/2000/svg';
  var layer = document.createElementNS(ns, 'svg');
  layer.classList.add('qpx-site-energy');
  layer.setAttribute('aria-hidden', 'true');
  layer.setAttribute('focusable', 'false');
  document.body.appendChild(layer);
  // Persistent corona follows the game shader's external-logo discharge model:
  // nine independent rays, two forks each, two noise scales and staggered life.
  // See intro_logo_external_lightning_ in Q2PRO-X src/refresh/draw.c.
  var corona = document.createElementNS(ns, 'svg');
  corona.classList.add('qpx-site-energy', 'qpx-logo-energy');
  corona.setAttribute('aria-hidden', 'true'); corona.setAttribute('focusable', 'false');
  document.body.appendChild(corona);
  var rays = [], frame = 0, lastFrame = -100, coronaWidth = 0, coronaHeight = 0;
  for (var ray = 0; ray < 9; ray++) {
    var rayGroup = document.createElementNS(ns, 'g');
    var rayPaths = ['halo', 'line', 'core'].map(function (kind) {
      var p = document.createElementNS(ns, 'path'); p.setAttribute('class', 'qpx-energy-' + kind);
      rayGroup.appendChild(p); return p;
    });
    corona.appendChild(rayGroup); rays.push({group:rayGroup, paths:rayPaths});
  }
  var reduced = matchMedia('(prefers-reduced-motion: reduce)');
  var pulseTimer = 0, clearTimer = 0, turnTimer = 0, wordTimer = 0;
  var lastPulse = -1800, lastTurn = -10000, lastWordTurn = FIRST_WORD_DELAY - WORD_INTERVAL, wordIndex = 0;
  var turnUntil = 0, wordUntil = 0;
  var energyPhase = 'arriving', phaseStarted = performance.now(), activeKind = null;
  var displayedRays = [], departingRays = [];
  var logoVisible = true;
  function enabled() { return document.documentElement.dataset.qpxThemeMode !== 'winter' && !document.hidden && !reduced.matches && !document.body.classList.contains('qpx-modal-locked'); }
  function stop() {
    clearTimeout(pulseTimer); clearTimeout(clearTimer); clearTimeout(turnTimer); clearTimeout(wordTimer);
    pulseTimer = clearTimer = turnTimer = wordTimer = 0;
    turnUntil = wordUntil = 0;
    finalWords.forEach(function (word) { word.classList.remove('is-turning'); });
    layer.replaceChildren(); logo.classList.remove('is-turning', 'is-charged');
    cancelAnimationFrame(frame); frame = 0;
    corona.style.visibility = 'hidden'; logo.classList.remove('is-electrified');
    activeKind = null; displayedRays = []; departingRays = [];
    energyPhase = 'arriving'; phaseStarted = performance.now();
  }
  function logoBounds() {
    // offset geometry ignores the CSS 3D rotation, unlike the transformed rect.
    var stage = logoStage.getBoundingClientRect();
    var top = stage.top + logo.offsetTop;
    return {left:stage.left + logo.offsetLeft, top:top, width:logo.offsetWidth,
      height:logo.offsetHeight, bottom:top + logo.offsetHeight};
  }
  function heroVisible(r) {
    return logoVisible && r.bottom > 0 && r.top < innerHeight && (!header || r.top >= header.getBoundingClientRect().bottom);
  }
  function requestTurn(now) {
    if (!enabled() || energyPhase !== 'active' || now < wordUntil || now < turnUntil ||
        now - lastTurn < LOGO_INTERVAL || !heroVisible(logoBounds())) return false;
    lastTurn = now; turnUntil = now + LOGO_TURN_MS;
    logo.classList.add('is-turning');
    turnTimer = setTimeout(function () { logo.classList.remove('is-turning'); turnTimer = 0; }, LOGO_TURN_MS);
    return true;
  }
  function requestWordTurn(now) {
    if (!finalWords.length || !enabled() || now < turnUntil || now < wordUntil ||
        now - lastWordTurn < WORD_INTERVAL || !heroVisible(logoBounds())) return;
    var word = finalWords[wordIndex++ % finalWords.length];
    lastWordTurn = now; wordUntil = now + LOGO_TURN_MS;
    word.classList.add('is-turning');
    wordTimer = setTimeout(function () { word.classList.remove('is-turning'); wordTimer = 0; }, LOGO_TURN_MS);
  }
  function hash(n) { var v = Math.sin(n * 127.1 + 311.7) * 43758.5453; return v - Math.floor(v); }
  function noise(x, salt) { var i = Math.floor(x), f = x - i; return hash(i + salt) * (1 - f) + hash(i + 1 + salt) * f; }
  function smooth(a, b, x) { var v = Math.max(0, Math.min(1, (x - a) / (b - a))); return v * v * (3 - 2 * v); }
  function discharge(cx, cy, rx, ry, angle, reach, t, seed, life, wide, departure) {
    var dx = Math.cos(angle), dy = Math.sin(angle), sx = -dy, sy = dx;
    var edge = 1 / Math.sqrt(dx * dx / (rx * rx) + dy * dy / (ry * ry));
    var head = edge + reach * (.72 + .28 * smooth(0, 1, life));
    var fork = edge + reach * (.34 + .18 * hash(seed * 23));
    var fork2 = edge + reach * (.54 + .10 * hash(seed * 47));
    var sign = seed % 2 < 1 ? -1 : 1;
    var bendScale = wide ? Math.max(1, Math.min(3, reach / 220)) : 1;
    departure = departure || 0;
    var cut = edge + (head - edge) * departure;
    var drift = reach * .14 * departure;
    function jag(along) {
      var distance = along - edge;
      return ((noise(distance * .07 / bendScale + t * 2.7, seed * 71) - .5) * 22 * bendScale
        + (noise(distance * .21 - t * 1.9, seed * 131) - .5) * 10)
        * smooth(0, 20, distance);
    }
    function points(start, end, forkIndex) {
      var count = Math.max(10, Math.min(wide ? 128 : 42, Math.ceil((end - start) / (wide ? 6 : 3)))), d = '';
      var from = Math.max(start, cut);
      if (from >= end) return '';
      function append(along) {
        var off = jag(along);
        if (forkIndex) {
          var split = forkIndex === 1 ? fork : fork2;
          var progress = Math.max(0, along - split);
          off += (forkIndex === 1 ? sign : -sign) * progress * (.35 + .25 * hash(seed * 31));
          off += (noise(progress * .19 + t * 2.1, seed * 193 + forkIndex) - .5) * 9 * smooth(0, 12, progress);
        }
        d += (d ? 'L' : 'M') + (cx + dx * (along + drift) + sx * off).toFixed(1) + ',' + (cy + dy * (along + drift) + sy * off).toFixed(1);
      }
      append(from);
      for (var j = 1; j <= count; j++) {
        var along = start + (end - start) * j / count;
        if (along > from) append(along);
      }
      return d;
    }
    return points(edge, head, 0) + points(fork, head - 7, 1) + points(fork2, head - 15, 2);
  }
  function drawRay(index, state, departure, gain) {
    var d = discharge(state.cx, state.cy, state.rx, state.ry, state.angle, state.reach,
      state.t, state.seed, state.life, state.main, departure);
    rays[index].group.style.opacity = (state.opacity * gain).toFixed(3);
    rays[index].paths.forEach(function (p) { p.setAttribute('d', d); });
  }
  function setEnergyPhase(phase, now) {
    energyPhase = phase; phaseStarted = now;
    corona.setAttribute('data-energy-phase', phase);
  }
  function animateCorona(now) {
    frame = 0;
    if (!enabled()) return;
    frame = requestAnimationFrame(animateCorona);
    if (now - lastFrame < 1000 / 30) return;
    lastFrame = now;
    var r = logoBounds(), main = heroVisible(r);
    if (!main) r = brand.getBoundingClientRect();
    var desiredKind = main ? 'hero' : 'header';
    if (!r.width || r.bottom <= 0 || r.top >= innerHeight) { corona.style.visibility = 'hidden'; return; }
    if (coronaWidth !== innerWidth || coronaHeight !== innerHeight) {
      coronaWidth = innerWidth; coronaHeight = innerHeight;
      corona.setAttribute('viewBox', '0 0 ' + coronaWidth + ' ' + coronaHeight);
    }
    if (!activeKind) { activeKind = desiredKind; setEnergyPhase('arriving', now); }
    var rotating = main && now < turnUntil;
    if ((energyPhase === 'active' || energyPhase === 'arriving') &&
        (activeKind !== desiredKind || rotating)) {
      // Retire precisely the last displayed geometry; scrolling/rotation cannot
      // redirect these rays. A moving cut removes the roots before the tips.
      departingRays = displayedRays.slice(); setEnergyPhase('departing', now);
    }
    if (energyPhase === 'departing') {
      var retreat = smooth(0, DEPART_MS, now - phaseStarted);
      departingRays.forEach(function (state, i) { drawRay(i, state, retreat, 1 - retreat); });
      logo.classList.remove('is-electrified');
      corona.style.visibility = 'visible';
      if (retreat < 1) return;
      setEnergyPhase('waiting', now);
    }
    if (energyPhase === 'waiting') {
      if (rotating) return;
      activeKind = desiredKind; displayedRays = []; departingRays = [];
      setEnergyPhase('arriving', now);
    }
    var gain = energyPhase === 'arriving' ? smooth(0, ARRIVE_MS, now - phaseStarted) : 1;
    if (gain === 1 && energyPhase === 'arriving') setEnergyPhase('active', now);
    corona.setAttribute('data-energy-source', activeKind);
    var cx = r.left + r.width * .5, cy = r.top + (main ? r.height * .53 : 13);
    var rx = Math.max(12, r.width * .49), ry = main ? Math.max(8, r.height * .38) : 10;
    var scale = main ? Math.min(1, r.width / 400) : .35, t = now * .001;
    for (var i = 0; i < rays.length; i++) {
      var seed = i * 13.31 + 4.7, h = hash(seed);
      var angle = (i + .5) / rays.length * Math.PI * 2 + (h - .5) * .14;
      if (main) angle += .045 * Math.sin(t * .32 + i);
      var life = .5 + .5 * Math.sin(t * (2.10 + .23 * h) + i * 2.37);
      var alive = .10 + .90 * smooth(.22, 1, life);
      var reach = (75 + 95 * hash(seed * 17)) * scale;
      if (main) {
        // Extend each hero ray toward its own viewport edge, including the
        // lower page area. Header-logo discharges keep their original radius.
        var dx = Math.cos(angle), dy = Math.sin(angle);
        var edgeX = (dx > 0 ? innerWidth - cx : cx) / Math.max(.0001, Math.abs(dx));
        var edgeY = (dy > 0 ? innerHeight - cy : cy) / Math.max(.0001, Math.abs(dy));
        var logoEdge = 1 / Math.sqrt(dx * dx / (rx * rx) + dy * dy / (ry * ry));
        reach = Math.max(0, Math.min(edgeX, edgeY) - logoEdge) * (1.04 + .12 * hash(seed * 17));
      }
      var state = {cx:cx,cy:cy,rx:rx,ry:ry,angle:angle,reach:reach,t:t,seed:seed,life:life,main:main,
        opacity:alive * (.90 + .10 * Math.sin(t * 11 + i * 11)) * gain};
      displayedRays[i] = state; drawRay(i, state, 0, 1);
    }
    corona.style.visibility = 'visible';
    logo.classList.toggle('is-electrified', main);
  }
  function pathBetween(a, b, roughness) {
    var dx = b.x - a.x, dy = b.y - a.y, length = Math.hypot(dx, dy) || 1;
    var count = Math.max(8, Math.min(40, Math.ceil(length / 15)));
    var d = 'M' + a.x.toFixed(1) + ',' + a.y.toFixed(1);
    for (var i = 1; i <= count; i++) {
      var t = i / count, jitter = i === count ? 0 : (Math.random() - .5) * roughness;
      d += 'L' + (a.x + dx * t - dy / length * jitter).toFixed(1) + ',' + (a.y + dy * t + dx / length * jitter).toFixed(1);
    }
    return d;
  }
  function bolt(group, a, b, roughness) {
    var d = pathBetween(a, b, roughness);
    var dx = b.x - a.x, dy = b.y - a.y;
    [0.38, 0.62].forEach(function (fraction, index) {
      var fork = {x:a.x + dx * fraction, y:a.y + dy * fraction};
      var sign = index ? -1 : 1;
      d += pathBetween(fork, {x:b.x - dy * .27 * sign, y:b.y + dx * .27 * sign}, roughness * .6);
    });
    ['halo', 'line', 'core'].forEach(function (kind) {
      var p = document.createElementNS(ns, 'path'); p.setAttribute('d', d);
      p.setAttribute('class', 'qpx-energy-' + kind); group.appendChild(p);
    });
  }
  function pulse(source, allowTurn) {
    if (!enabled() || energyPhase !== 'active' || performance.now() < turnUntil || performance.now() - lastPulse < 1800) return;
    if (allowTurn && requestTurn(performance.now())) return;
    lastPulse = performance.now();
    var r = source.getBoundingClientRect();
    if (r.bottom < 0 || r.top > innerHeight) return;
    layer.setAttribute('viewBox', '0 0 ' + innerWidth + ' ' + innerHeight);
    var group = document.createElementNS(ns, 'g'); group.setAttribute('class', 'qpx-energy-burst');
    var y = Math.max(8, Math.min(innerHeight - 8, r.top + r.height * .55));
    var left = {x:Math.max(8, r.left + 4), y:y}, right = {x:Math.min(innerWidth - 8, r.right - 4), y:y};
    var endL = {x:Math.max(12, left.x - 85), y:Math.min(innerHeight - 12, y + 45)};
    var endR = {x:Math.min(innerWidth - 12, right.x + 100), y:Math.min(innerHeight - 12, y + 60)};
    bolt(group, left, endL, 25); bolt(group, right, endR, 30);
    layer.replaceChildren(group); logo.classList.add('is-charged');
    clearTimeout(clearTimer);
    clearTimer = setTimeout(function () { layer.replaceChildren(); logo.classList.remove('is-charged'); clearTimer = 0; }, 900);
  }
  function schedule(delay) {
    clearTimeout(pulseTimer);
    if (!enabled()) return;
    pulseTimer = setTimeout(function () {
      pulseTimer = 0;
      var now = performance.now();
      if (now - lastWordTurn >= WORD_INTERVAL) requestWordTurn(now);
      else requestTurn(now);
      schedule(1000);
    }, delay);
  }
  function stateChanged() {
    stop();
    document.documentElement.toggleAttribute('data-qpx-effects-paused', !enabled());
    if (enabled()) { lastFrame = -100; frame = requestAnimationFrame(animateCorona); schedule(2200); }
  }
  if (window.IntersectionObserver) new IntersectionObserver(function (entries) { logoVisible = entries[0].isIntersecting; }, {threshold:.5}).observe(logoStage);
  [logo, brand].forEach(function (el) { el.addEventListener('pointerenter', function () { pulse(el, el === logo); }); });
  document.querySelectorAll('.qpx-docs-cta--release,.qpx-tour-download').forEach(function (button) {
    button.addEventListener('pointerenter', function () { pulse(button, false); });
  });
  document.addEventListener('visibilitychange', stateChanged);
  window.addEventListener('pagehide', stop);
  window.addEventListener('pageshow', stateChanged);
  window.addEventListener('resize', function () { layer.replaceChildren(); });
  reduced.addEventListener('change', stateChanged);
  new MutationObserver(stateChanged).observe(document.documentElement, {attributes:true, attributeFilter:['data-qpx-theme-mode']});
  new MutationObserver(stateChanged).observe(document.body, {attributes:true, attributeFilter:['class']});
  stateChanged();
})();
`;

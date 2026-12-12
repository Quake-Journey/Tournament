'use strict';
module.exports = `
(function () {
  var nav = document.getElementById('qpx-tour-nav');
  if (!nav) return;
  var toggle = document.querySelector('[data-qpx-tour-toggle]');
  var header = document.querySelector('.qpx-tour-header');
  var groups = Array.from(nav.querySelectorAll('details'));
  function closeGroups(except) { groups.forEach(function (g) { if (g !== except) g.open = false; }); }
  function closeNav() { closeGroups(); nav.classList.remove('is-open'); toggle.setAttribute('aria-expanded','false'); }
  groups.forEach(function (group) {
    group.querySelector('summary').addEventListener('click',function () { if (!group.open) closeGroups(group); });
  });
  toggle.addEventListener('click',function () {
    var open = nav.classList.toggle('is-open');
    toggle.setAttribute('aria-expanded',String(open));
    if (!open) closeGroups();
  });
  nav.addEventListener('click',function (event) {
    var target = event.target.closest('a,button');
    if (!target) return;
    closeNav();
  });
  document.addEventListener('click',function (event) { if (!header.contains(event.target)) closeNav(); });
  document.addEventListener('keydown',function (event) {
    if (event.key !== 'Escape') return;
    var openGroup = groups.find(function (g) { return g.open; });
    if (openGroup) { closeGroups(); openGroup.querySelector('summary').focus(); event.preventDefault(); }
    else if (nav.classList.contains('is-open')) { closeNav(); toggle.focus(); event.preventDefault(); }
  });
  header.addEventListener('focusout',function () {
    setTimeout(function () { if (!header.contains(document.activeElement)) closeNav(); },0);
  });
  function measure() {
    // Only the closed header sets the scroll offset; an expanded menu must not move anchors.
    var top = header.querySelector('.qpx-tour-top').getBoundingClientRect().height;
    var wide = window.matchMedia('(min-width:901px)').matches;
    document.documentElement.style.setProperty('--tour-header-height',Math.ceil(top + (wide ? nav.getBoundingClientRect().height : 0) + 1) + 'px');
  }
  if (window.ResizeObserver) new ResizeObserver(measure).observe(header.querySelector('.qpx-tour-top'));
  window.addEventListener('resize',measure); measure();
})();
`;

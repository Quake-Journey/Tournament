(() => {
  const one = selector => document.querySelector(selector);
  const all = selector => Array.from(document.querySelectorAll(selector));
  const menu = one('#hamburger');
  function showMenu(open) {
    menu.setAttribute('aria-expanded', String(open));
    one('#sections').classList.toggle('open', open);
  }
  menu.addEventListener('click', () => showMenu(menu.getAttribute('aria-expanded') !== 'true'));
  document.addEventListener('click', e => { if (!menu.contains(e.target) && !e.target.closest('.appearance')) showMenu(false); });
  document.addEventListener('keydown', e => {
    if (!one("dialog[open]") && e.key === 'Escape' && menu.getAttribute('aria-expanded') === 'true') {
      showMenu(false);
      menu.focus();
    }
  });
  all('.lang a').forEach(a => a.addEventListener('click', () => { a.hash = location.hash; }));
})();

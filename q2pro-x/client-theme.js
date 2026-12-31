'use strict';

const fs = require('node:fs');
const path = require('node:path');
const palette = ['appearance-palette.css','winter.css']
  .map(name => fs.readFileSync(path.join(__dirname,name),'utf8')).join('\n');

function controls(label,theme) {
  const modes = [['winter',label('Новый год','New Year')],['auto',label('Авто','Auto')],['dark',label('Тёмная','Dark')],['light',label('Светлая','Light')]];
  const options = modes.map(([value,name])=>`<option value="${value}"${theme===value?' selected':''}>${name}</option>`).join('');
  return `<label class="qpx-tour-theme"><span>${label('Тема','Theme')}</span><select data-qpx-theme-select aria-label="${label('Тема сайта','Site theme')}">${options}</select></label>`
    + `<button type="button" class="qpx-bells" data-winter-bells aria-pressed="false" aria-label="${label('Новогодние колокольчики','Holiday bells')}" title="${label('Новогодние колокольчики','Holiday bells')}">♫ <span>${label('Колокольчики','Bells')}</span></button>`;
}

// Run in the head to resolve Auto before first paint. Both pages use the
// existing server-side theme cookie, including when a tab resumes from BFCache.
function initTheme() {
  const root = document.documentElement;
  const mq = window.matchMedia && window.matchMedia('(prefers-color-scheme: dark)');
  const modes = ['dark','light','auto','winter'];
  function apply(mode) {
    if (!modes.includes(mode)) return;
    const light = mode === 'light' || (mode === 'auto' && !(mq && mq.matches));
    if (root.dataset.qpxThemeMode !== mode) root.dataset.qpxThemeMode = mode;
    root.dataset.qpxTheme = light ? 'light' : 'dark';
    const meta = document.querySelector('meta[name="theme-color"]');
    if (meta) meta.content = light ? '#f4f7fc' : '#0a0d15';
    document.querySelectorAll('[data-qpx-theme-select]').forEach(s => { s.value = mode; });
  }
  function updateUrl(mode) {
    const url = new URL(location.href);
    if (!url.searchParams.has('theme') || url.searchParams.get('theme') === mode) return;
    url.searchParams.set('theme',mode);
    history.replaceState(history.state,'',url);
  }
  function restore() {
    if (document.hidden) return;
    let saved;
    try { saved = document.cookie.match(/(?:^|;\s*)qpx_theme=(auto|light|dark|winter)(?:;|$)/); } catch (_) {}
    if (saved && saved[1] !== root.dataset.qpxThemeMode) {
      apply(saved[1]);
      updateUrl(saved[1]);
    }
  }
  // Use the cookie as the single source of truth even with side-by-side windows.
  let channel;
  try {
    channel = new BroadcastChannel('qpx-theme');
    channel.onmessage = restore;
  } catch (_) {}
  const systemChanged = () => { if (root.dataset.qpxThemeMode === 'auto') apply('auto'); };
  if (mq && mq.addEventListener) mq.addEventListener('change',systemChanged);
  else if (mq && mq.addListener) mq.addListener(systemChanged);
  apply(root.dataset.qpxThemeMode || 'auto');
  document.addEventListener('change', event => {
    if (!event.target.matches('[data-qpx-theme-select]')) return;
    const mode = event.target.value;
    if (!modes.includes(mode)) return;
    apply(mode);
    try { document.cookie = 'qpx_theme=' + mode + '; Path=/; SameSite=Lax; Max-Age=31536000'; } catch (_) {}
    updateUrl(mode);
    if (channel) channel.postMessage('changed');
  });
  document.addEventListener('visibilitychange',restore);
  window.addEventListener('pageshow', event => { if (event.persisted) restore(); });
}
const bootstrap = '<script>(' + initTheme.toString() + ')();</script>';
module.exports = { controls, bootstrap, palette };

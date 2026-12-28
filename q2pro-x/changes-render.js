'use strict';
const fs = require('fs');
const path = require('path');
const {CSS} = require('./styles');
const {esc, renderPreferenceBootstrap} = require('./render');
const content = require('./content');
const appearance = fs.readFileSync(path.join(__dirname, 'appearance-palette.css'), 'utf8');
module.exports = function renderChanges(theme, lang = 'ru') {
  lang = lang === 'en' ? 'en' : 'ru';
  const label = (ru,en) => lang === 'ru' ? ru : en;
  const groups = require('./final-content.json').changes;
  return '<!doctype html><html lang="' + lang + '" data-qpx-theme-mode="' + theme + '" data-qpx-theme="' + (theme === 'light' ? 'light' : 'dark') + '"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>' + label('История изменений Q2PRO-X','Q2PRO-X change history') + '</title>' + renderPreferenceBootstrap() + '<style>'
    + CSS + appearance
    + '.changes{max-width:900px;margin:0 auto;padding:32px 24px 60px}.changes h1{font-size:34px;line-height:1.2;color:var(--qpx-text-strong);margin:25px 0 12px}.changes h2{font-size:23px;color:var(--qpx-text-strong);margin:38px 0 16px}.changes li{margin:0 0 14px;line-height:1.7}.changes ul{padding-left:22px}.changes nav{display:flex;flex-wrap:wrap;gap:10px 18px;border-bottom:1px solid var(--qpx-border-mid);padding-bottom:20px}.changes .lead{font-size:17px;color:var(--qpx-text-muted)}@media(max-width:450px){.changes{padding:22px 18px}.changes h1{font-size:28px}}'
    + '</style></head><body><main class="changes"><a href="/q2pro-x?lang=' + lang + '" target="_top">← ' + label('К возможностям клиента','Back to client features') + '</a><h1>' + label('История изменений','Change history') + '</h1><p class="lead">Q2PRO-X 1.5 → 1.6.2. ' + label('Возможности и исправления по темам.','Features and fixes by topic.') + '</p><nav aria-label="' + label('Темы изменений','Change topics') + '">'
    + groups.map(g => '<a href="#changes-' + esc(g.id) + '">' + esc(g[lang]) + '</a>').join('')
    + '</nav>' + groups.map(g => '<section id="changes-' + esc(g.id) + '"><h2>' + esc(g[lang]) + '</h2><ul>' + g.items.map(i=>'<li>' + esc(i[lang === 'ru' ? 0 : 1]).replace(/`([^`]+)`/g,'<code>$1</code>') + '</li>').join('') + '</ul></section>').join('')
    + '<p><a href="' + esc(content.docs.Release_Notes[lang].download) + '" download>' + label('Скачать историю изменений в DOCX','Download change history as DOCX') + '</a> · <a href="/q2pro-x/docs-preview/' + lang + '/Q2PRO-X_1.6.2_Release_Notes_' + lang.toUpperCase() + '.html">' + label('Читать руководство','Read the guide') + '</a></p></main></body></html>';
};

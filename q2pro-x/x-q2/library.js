'use strict';

const { esc } = require('../render');
const icon = require('./icons');
const sets = [require('./guides/start.json'), require('./guides/match.json'), require('./guides/practice.json')];
const topics = new Map(sets.flat().map(entry => [entry.id, entry]));
const href = (lang, id) => '/x-q2/guides/' + lang + '/' + id;
// The media route caches documents for an hour. Each beta gets fresh links.
const guideVersion = encodeURIComponent(Object.keys(require('./beta-notes.json'))[0]);
const file = (lang, id) => `/q2pro-x/media/x-q2/docs/${lang}/X-Q2_${id}_${lang.toUpperCase()}.docx?v=${guideVersion}`;
const tr = lang => (ru,en) => lang === 'ru' ? ru : en;

function guideLink(lang, id, label) {
  return `<a class="read" data-guide="${id}" href="${href(lang,id)}">${icon('book')}${esc(label || topics.get(id)[lang].title)}${icon('arrow')}</a>`;
}

function library(lang) {
  const t = tr(lang);
  const titles = [t('Первые шаги','Getting started'), t('Настройка игры','Game settings'), t('Тренировка и демо','Practice and demos')];
  return `<section class="section wrap" id="guides">
    <div class="section-head"><div><div class="eyebrow">${t('База знаний','Knowledge base')}</div>
    <h2>${t('Руководства','Guides')}</h2></div>
    <label class="search">${icon('find')}<input type="search" aria-label="${t('Поиск по руководствам','Search guides')}" placeholder="${t('Найти инструкцию','Search guides')}"></label></div>
    <p class="intro">${t('Читай на сайте или сохрани нужную инструкцию в Word.','Read online or save an individual guide as a Word document.')}</p>
    <div class="shelves">${sets.map((set,i) => `<div class="shelf"><h3>${icon(['book','cross','timing'][i])}${titles[i]}</h3>
      ${set.map(({id,[lang]:g}) => `<div class="topic">
        <a data-guide="${id}" href="${href(lang,id)}"><strong>${esc(g.title)}</strong><span>${esc(g.summary)}</span></a>
        <a class="docx" download href="${file(lang,id)}" aria-label="${t('Скачать','Download')} DOCX · ${esc(g.title)}">${icon('download')}DOCX</a>
      </div>`).join('')}</div>`).join('')}</div>
    <p id="empty" role="status" hidden>${t('Ничего не нашлось. Попробуй другое слово.','No guides found. Try another word.')}</p>
    <dialog id="reader" aria-label="${t('Просмотр руководства','Guide preview')}">
      <div class="reader-tools"><a id="direct" target="_blank" rel="noopener">${icon('external')}${t('В новой вкладке','New tab')}</a>
      <a id="save" download>${icon('download')}${t('Скачать DOCX','Download DOCX')}</a>
      <button class="square" type="button" data-close aria-label="${t('Закрыть','Close')}">${icon('close')}</button></div>
      <iframe title="${t('Руководство X-Q2','X-Q2 guide')}"></iframe>
    </dialog>
  </section>`;
}

function guide(lang,id,preview,mode) {
  const theme = require('../content').resolveTheme(mode);
  const themes = require('../client-theme');
  if (!['ru','en'].includes(lang) || !topics.has(id)) return null;
  const g = topics.get(id)[lang];
  const t = tr(lang);
  const alt = lang === 'en' ? 'ru' : 'en';
  return `<!doctype html><html lang="${lang}" data-qpx-theme-mode="${theme}" data-qpx-theme="${theme==='light'?'light':'dark'}"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
    <title>${esc(g.title)} · X-Q2</title><meta name="description" content="${esc(g.summary)}">
    <link rel="canonical" href="https://q2pro-x.com${href(lang,id)}">
    <link rel="alternate" hreflang="${alt}" href="${href(alt,id)}">
    ${themes.bootstrap}<style>${themes.palette}
    *{box-sizing:border-box}body{margin:0;color:#e3e5e9;background:#13161b;font:17px/1.6 'Segoe UI',sans-serif}
    main,nav{max-width:860px;margin:auto;padding:clamp(20px,5vw,52px)}nav{display:flex;align-items:center;gap:16px;flex-wrap:wrap;padding-bottom:0;font-size:15px}
    a,small,b{color:#ffb15e}a{text-decoration:none;display:inline-flex;align-items:center;gap:7px}a:hover{text-decoration:underline}
    svg{width:18px;height:18px}nav a:first-child{margin-right:auto}small{font-weight:bold;letter-spacing:.13em;text-transform:uppercase}
    h1,h2{text-wrap:balance;color:#fff;line-height:1.15;letter-spacing:-.02em}h1{font-size:clamp(28px,5vw,44px);margin:14px 0}
    h2{font-size:clamp(21px,4vw,25px);display:flex;gap:13px;border-top:1px solid #383d45;padding-top:24px;margin-top:27px}
    h2 b{font-size:.77em;padding-top:.12em;font-variant-numeric:tabular-nums}p{color:#c6cbd3;margin:10px 0}
    ol{padding-left:25px}li{padding-left:5px;margin-bottom:10px;overflow-wrap:anywhere}li::marker{font-weight:bold;color:#ffb15e}
    aside{border-left:3px solid #f59341;padding:14px 18px;background:#23272d;color:#e4e6ea;font-size:16px;overflow-wrap:anywhere}
    html{color-scheme:dark}html[data-qpx-theme="light"]{color-scheme:light}
    body{color:var(--qpx-text);background:var(--qpx-bg-mid)}
    a,small,b,li::marker{color:var(--qpx-link)}
    h1,h2{color:var(--qpx-text-strong)}h2{border-color:var(--qpx-border-mid)}
    p{color:var(--qpx-text-muted)}aside{border-color:var(--qpx-accent);background:var(--qpx-surface-1);color:var(--qpx-text)}
    @media print{body,main *{color:#151c27!important;background:white}nav{display:none}h2{break-after:avoid}li,aside{break-inside:avoid}}
    </style></head><body>
    ${preview ? '' : `<nav><a href="/x-q2?lang=${lang}#guides">${icon('left')}X-Q2 · ${t('Руководства','Guides')}</a><a href="${href(alt,id)}" lang="${alt}">${alt.toUpperCase()}</a>
    <a download href="${file(lang,id)}">${icon('download')}${t('Скачать DOCX','Download DOCX')}</a></nav>`}
    <main><small>X-Q2 &nbsp; / &nbsp; ${t('Руководство','User guide')}</small>
    <h1>${esc(g.title)}</h1><p>${esc(g.summary)}</p>
    ${g.sections.map((s,i) => `<section><h2><b>${String(i+1).padStart(2,'0')}</b>${esc(s.heading)}</h2>
      <ol>${s.steps.map(step => `<li>${esc(step)}</li>`).join('')}</ol>
      ${s.tip ? `<aside>${esc(s.tip)}</aside>` : ''}</section>`).join('')}</main>
    ${preview ? `<script>document.addEventListener('keydown',e=>{if(e.key==='Escape')window.parent.postMessage('close-xq2-guide',location.origin)})</script>` : ''}</body></html>`;
}

module.exports = { tr, guide, library, guideLink };

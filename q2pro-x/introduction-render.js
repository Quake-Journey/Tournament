'use strict';

module.exports = function renderer(c, esc, lang = 'ru') {
  const ru = lang === 'ru';
  const label = (r,e) => ru ? r : e;
  const sections = ru ? c.ruSections : c.enSections;
  const link = (href, label, cls = '') => '<a' + (cls ? ' class="' + cls + '"' : '') + ' href="' + esc(href) + '">' + esc(label) + '</a>';
  const docLink = (key, label) => {
    const d = c.docs[key][lang];
    return '<a href="' + esc(d.preview) + '" data-qpx-doc-card data-preview="' + esc(d.preview) + '" data-download="' + esc(d.download) + '" data-title="' + esc(label) + '">' + esc(label) + '</a>';
  };
  function header(theme) {
    const groups = (ru ? c.ruNavGroups : c.enNavGroups).map(([title, ids]) => '<details class="qpx-tour-group"><summary>' + esc(title) + '</summary><div class="qpx-tour-panel">' + ids.map(id => {
      const s = sections.find(s => s.id === id);
      return link('#' + id, s.title[lang]);
    }).join('') + '</div></details>').join('');
    const options = [['winter',label('Новый год','New Year')],['auto',label('Авто','Auto')],['dark',label('Тёмная','Dark')],['light',label('Светлая','Light')]].map(([value,name]) => '<option value="' + value + '"' + (theme === value ? ' selected' : '') + '>' + name + '</option>').join('');
    return '<a class="qpx-skip" href="#qpx-main">' + label('К содержимому','Skip to content') + '</a><header class="qpx-header qpx-tour-header"><div class="qpx-wrap">'
      + '<div class="qpx-tour-top"><a class="qpx-tour-brand" href="#overview">Q2PRO-X<span>' + label('Quake II от ly','Quake II by ly') + '</span></a>'
      + '<div class="qpx-tour-tools"><a href="' + esc(c.links.telegram) + '" target="_blank" rel="noopener noreferrer">Telegram</a>'
      + link('#docs', label('Руководства','Guides')) + link('#download', label('Скачать','Download'), 'qpx-tour-download')
      + '<label class="qpx-tour-theme"><span>' + label('Тема','Theme') + '</span><select data-qpx-theme-select aria-label="' + label('Тема сайта','Site theme') + '">' + options + '</select></label>'
      + '<button type="button" class="qpx-bells" data-winter-bells aria-pressed="false" title="' + label('Новогодние колокольчики','Holiday bells') + '">♫ <span>' + label('Колокольчики','Bells') + '</span></button>'
      + '<div class="qpx-lang" role="group" aria-label="' + label('Язык','Language') + '"><button class="qpx-lang__btn" data-qpx-lang="ru" aria-pressed="' + ru + '">RU</button><button class="qpx-lang__btn" data-qpx-lang="en" aria-pressed="' + !ru + '">EN</button></div>'
      + '</div><button class="qpx-tour-toggle" data-qpx-tour-toggle aria-controls="qpx-tour-nav" aria-expanded="false">' + label('Разделы','Sections') + ' <span aria-hidden="true">☰</span></button></div>'
      + '<nav class="qpx-tour-nav" id="qpx-tour-nav" aria-label="' + label('Возможности Q2PRO-X','Q2PRO-X features') + '">' + groups
      + '<details class="qpx-tour-group"><summary>' + label('О проекте','About the project') + '</summary><div class="qpx-tour-panel">'
      + docLink('Release_Notes',label('История изменений','Change history')) + link('/q2pro-x/history?lang=' + lang,label('Q2PRO-X: История игры','Q2PRO-X: The Story of the Game'))
      + link('/mapgen?lang=' + lang,label('Редактор карт MAPGEN Studio','MAPGEN Studio map editor')) + link('https://q2pro-x.com/botstats/',label('Статистика ботов','Bot statistics'))
      + link('https://github.com/Quake-Journey/DisplayRest','PC Rest')
      + link('https://github.com/Quake-Journey/FileLens','FileLens')
      + '<button type="button" data-qpx-sources hidden data-qpx-release-open data-qpx-release-title="' + label('Исходники Q2PRO-X','Q2PRO-X source code') + '" data-qpx-release-message="' + esc(c.release.sourcesPopupMessage[lang]) + '">' + label('Исходный код','Source code') + '</button>'
      + '</div></details></nav></div></header>';
  }
  function hero() {
    const h = (ru ? c.introductionRu : c.introductionEn).hero;
    return '<section id="overview" class="qpx-intro"><div class="qpx-wrap">'
      + '<div class="qpx-intro-copy"><p class="qpx-intro-label">' + label('Quake II · Клиент для Windows','Quake II · Windows client') + '</p>'
      + '<div class="qpx-logo-stage"><h1 data-qpx-electric-logo>Q2PRO-X <small>1.6.1</small></h1></div><p class="qpx-intro-final"><span class="qpx-final-word">' + label('Финальный','Final') + '</span> <span class="qpx-final-word">' + label('выпуск','release') + '</span></p>'
      + '<p class="qpx-intro-lead">' + esc(h.subtitle) + '</p><p>' + esc(h.text) + '</p>'
      + '<div class="qpx-intro-actions">' + link('#download',label('Скачать и установить','Download and install'),'qpx-docs-cta qpx-docs-cta--release') + link('#about',label('Возможности клиента','Explore the features'),'qpx-docs-cta') + '</div></div>'
      + '<div class="qpx-winter-scene" aria-hidden="true"></div><nav class="qpx-intro-paths" aria-label="' + label('С чего начать','Where to start') + '">' + h.links.map((l,i) => '<a href="' + esc(l.href) + '"><span class="qpx-intro-number">0' + (i+1) + '</span><span><strong>' + esc(l.title) + '</strong><span>' + esc(l.desc) + '</span></span><span aria-hidden="true">↗</span></a>').join('') + '</nav></div></section>';
  }
  function support() {
    return '<aside class="qj-support qpx-support" aria-labelledby="qpx-support-title">'
      + '<span class="qj-support-brand" aria-hidden="true">Boosty</span><div class="qj-support-copy">'
      + '<h2 class="qj-support-title" id="qpx-support-title">' + label('Поддержать проекты QuakeJourney','Support QuakeJourney projects') + '</h2>'
      + '<p class="qj-support-description">' + label('Подписка на Boosty помогает оплачивать разработку Q2PRO-X, ботов и MAPGEN.','A Boosty subscription helps fund work on Q2PRO-X, the bots and MAPGEN.') + '</p></div>'
      + '<a class="qj-support-link" href="https://boosty.to/quakejourney" target="_blank" rel="noopener noreferrer">' + label('Поддержать на Boosty','Support on Boosty') + '<span aria-hidden="true">↗</span></a></aside>';
  }
  return {header,hero: () => hero() + '<div class="qpx-wrap">' + support() + '</div>'};
};

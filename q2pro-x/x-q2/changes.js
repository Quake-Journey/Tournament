'use strict';

const {esc} = require('../render');
const {tr,guideLink} = require('./library');
const icon = require('./icons');
const features = require('./features');
const notes = require('./beta-notes.json');
const versions = Object.keys(notes); // newest first, including hotfixes released on the same day
const version = id => 'Beta ' + id.replace('-hf',' HF');
const anchor = id => 'beta-' + id.replaceAll('.', '-');
const url = lang => '/x-q2?view=changes&lang=' + lang;

// These screenshots illustrate the features in the current client, not historical builds.
const highlights = {
  '0.8': ['neon-home','video',
    ['30 новых тем и сравнение рендеров','30 new themes and a renderer benchmark'],
    ['Выбери градиент для меню и включи пульсацию логотипа. Когда буквы гаснут, под ними видны шестерни. А в настройках видео теперь можно сравнить Vulkan, WGL и EGL на трёх отрезках одного матча на q2dm1.',
     'Choose a gradient for your menus and turn on the pulsing logo. As the letters fade, gears appear beneath them. In Video settings, compare Vulkan, WGL and EGL on three sections of the same q2dm1 match.']],
  '0.7': ['config-map','transfer',
    ['Карта конфигов и обновлённый HUD','Config map and HUD updates'],
    ['Найди нужную настройку, узнай, какой файл её задаёт, и измени значение прямо в игре. Панель таймеров теперь помещается под оружием и сохраняет своё место при появлении LagHax.',
     'Find a setting, see which file defines it and edit it in game. The timer panel now fits below the weapon bar and stays in place when LagHax appears.'],
    ['В сети автотриксы и автоматические таймеры предметов доступны только там, где они разрешены. Для каждой функции разрешение проверяется отдельно.',
     'Online, automatic tricks and automatic item timers work only where permitted. X-Q2 checks permission for each feature separately on every server.']],
  '0.6': ['latency','video',
    ['Ускоренный Vulkan и адаптивный HUD','Faster Vulkan rendering and a HUD that scales'],
    ['При смене разрешения HUD и оверлеи подстраиваются под экран. В Vulkan ускорили отрисовку и добавили замер от ввода до завершения кадра на GPU.',
     'The HUD and overlays adapt to your resolution. Vulkan draws models more efficiently and measures the time from the last input poll to GPU completion.'],
    ['В Beta 0.6 модуль Frame Warp поставлялся отдельно. С Beta 0.7 он входит в оба архива.',
     'Frame Warp was separate in Beta 0.6. Both packages include it starting with Beta 0.7.']],
  '0.5-hf3': ['arena-hud','hud',
    ['Здоровье, броня и оружие по отдельности','Independent health, armor and weapon panels'],
    ['Каждую панель теперь можно расположить и растянуть по-своему. В Vulkan появились тени моделей, а в статистике перестрелки знак ~ отмечает клиентскую оценку.',
     'Move and resize each panel independently. Vulkan gains model shadows, and a tilde (~) marks client estimates in combat stats.']],
  '0.5-hf2': ['combat','hud',
    ['Чёткий прицел при любом масштабе','Crisper crosshairs at different scales'],
    ['При увеличении растровый прицел сохраняет чёткий край. На пёстром фоне помогает тонкая чёрная обводка с регулируемой прозрачностью.',
     'Bitmap crosshairs retain sharp edges when enlarged. A thin black outline with adjustable opacity helps them stand out against busy backgrounds.']],
  '0.5-hf1': ['bridge','video',
    ['Плавнее при первом появлении предметов','Smoother frames when items appear'],
    ['Значки готовятся при загрузке карты. Исправили ежесекундные рывки при проверке звукового устройства и заменили фрагмент матча для диагностики.',
     'Item icons are prepared as the map loads. This update fixes once-a-second audio device hitches and uses a continuous match segment for diagnostics.']],
  '0.5': ['home','video',
    ['Три прогона на q2dm1 с твоими настройками','Three runs on q2dm1 using your settings'],
    ['Видеобэкенды можно сравнить на одном фрагменте матча. В Vulkan заработал picmip. В меню появились плавные переходы и реакция на курсор.',
     'Compare renderers using the same match segment. Vulkan now respects picmip. Menus gain page transitions and hover effects.']],
  '0.4': ['themes','interface',
    ['100 тем и перевод чата на 11 языков','100 themes and chat translation in 11 languages'],
    ['Подбери палитру для меню и браузеров. Введи /pl в консоли, чтобы перевести сообщение на польский. Исходный язык определится автоматически.',
     'Pick a palette for menus and browsers. Type /pl in the console to translate a message into Polish. The translator detects the source language.']],
  '0.3-hf1': ['hud','hud',
    ['Панель X-Q2 остаётся на экране в OpenTDM','The X-Q2 HUD stays visible in OpenTDM'],
    ['При переподключении и смене команды клиент сохраняет свою панель. Исправлены время матча, боезапас и яркость значков оружия в Vulkan.',
     'The HUD stays in place when you reconnect or switch teams. Fixes cover match time, ammo counts and dark weapon icons in Vulkan.']],
  '0.3': ['globe','interface',
    ['Выбор языка на глобусе','Choose a language on the globe'],
    ['К русскому и английскому добавились сербский, польский, немецкий и упрощённый китайский. Браузер серверов показывает флаги, а Enter сразу запускает подключение.',
     'Serbian, Polish, German and Simplified Chinese join Russian and English. The server browser can show country flags and starts with Connect selected.']],
  '0.2-hf1': ['plasma','visibility',
    ['Своя яркость для каждой группы моделей','Independent brightness for model groups'],
    ['Тела погибших игроков можно сделать темнее, сохранив яркость живых соперников. Исправление действует в WGL, EGL и Vulkan.',
     'Dim fallen players without changing the brightness of live opponents. The fix applies to WGL, EGL and Vulkan.']],
  '0.2': ['surface','transfer',
    ['Первая сборка для тестировщиков','The first build for testers'],
    ['Перенеси настройки Q2PRO-X в отдельный профиль, выбери один из трёх рендеров и проверь видимость предметов в матче с ботами.',
     'Bring your Q2PRO-X settings into a separate profile, choose one of three renderers and test item visibility against bots.']],
};

// Extra frames are loaded only when selected.
const moreShots = {
  '0.8':['gears','neon','renderers','sights'],
  '0.7':['timer-dock','rdm2-bridge','rdm2-mega','rdm2-rail'],
  '0.6':['score','laghax'],
  '0.5-hf3':['mod','server'],
  '0.5-hf2':['pick'],
  '0.5':['console'],
  '0.4':['console','browsers','score'],
  '0.3-hf1':['analysis'],
  '0.3':['server','physics'],
  '0.2':['bots','arena']
};
function gallery(id, image, labels, lang, t) {
  const keys = [image,...(moreShots[id] || [])];
  const media = '/q2pro-x/media/x-q2/';
  const path = key => media + (labels.has(key) ? features.photoKey(key,lang) : key);
  const scene = {bridge:t('На мосту','Bridge'),plasma:t('В коридоре','Hallway'),arena:t('Во дворе','Courtyard')};
  const label = key => esc(labels.get(key) || scene[key]);
  const alt = label(image);
  const expand = t('Увеличить','Enlarge');
  return `<figure>
    <a class="release-shot" href="${path(image)}.jpg" aria-label="${expand} · ${alt}" data-expand="${expand}">
      <img src="${path(image)}-sm.jpg" width="800" height="${labels.has(image)?450:338}" alt="${alt}" loading="${id===versions[0]?'eager':'lazy'}" decoding="async">
      <span class="expand">${icon('expand')}</span>
    </a>
    <figcaption><span aria-live="polite">${alt}</span>${keys.length>1 ? `<span class="frames">${keys.map((key,i)=>
      `<a href="${path(key)}.jpg" title="${label(key)}" aria-label="${label(key)}" aria-current="${!i}">${i+1}</a>`).join('')}</span>`:''}</figcaption>
  </figure>`;
}

function link(lang) {
  const t = tr(lang);
  return `<a class="action changelog" href="${esc(url(lang))}">${icon('history')}<span>${t('История изменений','Release notes')}</span><b>${version(versions[0])}</b>${icon('arrow')}</a>`;
}

function render(lang) {
  const t = tr(lang);
  const date = new Intl.DateTimeFormat(t('ru-RU','en-GB'),{day:'numeric', month:'long',year:'numeric',timeZone:'UTC'});
  const labels = new Map(features(t).flatMap(chapter=>chapter.pictures));
  labels.set('neon-home',t('Пульсация логотипа · Свечение','Logo pulse · Full glow'));
  labels.set('gears',t('Пульсация логотипа · Механизм под буквами','Logo pulse · Gears beneath the letters'));
  labels.set('renderers',t('Сравнение Vulkan, WGL и EGL','Compare Vulkan, WGL and EGL'));
  labels.set('sights',t('Библиотека прицелов','Crosshair library'));
  labels.set('themes',t('100 тем оформления','100 interface themes'));
  const name = t('История изменений','Release notes');
  const current = versions[0];
  const select = versions.slice(1).map(id => `<option value="${anchor(id)}">${version(id)}</option>`).join('');
  const time = id => `<time datetime="${notes[id].date}">${date.format(new Date(notes[id].date))}</time>`;
  function item(id) {
    const [, , headline] = highlights[id];
    const short = notes[id].date.slice(5).split('-').reverse().join('.');
    return `<a href="#${anchor(id)}" title="${esc(t(...headline))}"${id.includes('-hf')?' class="hotfix"':''}><span>${version(id)}</span><time datetime="${notes[id].date}">${short}</time></a>`;
  }
  function article(id,i) {
    const groups = notes[id][lang];
    const [image,guide,headline,intro,caveat] = highlights[id];
    const label = version(id);
    const prev = versions[i+1];
    const tag = id === current ? t('Последний выпуск','Latest release') : id.includes('-hf') ? t('Исправления','Hotfix') : t('Бета-версия','Beta release');
    const data = groups.map(group => `<section class="note-section"><h3>${esc(group.title)}</h3>
      <ul>${group.items.map(text => `<li>${esc(text)}</li>`).join('')}</ul></section>`).join('');
    return `<article class="release" id="${anchor(id)}" aria-labelledby="title-${anchor(id)}" tabindex="-1">
      <div class="release-lead">
        <div class="release-copy">
          <div class="release-meta"><strong>${label}</strong>${time(id)}<small>${tag}</small></div>
          <h2 id="title-${anchor(id)}">${esc(t(...headline))}</h2>
          <p>${esc(t(...intro))}</p>
          ${guideLink(lang,guide,t('Открыть руководство','Read the guide'))}
        </div>
        ${gallery(id,image,labels,lang,t)}
      </div>
      ${caveat ? `<aside class="caveat">${esc(t(...caveat))}</aside>` : ''}
      <div class="since">${prev ? t('Изменения после ','Changes since ') + `<a href="#${anchor(prev)}">${version(prev)}</a>` : t('В первой сборке','In the first build')}</div>
      ${data}
      <div class="neighbors">${prev ? `<a href="#${anchor(prev)}">${icon('left')} ${version(prev)}</a>`:''}
      ${i ? `<a class="newer" href="#${anchor(versions[i-1])}">${version(versions[i-1])} ${icon('right')}</a>` : ''}</div>
    </article>`;
  }
  return `<main class="wrap history" id="main">
    <div class="history-heading"><div><a class="eyebrow" href="/x-q2?lang=${lang}">X-Q2 · ${t('Закрытая бета','Closed beta')}</a><h1>${name}</h1></div>
      <div class="history-tools" hidden>
        <label class="version-select">${t('Что изменилось с','Changes since')}<select id="since">
          <option value="">${t('Выбери версию','Select version')}</option>${select}</select></label>
        <label class="note-search">${icon('find')}<input type="search" maxlength="96" aria-label="${t('Поиск по всем версиям','Search all releases')}" placeholder="${t('Поиск по всем версиям','Search all releases')}"></label>
      </div>
    </div>
    <div class="history-body">
      <nav class="release-list" aria-label="${t('Версии X-Q2','X-Q2 releases')}">${versions.map(item).join('')}</nav>
      <div class="release-feed">
        <div class="results" hidden><span role="status"></span><a href="#${anchor(current)}">${t('Сбросить','Reset')}${icon('close')}</a></div>
        ${versions.map(article).join('')}
      </div>
    </div>
    <p class="history-foot">${t('Скриншоты показывают функции в текущем интерфейсе X-Q2. В ранних сборках оформление могло отличаться.',
    'Screenshots illustrate features in the current X-Q2 interface. Earlier builds may look different.')}</p>
  </main>
  <dialog id="viewer" aria-label="${t('Скриншот','Screenshot')}"><div class="reader-tools"><span></span>
    <button type="button" class="square" data-step="-1" aria-label="${t('Предыдущий кадр','Previous screenshot')}">${icon('left')}</button>
    <button type="button" class="square" data-step="1" aria-label="${t('Следующий кадр','Next screenshot')}">${icon('right')}</button>
    <button type="button" class="square" data-close aria-label="${t('Закрыть','Close')}">${icon('close')}</button></div><img alt=""></dialog>`;
}

module.exports = {link, render, url};

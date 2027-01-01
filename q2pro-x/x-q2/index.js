'use strict';

const fs = require('node:fs');
const path = require('node:path');
const clientSwitch = require('../client-switch');
const { esc, renderPreferenceBootstrap } = require('../render');
const { tr, guide, library, guideLink } = require('./library');
const icon = require('./icons');
const features = require('./features');
const read = file => fs.readFileSync(path.join(__dirname, file), 'utf8');
const themes = require('../client-theme');
const css = themes.palette + read('../client-switch.css') + read('style.css') + read('themes.css');
const changes = require('./changes');
const navigation = read('navigation.js');
const winter = require('../winter');
const js = navigation + read('client.js') + winter;
const historyCss = css + read('changes.css');
const historyJs = navigation + read('changes-client.js') + winter;
const media = '/q2pro-x/media/x-q2/';
const boosty = 'https://boosty.to/quakejourney';

function header(lang, theme, nested = false) {
  const t = tr(lang);
  const home = '/x-q2?lang=' + lang;
  const nav = nested ? [['guides',t('Руководства','Guides')],['faq',t('Вопросы','FAQ')]] : [['features',t('Возможности','Features')],['mods',t('Моды','Mods')],['video',t('Видео','Video')],['guides',t('Руководства','Guides')],['faq',t('Вопросы','FAQ')]];
  const languages = ['ru','en'].map(code => `<a lang="${code}" href="${nested?esc(changes.url(code)):'/x-q2?lang='+code}" hreflang="${code}"${code === lang ? ' aria-current="true"' : ''}>${code.toUpperCase()}</a>`).join('');
  return `<a href="#main" class="skip">${t('К содержимому','Skip to content')}</a>
<header><div class="wrap top">
  ${clientSwitch('x-q2',lang,nested)}
  <nav id="sections" aria-label="${t('Разделы','Sections')}">${nested?`<a href="${home}">${t('На главную X-Q2','X-Q2 home')}</a>`:''}${nav.map(([id,text])=>`<a href="${nested?home:''}#${id}">${text}</a>`).join('')}
    <div class="appearance">${themes.controls(t,theme)}</div>
  </nav>
  <div class="lang" role="group" aria-label="${t('Язык','Language')}">${languages}</div>
  <button class="square" id="hamburger" aria-controls="sections" aria-expanded="false" aria-label="${t('Разделы','Sections')}">${icon('menu')}</button>
</div></header>`;
}

function footer(lang) {
  const t = tr(lang);
  return `<footer><div class="wrap"><b>X-Q2 <span>by ly</span></b><a href="${boosty}" target="_blank" rel="noopener noreferrer">QuakeJourney · Boosty ${icon('external')}</a>
  <a class="square" href="#overview" aria-label="${t('Наверх','Back to top')}">${icon('up')}</a></div></footer>`;
}

function historyPage(lang, mode) {
  const theme = require('../content').resolveTheme(mode);
  const t = tr(lang);
  const title = t('История изменений X-Q2','X-Q2 release notes');
  const description = t('Сравни бета-версии X-Q2, посмотри скриншоты и найди изменения со своей версии.',
    'Compare X-Q2 beta releases, explore screenshots and see what changed since your version.');
  return `<!doctype html>
<html lang="${lang}" data-qpx-theme-mode="${theme}" data-qpx-theme="${theme==='light'?'light':'dark'}">
<head>
  <meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
  <title>${title}</title><meta name="description" content="${description}"><meta name="theme-color" content="#0c0e11">
  <link rel="canonical" href="https://q2pro-x.com${esc(changes.url(lang))}">
  ${['ru','en'].map(l=>`<link rel="alternate" hreflang="${l}" href="https://q2pro-x.com${esc(changes.url(l))}">`).join('')}
  <meta property="og:title" content="${title}"><meta property="og:description" content="${description}">
  <meta property="og:image" content="https://q2pro-x.com${media}arena-hud-${lang}.jpg">
  ${renderPreferenceBootstrap()}<style>${historyCss}</style>
  <noscript><style>#sections{display:flex;position:static;flex-wrap:wrap}#hamburger{display:none}.top{flex-wrap:wrap}.appearance{display:none}</style></noscript>
</head>
<body id="overview">
${header(lang,theme,true)}
${changes.render(lang)}
${footer(lang)}
<script>${historyJs}</script></body></html>`;
}

function page(lang, mode) {
  const theme = require('../content').resolveTheme(mode);
  const t = tr(lang);
  const tagline = t('Клиент для Quake II', 'Quake II client');
  const title = 'X-Q2 — ' + tagline;
  const description = t('X-Q2 для Quake II. Настраиваемый HUD, карта конфигов, перевод чата, 11 языков интерфейса и Vulkan с NVIDIA Reflex и Reflex 2. Закрытая бета для подписчиков Boosty.',
    'X-Q2 for Quake II. Customizable HUD, config map, chat translation, 11 interface languages and Vulkan with NVIDIA Reflex and Reflex 2. Closed beta for Boosty subscribers.');
  const call = `<a class="action" href="${boosty}" target="_blank" rel="noopener noreferrer">${t('Перейти на Boosty','Visit Boosty')}${icon('external')}</a>`;
  const close = `<button type="button" class="square" data-close aria-label="${t('Закрыть','Close')}">${icon('close')}</button>`;
  const arrows = action => ['left','right'].map((side,i)=>`<button class="square" type="button" data-${action}="${i*2-1}" aria-label="${i ? t('Следующий кадр','Next screenshot') : t('Предыдущий кадр','Previous screenshot')}">${icon(side)}</button>`).join('');
  const shots = [
    ['arena', t('Во дворе','Courtyard')], ['bridge',t('На мосту','Bridge')], ['roof',t('Над ареной','Upper ledge')], ['plasma',t('В коридоре','Hallway')],
  ];
  const looks = [['blueprint',t('Чертёж','Blueprint')],['contours',t('Карандаш','Pencil')],['hatch',t('Топография','Contours')]];
  const list = features(t);
  const screens = list.flatMap(chapter => chapter.pictures.map(([key,label])=>[features.photoKey(key,lang),label]));
  const styles = [['classic',t('Исходные текстуры','Original textures')], ...looks];
  const allShots = [...shots, ...screens, ...styles];
  function photo(key,label,size='(max-width: 800px) 100vw, 800px') {
    const src = media+key+'-sm.jpg';
    const width = key==='config-map-en' ? 1280 : 1920;
    const fallback = `<img loading="lazy" alt="${esc(label)}" width="1920" height="1080" src="${src}">`;
    return `<img decoding="async" width="1920" height="1080" alt="${esc(label)}" data-src="${src}" data-srcset="${src} 800w, ${media}${key}.jpg ${width}w" sizes="${size}"><noscript>${fallback}</noscript>`;
  }
  const zoom = (key,label,inside) => `<a class="zoom" href="${media}${key}.jpg" data-shot="${key}" aria-label="${t('Увеличить','Enlarge')} · ${esc(label)}">${inside}<span class="expand">${icon('expand')}</span></a>`;
  const examples = [
    ['pl','Dzień dobry'],['de','Guten Morgen'],['es','Buenos días'],['it','Buongiorno'],
    ['tr','Günaydın'],['sr','Добро јутро'],['zh','早上好'],['pt','Bom dia'],['br','Bom dia'],
    ['en','Good morning'],['ru','Доброе утро'],
  ];
  const sample = `<div class="example">
    <div class="sample-label">${t('Пример перевода · выбери язык','Translation example · choose a language')}</div>
    <div class="codes" role="group" aria-label="${t('Язык перевода','Translation language')}">
      ${examples.map(([code,translation],i)=>`<button type="button" data-translation="${translation}" aria-pressed="${i===0}">/${code}</button>`).join('')}
    </div>
    <div class="exchange" aria-live="polite" aria-atomic="true">
      <code><b>/pl</b> ${t('Доброе утро','Good morning')}</code>${icon('arrow')}<strong lang="pl">${examples[0][1]}</strong>
    </div>
  </div>`;
  function figure([key,label,caption],wide=false) {
    return `<figure>${zoom(key,label,photo(key,label,wide?'(max-width: 760px) 100vw, 660px':'(max-width: 700px) 100vw, 440px'))}
      <figcaption>${esc(label)}${caption ? `<p>${esc(caption)}</p>`:''}</figcaption></figure>`;
  }
  function chapter({id,label,title,text,detail,example,link,guide,pictures,note,rule}) {
    const [[name,alt], ...others] = pictures;
    const sub = others.map(([key,...rest])=>[features.photoKey(key,lang),...rest]);
    const lead = features.photoKey(name,lang);
    return `<section class="chapter" id="${id}" aria-labelledby="heading-${id}"><div class="wrap">
      <div class="feature">
        <div class="copy">
          <div class="eyebrow">${label}</div><h2 id="heading-${id}">${title}</h2>
          ${rule ? `<aside><strong>${esc(rule)}</strong></aside>`: ''}
          <p>${text}</p>${id==='chat' ? sample : ''}
          <p>${example ? `<strong>${esc(example)}</strong><br>` : ''}${detail}</p>${note?`<aside>${note}</aside>`:''}
          ${guideLink(lang,guide,link)}
        </div>
        <div class="showcase">${zoom(lead,alt,photo(lead,alt,'(max-width: 930px) 100vw, 56vw'))}
        ${sub.length===1 ? `<div class="related">${figure(sub[0],true)}</div>` : ''}</div>
      </div>
      ${sub.length>1 ? `<div class="grid ${sub.length===2?'pair':''}">${sub.map(item=>figure(item,sub.length===2)).join('')}</div>`:''}
    </div></section>`;
  }
  const specs = [
    ['gpu','Vulkan · WGL · EGL',t('Reflex и Reflex 2 в Vulkan','Reflex and Reflex 2 in Vulkan'),'video'],
    ['cross','OpenTDM-X',t('Тренировки с ботами','Bot practice'),'bots'],
    ['layout',t('130 тем','130 themes'),t('Меню и браузеры','Menus and browsers'),'interface'],
    ['world',t('11 языков','11 languages'),t('Меню и перевод чата','Menus and chat translation'),'chat'],
  ];
  const questions = [
    [t('Где получить X-Q2?','How do I get X-Q2?'),
     t('Сейчас идёт закрытое бета-тестирование для подписчиков QuakeJourney на Boosty. На сайте доступны скриншоты и руководства. Публичной загрузки клиента пока нет.',
       'X-Q2 is in closed beta for QuakeJourney subscribers on Boosty. This site offers screenshots and guides. The client is not available for public download yet.'), 'boosty'],
    [t('Что нужно для первого запуска?','What do I need to get started?'),
     t('Windows x64 и своя копия Quake II с файлом baseq2/PAK0.PAK. X-Q2 устанавливается в отдельную папку. Игровые данные в комплект не входят.',
       'You need 64-bit Windows and your own copy of Quake II with baseq2/PAK0.PAK. Extract X-Q2 into its own folder. Game data is not included.'),'install'],
    [t('Можно оставить Q2PRO-X и свои паки?','Can I keep Q2PRO-X and my packs?'),
     t('Да. X-Q2-Transfer.exe подключит существующую папку игры или скопирует ресурсы по твоему выбору. Можно перенести настройки, бинды и избранные серверы. X-Q2 хранит свой профиль отдельно.',
       'Yes. Use X-Q2-Transfer.exe to share your existing game folder or copy its resources. You can import settings, key bindings and favorite servers. X-Q2 keeps its own profile.'),'transfer'],
    [t('На каких серверах доступны автотриксы и автоматические таймеры?', 'Where can I use automatic tricks and automatic item timers?'),
     t('Для каждой функции нужно отдельное разрешение на этом сервере. Например, сервер может разрешить автоматические таймеры предметов и запретить автотриксы. Если разрешения на трикс нет, клавиша его не запустит. В локальной игре можно тренироваться сразу.',
       'Each feature needs its own permission for the server you’re playing on. A server may allow automatic item timers but disable automatic tricks. Without permission, pressing the key won’t start a trick. You can practise in a local game at any time.'),'routes'],
    [t('Как отключить один автотрикс?', 'How do I disable a single trick?'),
     t('В файле x-q2-profile/baseq2/x-q2/tricks.cfg замени, например, q2rdm2:3 1 на q2rdm2:3 0. Сохрани файл в UTF-8 и перезайди на карту. Это отключит северный заход через мегу. Личные настройки позволяют исключить маршруты, но не дают разрешения играть с автотриксами в сети.',
       'In x-q2-profile/baseq2/x-q2/tricks.cfg, change q2rdm2:3 1 to q2rdm2:3 0, for example. Save as UTF-8 and rejoin the map. This disables the north route via Mega Health. Your file can exclude routes but cannot grant permission to use automatic tricks online.'),'routes'],
    [t('Как разобраться с рывками в сетевой игре?', 'How do I troubleshoot stutter online?'),
     t('Открой «Бог сети» в режиме диагностики и посмотри, что происходило в момент рывка. В режиме «С подтверждением» можно проверить рекомендации по одной. Для сглаживания коррекций от сервера попробуй адаптивный режим LAGHAX.',
       'Open Network God in diagnostic mode and check what happened when you felt the hitch. Try its suggestions one at a time with confirmation enabled. Adaptive LAGHAX can smooth out position corrections from the server.'),'network'],
    [t('Как выбрать рендер для своего компьютера?','Which renderer should I use?'),
     t('Попробуй каждый на одинаковых настройках. В диагностике сравни не только средний FPS, но и редкие просадки. Для Reflex нужны Vulkan и поддержка со стороны видеокарты и драйвера.',
       'Test each renderer with the same settings. Compare average FPS and frame time spikes in the reports. Reflex requires Vulkan and support from your GPU and driver.'),'video'],
  ];

  return `<!doctype html>
<html lang="${lang}" data-qpx-theme-mode="${theme}" data-qpx-theme="${theme==='light'?'light':'dark'}">
<head>
  <meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
  <title>${title}</title><meta name="description" content="${description}"><meta name="theme-color" content="#0c0e11">
  <link rel="canonical" href="https://q2pro-x.com/x-q2?lang=${lang}">
  ${['ru','en'].map(l=>`<link rel="alternate" hreflang="${l}" href="https://q2pro-x.com/x-q2?lang=${l}">`).join('')}
  <meta property="og:title" content="${title}"><meta property="og:description" content="${description}"><meta property="og:image" content="https://q2pro-x.com${media}home-${lang}.jpg">
  ${renderPreferenceBootstrap()}<style>${css}</style>
  <noscript><style>[data-src],.film button,.search,.options,.codes,.compare,.caption,.split-tools+div{display:none!important}#sections{display:flex;position:static;flex-wrap:wrap}#hamburger{display:none}.top{flex-wrap:wrap}</style></noscript>
</head>
<body id="overview">
${header(lang,theme)}
<main id="main">
<section class="hero" aria-label="X-Q2">
  <picture><source media="(max-width:760px)" srcset="${media}arena-sm.jpg">
  <img id="scene" alt="" width="2560" height="1080" fetchpriority="high" src="${media}arena.jpg" srcset="${media}arena-sm.jpg 1100w, ${media}arena.jpg 2560w" sizes="100vw"></picture>
  <div class="wrap cover">
    <div class="hero-content">
      <div class="identity"><i></i> Windows x64 <span>/</span> by ly</div>
      <h1><img src="${media}wordmark.png" alt="X-Q2"></h1>
      <p class="tagline">${tagline}</p>
      <p class="pitch">${t('Настрой HUD под себя, найди нужную настройку в конфигах и общайся в чате на своём языке. В Vulkan доступны NVIDIA Reflex и Reflex 2.',
        'Customize your HUD, find settings in your configs and chat in your own language. Vulkan supports NVIDIA Reflex and Reflex 2.')}</p>
      <p class="access"><i aria-hidden="true"></i><span class="status-text">${t('Текущий статус:', 'Current status:')} <strong>${t('Закрытая бета для подписчиков Boosty','Closed beta for Boosty subscribers')}</strong></span></p>
      <div class="buttons">${changes.link(lang)}${call}<a class="action alt" href="#features">${t('Возможности','Explore features')}${icon('arrow')}</a></div>
    </div>
    <div class="film">
      <span class="map">q2dm1 <i>/</i> The Edge</span>
      <span id="counter" aria-live="polite"><b>01</b> / 04</span>
      ${arrows('slide')}${zoom('arena',shots[0][1],'')}
    </div>
  </div>
</section>
<div class="stats"><div class="wrap">
  ${specs.map(([symbol,key,text,id])=>`<a data-guide="${id}" href="/x-q2/guides/${lang}/${id}">${icon(symbol)}<span><b>${key}</b>${text}</span></a>`).join('')}
</div></div>
<section class="wrap chapters" id="features">
  <div class="eyebrow">${t('Возможности и скриншоты','Features and screenshots')}</div>
  <h2>${t('Что отличает X-Q2','What sets X-Q2 apart')}</h2>
  <nav aria-label="${t('Перейти к разделу','Explore by topic')}">
    ${list.map(({id,label})=>`<a href="#${id}">${label}${icon('right')}</a>`).join('')}
    <a href="#styles">${t('Видимость на карте','Map visibility')}${icon('right')}</a>
  </nav>
</section>
<div id="gallery">
${list.map(chapter).join('')}
</div>
<section class="world" id="styles"><div class="section wrap">
  <div class="eyebrow">${t('Визуальное упрощение','World simplification')}</div>
  <h2>${t('Одна арена. Разная видимость.','One arena. Different looks.')}</h2>
  <p class="intro">${t('Приглуши текстуры стен, сохрани рисунок джампада и оставь воду как есть. Для каждой поверхности выбери, какую долю общего эффекта применить — от 0 до 100%.',
     'Tone down walls, keep jump pad markings and leave water untouched. Choose how much of the overall effect to apply to each surface, from 0 to 100%.')}</p>
  <div class="split-tools"><div class="options" id="looks" role="group" aria-label="${t('Вариант оформления','Surface style')}">
  ${looks.map(([key,text],i)=>`<button data-look="${key}" aria-pressed="${!i}">${text}</button>`).join('')}</div>
  ${guideLink(lang,'visibility',t('Как настроить видимость','Visibility guide'))}</div>
  <div class="compare">
    ${photo('classic',t('Исходная карта','Original map'),'100vw')}${photo(looks[0][0],looks[0][1],'100vw')}
    <span class="before">${t('Оригинал','Original')}</span><span class="after">${looks[0][1]}</span>
    <span class="bar">${icon('split')}</span><input type="range" min="0" max="100" value="50" aria-label="${t('Доля исходной картинки','Original image share')}">
  </div>
  <div class="caption">${icon('split')}${t('Перетащи разделитель, чтобы сравнить кадры на q2dm1.','Drag to compare the same view on q2dm1.')}</div>
  <div class="grid palettes">${styles.map(item=>figure(item)).join('')}</div>
</div></section>
<section class="wrap locations">
  <div class="eyebrow">q2dm1 · The Edge</div>
  <h2>${t('На арене','In the arena')}</h2>
  <div class="grid pair">${shots.map(([key,label])=>`<figure>${zoom(key,label,`<img loading="lazy" decoding="async" width="2560" height="1080" alt="${label}" src="${media}${key}-sm.jpg">`)}
    <figcaption>${label}</figcaption></figure>`).join('')}</div>
</section>
${library(lang)}
<section class="section wrap" id="faq"><div><div class="eyebrow">X-Q2</div><h2>${t('Частые вопросы','FAQ')}</h2></div><div>
  ${questions.map(([question,answer,id])=>`<details><summary>${question}${icon('plus')}</summary><p>${answer}</p>${id==='boosty'?call:guideLink(lang,id)}</details>`).join('')}
</div></section>
</main>
${footer(lang)}
<dialog id="viewer" aria-label="${t('Скриншоты','Screenshots')}">
  <div class="reader-tools"><span aria-live="polite"></span>${arrows('move')}${close}</div>
  <img alt="">
</dialog>
<script type="application/json" id="photos">${JSON.stringify(allShots).replace(/</g,'\\u003c')}</script>
<script>${js}</script></body></html>`;
}

module.exports = {page,guide,historyPage};

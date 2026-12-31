const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');

const content = require('../content');
const { renderPage } = require('../render');
const { CSS } = require('../styles');

const SITE_ROOT = path.resolve(__dirname, '..');
const expectedSectionIds = [
  'about', 'world-style', 'server-rate', 'personal-menus', 'interface-style',
  'bots', 'interface', 'system-keys', 'avfx', 'hdr', 'avfx-presets', 'laghax',
  'weapon-predict', 'movement-physics', 'sound', 'visuals', 'item-animation',
  'visual-highlights', 'overlays', 'arena-hud', 'crosshair-distance', 'startup-intro', 'cvars', 'network-play',
  'voice', 'demos', 'screenshots', 'single-player-mods', 'new-in-16',
];

const expectedDocKeys = [
  'Documentation_Index', 'Release_Notes', 'Interface_Menu_Console_Guide',
  'Interface_Fonts_Guide', 'Cvar_Command_Reference', 'Cvars_Cvar_Browser_Guide',
  'Video_Visuals_Guide', 'HDR_Guide', 'Sound_Guide', 'Voice_Chat_Guide',
  'Controls_Mouse_Zoom_Guide', 'Network_Play_Guide', 'Network_God',
  'Demo_Browser_Player_Guide', 'Game_Statistics_Demo_Auto_Statistics_Guide',
  'Live_Item_Timers_Guide', 'Startup_Intro_Settings_Guide', 'AVFX_Settings_Guide',
  'AVFX_Presets_Guide', 'AVFX_Advanced_Features_Guide', 'AVFX_Preset_Generator_Guide',
  'Visual_Highlights_Guide', 'Single_Player_Mods_Guide', 'AVFX_Contact_Effects_Guide',
  'Particle_Families_Enable_RGB_Guide', 'Server_History_Reconnect_Guide',
  'Surface_Objects_Guide', 'Lighting_Visibility_Presets_Guide',
  'Health_Armor_Ambient_Guide', 'Audio_Assets_Guide', 'Hit_Feedback_Guide',
  'Console_Chat_Translator_Guide', 'Console_Categories_Guide', 'Personal_Menus_Guide',
  'OpenTDM_X_Guide', 'Visual_Simplification_Guide', 'Item_Animation_Guide',
];

function visibleText(html) {
  return html
    .replace(/<script[\s\S]*?<\/script>/gi, ' ')
    .replace(/<style[\s\S]*?<\/style>/gi, ' ')
    .replace(/<[^>]+>/g, ' ')
    .replace(/\s+/g, ' ');
}

function renderedMediaUrls(html) {
  return [...html.matchAll(/<img[^>]+src="([^"]+)"/g)]
    .map((match) => match[1].split('?')[0])
    .filter((url) => url.startsWith('/q2pro-x/media/'));
}

test('1.6.2 HF3 navigation includes both related projects in RU and EN', () => {
  assert.deepEqual(content.sections.map((section) => section.id), expectedSectionIds);
  assert.equal(content.navItems.length, 12);
  for (const lang of ['ru', 'en']) {
    const html = renderPage({ lang, theme: lang === 'ru' ? 'dark' : 'light' });
    assert.ok(html.includes('<title>Q2PRO-X 1.6.2 HF3 — '));
    assert.ok(html.includes('Q2PRO-X <small>1.6.2 HF3</small>'));
    assert.ok(html.includes((lang === 'ru' ? 'Скачать' : 'Download') + ' Q2PRO-X 1.6.2 HF3</h2>'));
    const menu = html.split('id="qpx-tour-nav"')[1].split('</nav>')[0];
    assert.ok(menu.includes(lang === 'ru' ? 'О проекте' : 'About the project'));
    for (const [repo, label] of [['DisplayRest', 'PC Rest'], ['FileLens', 'FileLens']]) {
      const url = 'https://github.com/Quake-Journey/' + repo;
      const link = menu.split('href="' + url + '"');
      assert.equal(link.length, 2, url);
      assert.ok(visibleText(link[1].split('</a>')[0]).includes(label));
    }
  }
  assert.equal(content.meta.ogImage, '/q2pro-x/history/assets/cover-project-photo.jpg');
  assert.ok(content.publicAssetExists(content.meta.ogImage));
});

test('visible copy describes extensible inventories without freezing their sizes', () => {
  const ru = visibleText(renderPage({ lang: 'ru', theme: 'dark' }));
  const en = visibleText(renderPage({ lang: 'en', theme: 'light' }));

  const volatileInventoryClaims = [
    /(?<![\d.])\b\d+\s+(?:поставляемых|уникальных|готовых)?\s*(?:AVFX-)?пресет/i,
    /(?<![\d.])\b\d+\s+(?:shipped|unique|built-in)?\s*(?:AVFX )?presets?/i,
    /(?<![\d.])\b\d+\s+публичн\w*\s+команд/i,
    /(?<![\d.])\b\d+\s+public commands?/i,
    /(?<![\d.])\b\d+\s+диагностическ\w*\s+запис/i,
    /(?<![\d.])\b\d+\s+diagnostic entries/i,
    /(?:одиннадцать|11)\s+независим\w+\s+(?:селектор|групп)/i,
    /(?:eleven|11)\s+independent\s+(?:selectors?|groups?)/i,
    /(?<![\d.])\b\d+\s+(?:русск\w*|английск\w*)\s+(?:документ|руководств)/i,
    /(?<![\d.])\b\d+\s+(?:Russian|English)\s+(?:documents?|guides?)/i,
    /шесть\s+(?:семейств\s+)?живых/i,
    /six\s+(?:families\s+of\s+)?living/i,
    /четыр[её]х\s+групп\w*\s+пользователь/i,
    /four\s+custom-preset\s+groups/i,
  ];

  for (const [lang, text] of [['ru', ru], ['en', en]]) {
    for (const pattern of volatileInventoryClaims) {
      assert.doesNotMatch(text, pattern, `${lang}: volatile inventory claim ${pattern}`);
    }
  }
});

test('AVFX preset copy never freezes preset names or category inventories', () => {
  const ru = visibleText(renderPage({ lang: 'ru', theme: 'dark' }));
  const en = visibleText(renderPage({ lang: 'en', theme: 'light' }));
  const presetSection = content.sections.find((section) => section.id === 'avfx-presets');
  const sectionCopy = JSON.stringify(presetSection);

  for (const presetName of [
    'Царство мха', 'Космос по домашнему', 'Изумрудный лоск',
    'Мокро, очень мокро', 'Жёлто-зелёное движение',
    'Moss Kingdom', 'Home-Style Space', 'Emerald Gloss',
    'Wet, Very Wet', 'Yellow-Green Motion',
    'Подсветка + визуал', 'Highlights + Visuals',
    'Rain + Storm Ultra Quality', 'Snow Ultra Quality',
  ]) {
    assert.equal(ru.includes(presetName) || en.includes(presetName), false,
      `visible page freezes a dynamic preset name: ${presetName}`);
  }

  for (const inventoryPattern of [
    /погод\w*,\s*поверхност\w*,\s*космос/i,
    /weather,\s*surfaces,\s*space/i,
    /Пакеты 1\.5:/i,
    /The 1\.5 packs:/i,
    /Категории включают/i,
    /Categories include/i,
    /нов\w+\s+категори\w+\s+«[^»]+»/i,
    /new\s+[\w-]+\s+category/i,
    /global\s+(?:и|and)\s+mod-related/i,
    /обычн\w+\s+и\s+музыкальн/i,
    /ordinary\s+and\s+music/i,
    /music\/ordinary.*global\/mod-related/i,
  ]) {
    assert.doesNotMatch(sectionCopy, inventoryPattern,
      `AVFX preset section freezes a category inventory: ${inventoryPattern}`);
  }
});

test('both languages cover AVFX materials and creatures', () => {
  const ru = visibleText(renderPage({ lang: 'ru', theme: 'dark' }));
  const en = visibleText(renderPage({ lang: 'en', theme: 'light' }));
  assert.match(ru, /Материалы меняют вид стен и пола/);
  assert.match(ru, /живность AVFX/);
  assert.match(en, /Surface materials add relief/);
  assert.match(en, /AVFX creatures/);
});

test('the page explains timer permission and both guides document the administrator setting', () => {
  for (const lang of ['ru', 'en']) {
    const text = visibleText(renderPage({ lang, theme: 'dark' }));
    assert.ok(text.includes(lang === 'ru'
      ? 'Автоматический отсчёт работает на серверах, где он разрешён'
      : 'Automatic timing is available on servers that permit it'));
    const guide = content.docs.Live_Item_Timers_Guide[lang].preview.split('?')[0];
    const body = visibleText(fs.readFileSync(path.join(SITE_ROOT, '../public', guide), 'utf8'));
    assert.match(body, /sv_allow_timers 1/);
  }
});

test('both languages offer personal menus and chat translation', () => {
  for (const lang of ['ru', 'en']) {
    const text = visibleText(renderPage({ lang, theme: 'light' }));
    assert.ok(text.includes(lang === 'ru' ? 'Собственные меню' : 'Personal menus'));
    assert.match(text, lang === 'ru' ? /перевод чата|перевод сообщений|перевод видимого чата/i : /chat translation/i);
  }
});

test('the complete visible page never presents Classic or modern as a selectable menu mode', () => {
  const ru = visibleText(renderPage({ lang: 'ru', theme: 'dark' }));
  const en = visibleText(renderPage({ lang: 'en', theme: 'light' }));
  const retiredMenuMode = /menu mode|режим\w*\s+меню|classic menu|modern menu|классическ\w*\s+меню|современн\w*\s+меню|guided\s*\/\s*(?:classic|modern)/i;

  assert.doesNotMatch(ru, retiredMenuMode);
  assert.doesNotMatch(en, retiredMenuMode);
});

test('all 37 documents have RU and EN downloads and working previews', () => {
  assert.deepEqual(Object.keys(content.docs).sort(), [...expectedDocKeys].sort());
  assert.deepEqual(content.docsSection.items.map((item) => item.key).sort(), [...expectedDocKeys].sort());
  for (const lang of ['ru', 'en']) {
    for (const key of expectedDocKeys) {
      const links = content.docs[key][lang];
      if (key === 'Release_Notes') {
        assert.equal(links.dynamicPreview, true);
        assert.equal(links.preview, '/q2pro-x/changes?lang=' + lang);
      } else {
        assert.match(links.preview, /Q2PRO-X_1\.6\.2_.*\.html\?v=/);
        assert.ok(content.publicAssetExists(links.preview), links.preview);
      }
      assert.match(links.download, /Q2PRO-X_1\.6\.2_.*\.docx\?v=/);
      assert.ok(content.publicAssetExists(links.download), links.download);
    }
    const html = renderPage({ lang, theme: 'dark' });
    assert.equal((html.match(/class="qpx-doc-card"/g) || []).length, 37);
    assert.ok(!html.includes('<p class="qpx-docs__pending">'));
  }
});

test('accepted 1.5 screenshots render from real files without broken media URLs', () => {
  const acceptedScreenshots = [
    '1-5-surface-world.jpg', '1-5-space-black-hole.jpg',
    '1-5-presets-categories.jpg', '1-5-user-presets.jpg',
    '1-5-generator-main.jpg',
    '1-5-cvar-browser.jpg', '1-5-cvar-browser-commands.jpg',
    '1-5-network-god-overlay-summary.jpg',
    '1-5-network-god-overlay-events.jpg',
    '1-5-network-god-overlay-actions.jpg',
    '1-5-network-god-overlay-help.jpg',
    '1-5-game-statistics.jpg', '1-5-startup-intro.jpg',
  ];
  const retiredScreenshots = [
    'avfx_presets_main_menu.jpg', 'avfx_presets_custom_slots.jpg',
    '01-cvar-browser.jpg', '02-cvar-browser.jpg',
    '02-cvar-commands.jpg', 'ui_cvar_browser_avfx.jpg',
    '1-5-network-god.jpg',
  ];

  for (const lang of ['ru', 'en']) {
    const html = renderPage({ lang, theme: 'dark' });
    const mediaUrls = renderedMediaUrls(html);
    for (const url of mediaUrls) {
      const file = path.resolve(SITE_ROOT, 'media', url.slice('/q2pro-x/media/'.length));
      assert.ok(fs.statSync(file).isFile(), `rendered media is missing: ${file}`);
    }
    for (const screenshot of acceptedScreenshots) {
      assert.equal(
        mediaUrls.filter((url) => path.basename(url) === screenshot).length,
        1,
        `accepted screenshot is not rendered exactly once: ${screenshot}`,
      );
    }
    for (const screenshot of retiredScreenshots) {
      assert.equal(
        mediaUrls.some((url) => path.basename(url) === screenshot),
        false,
        `retired screenshot is still rendered: ${screenshot}`,
      );
    }
    assert.equal(
      (html.match(/qpx-shot__frame qpx-shot__frame--cover/g) || []).length,
      acceptedScreenshots.length,
      'accepted release screenshots must fill their cards without decorative gaps',
    );
  }
});

test('gallery layout has no incomplete desktop row and collapses on mobile', () => {
  assert.match(CSS, /grid-template-columns:\s*repeat\(2, minmax\(0, 1fr\)\)/);
  assert.match(CSS, /\.qpx-images--odd \.qpx-shot:last-child\s*\{\s*grid-column:\s*1 \/ -1;/);
  assert.match(CSS, /@media \(max-width: 680px\)[\s\S]*?\.qpx-images \{ grid-template-columns: 1fr; \}/);

  const html = renderPage({ lang: 'ru', theme: 'dark' });
  assert.ok(html.includes('qpx-images--odd'), 'odd galleries are not marked');
});

test('release action resolves to a real archive or a safe status modal', () => {
  for (const lang of ['ru', 'en']) {
    const html = renderPage({ lang, theme: 'dark' });
    assert.equal(html.includes('href="" download'), false);
    if (content.release.available) {
      const archiveUrl = content.release.downloadHref;
      assert.equal(archiveUrl, 'https://github.com/Quake-Journey/Q2PRO-X-Updates/releases/download/v1.6.2-hf3/q2pro-x-1.6.2-hf3.zip');
      assert.ok(html.includes('href="https://github.com/Quake-Journey/Q2PRO-X-Updates/releases"'));
      assert.ok(html.includes('href="https://github.com/Quake-Journey/Q2PRO-X-Source"'));
      const linux = html.split('<article id="linux">')[1].split('</article>')[0];
      assert.ok(html.includes(lang === 'ru' ? 'Клиент для Windows и Linux' : 'Client for Windows and Linux'));
      assert.ok(linux.includes('href="https://github.com/q2trek/Q2PRO-X-Linux/releases"'));
      assert.ok(linux.includes(lang === 'ru' ? 'Скачать для Linux' : 'Download for Linux'));
      assert.doesNotMatch(linux, /TBA|<a[^>]*\sdownload\b|\.exe\b/);
      assert.ok(html.includes(lang === 'ru' ? 'Как запустить в Windows' : 'Getting started on Windows'));
      assert.ok(!html.includes('data-qpx-sources hidden'));
      assert.doesNotMatch(visibleText(html), /\b(?:NaN|undefined)\b/);
      for (const shot of require('../screenshots-162.json')) {
        assert.equal(renderedMediaUrls(html).filter(u => path.basename(u) === shot.file).length, 1, shot.file);
        assert.ok(html.includes(shot[lang]), shot.file);
      }
      const windows = html.split('<article id="windows">')[1].split('</article>')[0];
      assert.deepEqual([...windows.matchAll(/href="([^"]+)" download/g)].map(m => m[1]), [archiveUrl]);
      assert.doesNotMatch(html, /q2pro-x-1\.6\.2\.zip|Номер версии остался прежним|version number is unchanged/);
      const releaseNotes = visibleText(html.split('id="download">')[1].split('</section>')[0]);
      const labels = lang === 'ru'
        ? ['номер версии', 'ход загрузки', 'Модель+части', 'Чистые цвета', 'Ротация карт', 'Стиль по картам', 'Назад', 'После возрождения игрока']
        : ['version number', 'download progress', 'Model parts', 'Fullbright colors', 'Map rotation', 'Style per map', 'Back', 'When a player respawns'];
      for (const label of labels) assert.ok(releaseNotes.includes(label), label);
      assert.doesNotMatch(html, /1\.6\.2-hf[12]\.zip|writer\.lock/);
    } else {
      assert.ok(html.includes('data-qpx-release-open'));
      assert.ok(visibleText(html).includes('1.6.2 HF3'));
    }
  }
});

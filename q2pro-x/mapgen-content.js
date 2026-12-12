'use strict';

// Website copy is independent of Studio versions. Downloads and documents
// always point to the maintained public repository.
// RU/EN descriptions updated 07.11.2026. Keep UI button names literal.
const github = 'https://github.com/Quake-Journey/MAPGEN';
const links = {
  download: github + '/releases/latest',
  sources: github,
  guide: {
    ru: github + '/blob/main/doc/mapgen_studio/MAPGEN_Studio_Guide_RU.md',
    en: github + '/blob/main/doc/mapgen_studio/MAPGEN_Studio_Guide_EN.md',
  },
  changes: {
    ru: github + '/blob/main/CHANGELOG.ru.md',
    en: github + '/blob/main/CHANGELOG.en.md',
  },
  news: 'https://t.me/Q2RTX',
  community: 'https://t.me/Q2PROX',
};

const copy = {
  ru: {
    title: 'MAPGEN Studio — генератор карт для Quake II',
    description: 'Создание и переделка карт для Quake II. 184 пресета, настройка планировки, оружия и оформления, проверка проходимости. Скачать MAPGEN Studio для Windows.',
    project: 'Проект Quake-Journey · by ly',
    heading: 'Создавай карты для Quake II',
    intro: 'Выбери режим игры, количество игроков и размер карты. Настрой оружие и оформление или начни с готового пресета. MAPGEN Studio построит карту с нуля и проверит её проходимость. Обычно генерация занимает 10–20 минут.',
    base: 'Готовые карты тоже можно переделывать: добавлять проходы и комнаты, менять геометрию, создавать затопленные или разрушенные участки. Результат сохраняется отдельно от оригинала.',
    download: 'Скачать для Windows',
    downloadNote: 'Последний выпуск на GitHub · ZIP, Windows x64',
    guide: 'Руководство',
    changes: 'Что нового',
    sources: 'Исходники',
    back: 'Q2PRO-X',
    overview: 'Возможности',
    steps: 'С чего начать',
    requirements: 'Требования',
    community: 'Сообщество',
    enlarge: 'Нажми на скриншот, чтобы увеличить',
    heroCaption: 'Создание карты с нуля: настройки планировки «Открытый космос».',
    featuresTitle: 'Настрой карту под свою игру',
    featuresIntro: 'В студии 184 пресета для дуэлей, FFA и командных боёв. Их можно использовать как есть или менять под себя. У настроек есть подсказки, а значения по умолчанию подбираются с учётом количества игроков.',
    features: [
      ['Планировка и высота', 'Арена, кольцо маршрутов или две связанные части карты. Можно добавить этажи, комнаты друг над другом и скруглённые залы. Для космических карт доступны острова над пропастью, а для башен — этажи вокруг открытого атриума.'],
      ['Оружие и маршруты', 'Выбирай оружие, броню и запас здоровья на карте. Связывай площадки лестницами, лифтами, джампадами и телепортами. Важные предметы можно разместить на постаменте, в нише с запрыгом или за дверью с кнопкой.'],
      ['Тактика', 'Несколько подходов к важному предмету, оружие на уступе, простреливаемый лифт, контроль точек появления или прыжок над пропастью. Выбранные игровые ситуации проверяются после сборки: они должны присутствовать на готовой карте.'],
      ['Текстуры и свет', 'Используй оформление знакомых карт — q2dm, q2duel, ztn2dm и других — или собственный BSP. Студия также генерирует текстуры в 11 темах: от технической базы до готики, льда и ада. Можно настроить палитру, износ и рельеф, а освещение подбирается под выбранный стиль.'],
      ['Проверка готовой карты', 'Студия проверяет маршруты с физикой Quake II, ищет недоступные места и участки без выхода, оценивает размеры проходов и освещение. Отдельно проверяется сходство с известными картами. Результаты и замечания доступны в библиотеке.'],
      ['Переделка существующей карты', 'Возьми знакомую карту за основу: добавь проходы, перенеси комнаты из другого BSP, измени геометрию или добавь разрушения. Воду, кислоту и лаву тоже можно использовать. Исходный файл останется нетронутым.'],
    ],
    planCaption: 'План будущей карты: площадки, переходы и расположение предметов видны ещё во время генерации.',
    galleryTitle: 'Библиотека карт',
    galleryIntro: 'Все созданные карты сохраняются в библиотеке. Здесь можно посмотреть скриншоты, параметры генерации и результаты проверок, а затем скопировать карту в игру и запустить матч.',
    gallery: [
      ['map_scratch', 'Карточка готовой карты: скриншоты, описание и результаты проверок.'],
      ['library', 'Библиотека созданных карт с краткими сведениями и статусом проверок.'],
      ['generate_scratch_tower', 'Настройки башни: количество этажей, устройство атриума и способы подъёма.'],
      ['generate', 'Переделка карты: выбор основы, степень сходства с оригиналом и набор изменений.'],
    ],
    stepsTitle: 'От первого запуска до первой игры',
    stepItems: [
      ['Укажи папку игры', 'Распакуй архив и запусти MapgenStudio.exe. Выбери папку своего клиента Quake II — ту, в которой находится baseq2.'],
      ['Выбери настройки', 'В разделе «Генерация» выбери «Новая карта с нуля». Кнопка «Загрузить» открывает пресеты. Выбери подходящий и при желании измени параметры.'],
      ['Собери карту', 'Нажми «Начать генерацию». Студия покажет план карты, ход работы и примерное оставшееся время. Обычно сборка занимает 10–20 минут.'],
      ['Запусти игру', 'Открой готовую карту в библиотеке и посмотри результаты проверок. Нажми «Скопировать в игру», затем «Играть».'],
    ],
    requirementsTitle: 'Что понадобится',
    requirementsIntro: 'Студия работает с установленной Quake II: использует игровые ресурсы и запускает готовые карты в твоём клиенте. Сама игра в архив не входит.',
    requirementItems: [
      ['Windows 10 / 11, x64', 'Студия рассчитана на 64-битную Windows. Интерфейс адаптируется под размер окна и разрешение экрана.'],
      ['Quake II с папкой baseq2', 'Для создания карты с нуля достаточно игровых ресурсов. Для переделки дополнительно нужен BSP исходной карты.'],
      ['Python 3.10+', 'Используется для проверок карт. Если Python не найден, студия предложит установить его или выбрать уже установленный.'],
    ],
    limitation: 'Обновиться можно прямо из программы через кнопку «Проверить обновления». Новая версия загружается с GitHub; созданные карты и настройки сохраняются.',
    pythonNote: 'Без Python генерация доступна, но проверки карт будут пропущены.',
    resourcesTitle: 'Загрузка и документация',
    resourcesIntro: 'На GitHub доступны актуальная сборка, подробное руководство и список изменений.',
    alternateGuide: 'Guide in English',
    alternateChanges: 'Changelog in English',
    news: 'Новости',
    group: 'Обсуждение в Telegram',
    footer: 'MAPGEN Studio by ly · Quake-Journey',
  },
  en: {
    title: 'MAPGEN Studio — a map generator for Quake II',
    description: 'Create and modify Quake II maps with 184 presets, configurable layouts, weapons and textures, and built-in traversal checks. Download MAPGEN Studio for Windows.',
    project: 'A Quake-Journey project · by ly',
    heading: 'Create maps for Quake II',
    intro: 'Choose a game mode, player count and map size. Set up weapons and a visual theme, or start with a preset. MAPGEN Studio builds the map from scratch and checks its traversal routes. Generation usually takes 10–20 minutes.',
    base: 'You can also modify an existing map: add passages and rooms, reshape the layout or create flooded and ruined areas. The result is saved separately from the original.',
    download: 'Download for Windows',
    downloadNote: 'Latest release on GitHub · ZIP, Windows x64',
    guide: 'Guide',
    changes: 'What’s new',
    sources: 'Source code',
    back: 'Q2PRO-X',
    overview: 'Features',
    steps: 'Getting started',
    requirements: 'Requirements',
    community: 'Community',
    enlarge: 'Click a screenshot to see it full size',
    heroCaption: 'Creating a map from scratch with the “Open space” layout.',
    featuresTitle: 'Build the kind of map you want to play',
    featuresIntro: 'Start with one of 184 presets for duels, FFA or team games, then adjust it to suit your match. Settings have tooltips, and default values take the player count into account.',
    features: [
      ['Layout and height', 'Build an arena, a loop of routes or two connected areas. Add multiple floors, stacked rooms and rounded halls. Space layouts use islands above the void; towers place floors around an open atrium.'],
      ['Weapons and routes', 'Choose the weapons, armour and health available on the map. Connect areas with stairs, lifts, jump pads and teleporters. Place valuable items on a pedestal, in a recess reached by a jump or behind a button-operated door.'],
      ['Tactics', 'Multiple approaches to an item, a weapon on a ledge, an exposed lift, spawn control or a jump across a pit. After building, the Studio checks that the selected gameplay features are present in the finished map.'],
      ['Textures and lighting', 'Use the look of familiar maps such as q2dm, q2duel and ztn2dm, or supply your own BSP. The Studio can also generate textures in 11 themes, from tech bases to gothic, ice and hell. Adjust the palette, wear and surface detail, with lighting matched to the chosen style.'],
      ['Map checks', 'The Studio tests routes using Quake II physics, looks for unreachable areas and places with no way out, and checks passage dimensions and lighting. It also checks for similarity to known maps. Results and warnings appear in the library.'],
      ['Modifying an existing map', 'Start from a familiar map: add passages, bring in rooms from another BSP, reshape the layout or add ruined areas. Water, slime and lava are available too. The original file stays intact.'],
    ],
    planCaption: 'The map plan shows platforms, connections and item placement while generation is still running.',
    galleryTitle: 'Your map library',
    galleryIntro: 'Every generated map is saved in the library. Browse screenshots, review generation settings and check results, then copy the map into your game and start a match.',
    gallery: [
      ['map_scratch', 'A finished map with screenshots, a description and check results.'],
      ['library', 'The library lists your maps with a brief overview and their check status.'],
      ['generate_scratch_tower', 'Tower settings: floor count, atrium layout and ways to reach the upper levels.'],
      ['generate', 'Modifying a map: choose a base, how closely to follow it and which changes to make.'],
    ],
    stepsTitle: 'From first launch to first match',
    stepItems: [
      ['Select your game folder', 'Extract the archive and run MapgenStudio.exe. Select your Quake II client folder — the one containing baseq2.'],
      ['Choose your settings', 'On the Generate page, select “A new map from scratch”. Press “Load” to browse presets, pick one and adjust any settings you want to change.'],
      ['Generate the map', 'Press “Start generating”. The Studio shows the map plan, progress and estimated time remaining. A build usually takes 10–20 minutes.'],
      ['Start playing', 'Open the finished map in the library and review its check results. Press “Copy into the game”, then “Play”.'],
    ],
    requirementsTitle: 'What you need',
    requirementsIntro: 'The Studio uses resources from your Quake II installation and launches finished maps in your client. The game itself is not included.',
    requirementItems: [
      ['Windows 10 / 11, x64', 'Built for 64-bit Windows. The interface adapts to the window size and screen resolution.'],
      ['Quake II with a baseq2 folder', 'Game resources are enough to create a map from scratch. To modify an existing map, you also need its BSP file.'],
      ['Python 3.10+', 'Used for map checks. If Python is not found, the Studio offers to install it or lets you select an existing installation.'],
    ],
    limitation: 'Use “Check for updates” to download a new version from GitHub directly in the app. Your generated maps and settings are preserved.',
    pythonNote: 'Without Python, maps can still be generated, but map checks are skipped.',
    resourcesTitle: 'Downloads and documentation',
    resourcesIntro: 'Get the latest build, read the full guide or browse the changelog on GitHub.',
    alternateGuide: 'Руководство на русском',
    alternateChanges: 'История версий на русском',
    news: 'News',
    group: 'Discuss on Telegram',
    footer: 'MAPGEN Studio by ly · Quake-Journey',
  },
};

// 07.11.2026 (the PO: «Quake II потеряло "II" на другую строчку, а это имя собственное»): a name is never split between
// two lines - a no-break space inside it, a word joiner after its hyphen or dash; a dash never starts a line.
// verify.js measures every name at every width from 320 to 3440 in both languages.
const NAMES = ['Quake II', 'MAPGEN Studio', 'Quake-Journey', 'Q2PRO-X', 'Windows 10 / 11', 'Windows x64',
  'Python 3.10+', '10–20'];

function glue(text) {
  let out = text.replace(/ —/g, ' —');
  for (const name of NAMES) out = out.split(name).join(name.replace(/ /g, ' ').replace(/([-–])/g, '$1⁠'));
  return out;
}

function glueAll(value) {
  if (typeof value === 'string') return glue(value);
  if (Array.isArray(value)) return value.map(glueAll);
  return Object.fromEntries(Object.entries(value).map(([key, item]) => [key, glueAll(item)]));
}

module.exports = { copy: { ru: glueAll(copy.ru), en: glueAll(copy.en) }, links };

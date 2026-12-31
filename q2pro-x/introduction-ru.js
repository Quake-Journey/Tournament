'use strict';

// Russian product tour. English copy stays on the accepted content path until review.
module.exports = function introduce(c) {
  const tour = require('./introduction-ru.json');
  c.introductionRu = tour;
  c.ruSections = tour.sections.filter(s => s.id !== 'new-in-16').map(copy => {
    const original = c.sections.find(s => s.id === copy.id);
    if (!original) throw new Error('Unknown tour section: ' + copy.id);
    return {...original, chapter: copy.chapter, title: {...original.title, ru: copy.title},
      summary: {...original.summary, ru: copy.summary}, body: {...original.body, ru: copy.body},
      bullets: {ru: []}, callout: null, guide: copy.guide};
  });
  const extra = [
    {id: 'contact-effects', slug: 'contact-effects', icon: '✦', title: {ru: 'Кровь и следы попаданий'},
      summary: {ru: ''},
      body: {ru: [
        'Контактные эффекты AVFX связывают попадания оружия с повреждениями моделей и поверхностей: появляются брызги и лужи крови, следы пуль, кратеры от взрывов и осколки. Для каждого оружия задаются сила и состав эффектов, поэтому попадание дроби и взрыв ракеты оформляются по-разному.',
        'Цвет крови и время жизни следов регулируются, а у луж настраиваются отражения и их качество. Для энергетического оружия можно одновременно оставить кровь и испарение, поскольку у этих эффектов независимые параметры.',
        'Отдельные переключатели определяют, чьи действия создают следы: текущего игрока, других игроков или монстров; эффекты поддерживаются и при просмотре демок. Их настройки сохраняются в собственных пресетах, независимо от погоды и окружения AVFX.'
      ]}, images: [], guide: 'AVFX_Contact_Effects_Guide'},
    {id: 'particle-colours', slug: 'particle-colours', icon: '✧', title: {ru: 'Цвета частиц'},
      summary: {ru: ''},
      body: {ru: [
        'У стандартных частиц Quake II есть отдельные переключатели и регуляторы RGB по семействам: можно изменить цвет хвоста снаряда или крови, а мешающий эффект выключить, сохранив остальные. Эти настройки действуют глобально для игры.',
        'Частицы AVFX настраиваются независимо, включая падающие и летающие метеоры, кометы, молнии и попадания в воду или снег. Их цвета входят в пресеты AVFX, поэтому изменение обычных частиц не перекрашивает выбранную сцену.'
      ]}, images: [], guide: 'Particle_Families_Enable_RGB_Guide'}
  ];
  c.ruSections.splice(c.ruSections.findIndex(s => s.id === 'avfx-presets'), 0, ...extra);
  c.ruNavGroups = [
    ['Q2PRO-X', ['about','bots','single-player-mods']],
    ['Сеть и управление', ['weapon-predict','server-rate','laghax','network-play','movement-physics','system-keys']],
    ['Видимость', ['visuals','visual-highlights','world-style','item-animation','overlays']],
    ['AVFX и HDR', ['hdr','avfx','contact-effects','particle-colours','avfx-presets']],
    ['Чат и звук', ['interface','voice','sound']],
    ['Демки', ['demos']],
    ['Свои настройки', ['personal-menus','cvars','interface-style','startup-intro']]
  ];
  Object.assign(c.ui.releaseCta, {ru: 'Скачать клиент'});
  Object.assign(c.ui.docsCta, {ru: 'Руководства'});
  Object.assign(c.ui.tagline, {ru: 'Клиент Quake II от ly'});
  c.meta.title.ru = 'Q2PRO-X — Quake II от ly · Финальный выпуск';
  c.meta.description.ru = 'Q2PRO-X расширяет настройки сетевой игры, видимости и управления Quake II, добавляет перевод чата, личные меню, анализ демок и тренировки с ботами OpenTDM-X.';
  c.docsSection.title.ru = 'Руководства';
  c.docsSection.summary.ru = 'В руководствах описаны пункты меню, значения параметров и порядок настройки; документы открываются для чтения на сайте и скачиваются в формате DOCX.';
  c.docs.Release_Notes.ru.preview = '/q2pro-x/changes?lang=ru';
  c.docs.Release_Notes.ru.dynamicPreview = true;
  // Invalidate previously cached blue HTML previews when their shared style changes.
  const guideRevision = require('./guide-preview').revision;
  for (const doc of Object.values(c.docs)) {
    if (doc.ru.preview.startsWith('/q2pro-x/docs-preview/ru/'))
      doc.ru.preview += (doc.ru.preview.includes('?') ? '&' : '?') + 'appearance=' + guideRevision;
  }
  const docs = {
    Interface_Fonts_Guide: ["Шрифты интерфейса", "Шрифты Windows и TTF/OTF для меню, консоли, браузеров и HUD."],
    Documentation_Index: ['С чего начать', 'Навигатор по руководствам: от установки до подробных настроек.'],
    Release_Notes: ['История изменений', 'Возможности и исправления, вошедшие в клиент после выпуска 1.5.'],
    Interface_Menu_Console_Guide: ['Меню, консоль и оформление', 'Цвета, размеры текста, диалоги, прозрачность и сохранение своих тем.'],
    Cvar_Command_Reference: ['Справочник переменных и команд', 'Назначение настроек, допустимые значения и команды консоли.'],
    Cvars_Cvar_Browser_Guide: ['Поиск настроек', 'Как пользоваться браузером переменных и команд.'],
    Video_Visuals_Guide: ['Изображение и рендер', 'Экран, освещение, тени, постобработка и качество изображения.'],
    HDR_Guide: ['HDR', 'Настройка яркости и вывода на HDR-монитор.'],
    Sound_Guide: ['Звук и музыка', 'Пространственный звук, реверберация и музыкальные настройки.'],
    Voice_Chat_Guide: ['Голосовой чат', 'Выбор микрофона, комнаты и способа передачи голоса.'],
    Controls_Mouse_Zoom_Guide: ['Мышь и управление', 'Режимы ввода, чувствительность, приближение и системные клавиши.'],
    Network_Play_Guide: ['Сетевая игра', 'Частота сервера, пинг, предсказание и сглаживание движения.'],
    Network_God: ['Бог сети', 'Как читать индикаторы соединения и пользоваться диагностикой.'],
    Demo_Browser_Player_Guide: ['Браузер и проигрыватель демок', 'Поиск записей, перемотка, выбор игрока и работа режиссёра.'],
    Game_Statistics_Demo_Auto_Statistics_Guide: ['Статистика матчей', 'Сбор результатов из записей, карты, соперники и история игр.'],
    Live_Item_Timers_Guide: ['Таймеры предметов', 'Отсчёт появления предметов и настройка окна таймеров.'],
    Startup_Intro_Settings_Guide: ['Вступление при запуске', 'Сцена интро, логотип, музыка и способы их отключения.'],
    AVFX_Settings_Guide: ['Погода и окружение AVFX', 'Настройки дождя, снега, воды, тумана и других эффектов.'],
    AVFX_Presets_Guide: ['Пресеты AVFX', 'Выбор готовой сцены, сохранение и переименование своих вариантов.'],
    AVFX_Advanced_Features_Guide: ['Материалы, небо и живность', 'Подробные настройки окружения, отражений и космических объектов.'],
    AVFX_Preset_Generator_Guide: ['Генератор пресетов AVFX', 'Как задать ограничения и получить новые сочетания эффектов.'],
    Visual_Highlights_Guide: ['Подсветка и внешний вид моделей', 'Цвета, контуры, Bloom, части моделей и пресеты игроков по нику.'],
    Single_Player_Mods_Guide: ['Одиночная игра и моды', 'Кампания, мутаторы, тренировки и запуск установленных модов.'],
    AVFX_Contact_Effects_Guide: ['Кровь и следы попаданий', 'Настройки оружия, луж, кратеров, осколков и контактных пресетов.'],
    Particle_Families_Enable_RGB_Guide: ['Частицы и их цвета', 'Включение семейств частиц и выбор цветов в игре и AVFX.'],
    Server_History_Reconnect_Guide: ['Подключение к серверам', 'История посещений, повторный вход и команды подключения.'],
    Surface_Objects_Guide: ['Объекты на поверхностях', 'Размещение и настройка дополнительных деталей окружения.'],
    Lighting_Visibility_Presets_Guide: ['Свет и видимость', 'Готовые пресеты и сохранение своих настроек освещения.'],
    Health_Armor_Ambient_Guide: ['Музыка по здоровью и броне', 'Выбор звукового фона для разных состояний игрока.'],
    Audio_Assets_Guide: ['Свои звуки', 'Подмена звуков и подготовка файлов для игры.'],
    Hit_Feedback_Guide: ['HUD арены и звуки попаданий', 'Точность перестрелки, предупреждения об опасности рейла и нехватке патронов, звуки попаданий.'],
    Console_Chat_Translator_Guide: ['Перевод чата', 'Выбор языка, перевод видимых сообщений и копирование текста.'],
    Console_Categories_Guide: ['Категории консоли', 'Горизонтальные и вертикальные вкладки для разных сообщений.'],
    Personal_Menus_Guide: ['Собственные меню', 'Создание разделов, добавление параметров и выбор их расположения.'],
    OpenTDM_X_Guide: ['Боты OpenTDM-X', 'Карты, соперники, пресеты поведения и обновление ботов.'],
    Visual_Simplification_Guide: ['Визуальное упрощение карты', 'Узоры, цвета и яркость стен, пола и потолка.'],
    Item_Animation_Guide: ['Анимация предметов', 'Прыжки, сжатие и растяжение моделей по группам предметов.']
  };
  for (const d of c.docsSection.items) {
    if (!docs[d.key]) throw new Error('Missing Russian guide introduction: ' + d.key);
    d.title.ru = docs[d.key][0]; d.desc.ru = docs[d.key][1];
  }
  c.release.sectionTitle.ru = 'Установить Q2PRO-X';
  c.release.sectionSummary.ru = 'Windows x64 · Нужны игровые данные оригинального Quake II';
  c.release.sectionBody.ru = ['В архиве находятся клиент, боты OpenTDM-X и руководства. Его можно распаковать как поверх обычного Quake II, так и поверх уже установленного Q2PRO-X.'];
  c.release.quickStartTitle.ru = 'Как запустить в Windows';
  c.release.quickStartSummary.ru = 'После распаковки можно сразу выбрать сервер, кампанию или игру с ботами.';
  c.release.quickStartSteps.ru = [
    {title: '1. Найди папку Quake II', text: 'В ней должен быть каталог baseq2 с игровыми данными. Если у тебя уже есть свои конфиги, сохрани их копию перед обновлением.'},
    {title: '2. Распакуй клиент', text: 'Скачай архив и перенеси всё его содержимое в папку Quake II. Подтверди замену файлов клиента.'},
    {title: '3. Запусти игру', text: 'Открой Q2PRO-X.exe. Выбери разрешение экрана и чувствительность мыши, затем запускай игру из главного меню.'}
  ];
  const captions = {
    about: ['Общий вид клиента','Логотип Q2PRO-X','Дождь, лужи и гроза на q2dm1','Та же карта со снежным покрытием'],
    'world-style': ['Обычный вид карты','Карта с визуальным упрощением','Цвета пола, стен и потолка'],
    'server-rate': ['Частота соединения с сервером в консоли'],
    'personal-menus': ['Свой раздел в игровом меню','Добавление и редактирование пунктов'],
    'interface-style': ['Цвета текста, секций и выделения','Логотип, свечение и молнии','Цвет и эффекты подписи версии','Кнопки интро и музыки','Цвета музыкальной визуализации','Тени текста','Размеры заголовков, секций и пунктов','Выделение с дугами по краям','Цвета кнопок и вкладок консоли','Готовые цветовые темы','Шесть ячеек для своих тем','Цвета диалоговых окон','Размеры текста в диалогах','Диалог в выбранной теме'],
    bots: ['Выбор карты, соперников и настроек OpenTDM-X'],
    interface: ['Категории сообщений в консоли','Перевод чата с сохранением ников игроков'],
    'system-keys': ['Выбор системных клавиш для блокировки'],
    avfx: ['Материалы, растительность и пар','Планеты, корабли и чёрная дыра','Дождь, гроза и изменённое небо','Снег на поверхностях','Молнии над картой','Лужи и стекающая вода','Поверхность воды при погружении','Снежное покрытие вблизи','Попадания оружия в воду','Следы выстрелов на снегу','Готовые пресеты AVFX'],
    hdr: ['Игровая сцена с включённым HDR','Настройки яркости HDR'],
    'avfx-presets': ['Категории готовых пресетов','Сохранение своих вариантов','Генератор пресетов AVFX'],
    laghax: ['Индикатор работы LAGHAX','Настройки сглаживания','Диагностика LAGHAX'],
    'weapon-predict': ['Настройки предсказания оружия','Предсказание полёта ракеты','Проверка работы предсказания'],
    'movement-physics': ['Выбор поведения движения','Сглаживание ступенек'],
    sound: ['Бинауральный звук для наушников','Пресеты реверберации'],
    visuals: ['Настройки подсветки модели','Настройки изображения','Игроки и предметы в матче','Подсветка моделей','Пресеты видимости','Свечение моделей в игре'],
    'visual-highlights': ['Разные цвета частей модели','Цвет, яркость и прозрачность частей модели'],
    overlays: ['Браузер серверов и избранное','Переключение модов','Индикатор LAGHAX во время игры'],
    'startup-intro': ['Вступительная сцена с логотипом'],
    cvars: ['Поиск переменной и её описание','Поиск команд консоли'],
    'network-play': ['Состояние соединения','Обнаруженные проблемы','Рекомендации по настройкам','Справка по показателям'],
    voice: ['Комнаты и настройки микрофона'],
    demos: ['Выбор записи, игрока и режима просмотра','Маршруты игроков и таймеры в записи','Личная статистика по демкам'],
    'single-player-mods': ['Монстры и тренировка на карте для сетевой игры','Меню установленных модов']
  };
  for (const s of c.ruSections) s.images = (s.images || []).map((img, i) => {
    const caption = img.file.startsWith('V16-') ? img.caption.ru : (captions[s.id] && captions[s.id][i]);
    if (!caption) throw new Error('Missing screenshot caption: ' + s.id + '/' + img.file);
    return {...img, caption: {...img.caption, ru: caption}, alt: {...img.alt, ru: caption}};
  });
  // These two weather shots have byte-identical copies in the AVFX gallery.
  // Keep the original assets, but present weather only with its own feature.
  c.ruSections.find(s => s.id === 'about').images = c.ruSections.find(s => s.id === 'about').images.filter(img => !img.file.startsWith('hero_avfx_'));
};

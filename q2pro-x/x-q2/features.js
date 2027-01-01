'use strict';

// Each chapter is in reading order. Its first capture accompanies the story,
// the others are visible below it and in the same keyboard-navigable viewer.
// Gameplay captures without text are shared by both languages.
const shared = new Set(['rdm2-bridge','rdm2-mega','rdm2-rail','timer-dock']);
function photoKey(key, lang) {
  return shared.has(key) ? key : key+'-'+lang;
}

module.exports = function features(t) {
  return [
    {
      id:'configs', label:t('Карта конфигов','Config map'), guide:'transfer',
      title:t('Откуда взялся этот таймер?','Where did that timer come from?'),
      text:t('Набери cl_timer в поиске по карте конфигов. Сразу увидишь команду draw, её координаты и цвет, а справа — файл и номер строки. Даже если один конфиг запускает другой.',
        'Search the config map for cl_timer. You’ll see the draw command, its coordinates and color, plus the source file and line number, even when one config loads another.'),
      detail:t('Переключайся между общими настройками и текущим модом. Меняй бинды, алиасы и переменные прямо в игре. Перед записью X-Q2 делает копию файла, из которой можно вернуть одну настройку, сохранив остальные правки.',
        'Switch between global and mod settings. Edit bindings, aliases and variables in game. X-Q2 backs up the file before saving, so you can restore one setting and keep your other edits.'),
      link:t('Найти, изменить и восстановить настройку','Find, edit and restore a setting'),
      pictures:[['config-map',t('Поиск cl_timer и источник строки draw','Finding cl_timer and the source of a draw entry')]],
    },
    {
      id:'languages', label:t('11 языков','11 languages'), guide:'interface',
      title:t('Выбери язык на глобусе','Pick a language on the globe'),
      text:t('Нажми на вращающуюся Землю под цифрой 2. Выбери язык, и меню вместе с консолью переключатся сразу. Если играешь на разных компьютерах, оставь «Авто».',
        'Click the spinning Earth under the 2. Pick a language and both the menus and console switch immediately. If you play on several PCs, try Auto.'),
      detail:t('Можно читать подсказки, искать настройки и писать в чате на своём языке. Язык можно сменить в любой момент, не выходя из игры.',
        'Read tooltips, search settings and type in chat in your own language. Switch languages at any time without restarting the game.'),
      link:t('Как настроить интерфейс','Customize the interface'),
      pictures:[
        ['globe',t('Глобус и выбор языка в главном меню','Globe and language picker in the main menu')],
        ['home',t('Главное меню','Home screen'),t('Лучами света, молниями и плавностью переходов можно управлять отдельно.','Tune light rays, lightning and menu transitions independently.')],
        ['neon',t('130 тем оформления','130 interface themes'),t('В 30 темах цвета логотипа, меню и браузеров плавно меняются. Если ты задал браузеру свои цвета, они сохранятся.','In 30 themes, colours shift smoothly across the logo, menus and browsers. Browsers with custom colours keep them.')],
        ['browsers',t('Браузеры в одном стиле','Consistent browsers'),t('Настройки браузеров серверов, демо и консольных переменных собраны в одном разделе.','Server, demo and console variable browser settings live in one place.')],
      ],
    },
    {
      id:'chat', label:t('Перевод в консоли','Console translation'), guide:'chat',
      title:t('Набери /pl и пиши по-русски','Type /pl and keep writing in English'),
      text:t('Допиши сообщение на своём языке и нажми Enter. X-Q2 покажет польский перевод прямо в консоли. Проверь текст, поправь его, если нужно, и нажми Enter ещё раз для отправки.',
        'Write your message in your own language and press Enter. X-Q2 puts a Polish draft right in the console. Check it, make any edits, then press Enter again to send.'),
      detail:t('Чтобы перевод увидела только команда, добавь -team после кода языка. Входящие сообщения тоже можно перевести.',
        'Add -team after the language code to send the translation to teammates only. You can translate incoming messages too.'),
      link:t('Перевод, транслит и голосовой чат','Translation, transliteration and voice chat'),
      pictures:[['console',t('Команда /pl в консоли X-Q2','The /pl command in the X-Q2 console')]],
    },
    {
      id:'hud', label:t('HUD и прицел','HUD and crosshair'), guide:'hud',
      title:t('Выдержишь ещё один рейл?','Can you take another rail hit?'),
      text:t('Одного взгляда на HUD хватит, чтобы решить, выходить на мост или вернуться за бронёй. Если обычное попадание из рейлгана станет смертельным, цифры здоровья и брони сменят цвет.',
        'A glance at the HUD can tell you whether to hold the bridge or fall back for armor. When a standard railgun hit would be lethal, your health and armor numbers change color.'),
      detail:t('Передвинь здоровье и броню ближе к прицелу, настрой расстояние между ними и отдельно растяни панель оружия. Сохрани несколько раскладок и переключай их под разные режимы игры.',
        'Move health and armor closer to the crosshair, set the gap between them and resize the weapon bar independently. Save different layouts for different game modes.'),
      link:t('Собрать свой HUD','Build your HUD'),
      pictures:[
        ['arena-hud',t('HUD арены с оружием и боезапасом','Arena HUD with weapons and ammo')],
        ['pick',t('Что на экране настроить?','Pick a setting on screen'),t('Укажи на прицел, оружие или HUD. X-Q2 откроет нужные настройки, даже если ты не знаешь названия команды.','Point at the crosshair, weapon or HUD to reach its settings without knowing a console command.')],
        ['hud',t('Здоровье и броня','Health and armor'),t('Убери лишние панели и оставь в поле зрения только нужные цифры.','Hide extra panels and keep just the numbers you need in view.')],
        ['combat',t('Оружие в бою','Weapons in combat'),t('Настрой предупреждение о боезапасе в выстрелах. Для супердробовика четыре патрона — это два выстрела.','Set a low-ammo warning in shots. Four shells give you two super shotgun blasts.')],
      ],
    },
    {
      id:'mods', label:t('Меню и HUD модов','Mod menus and HUDs'), guide:'bots',
      title:t('Новый интерфейс для знакомых модов','A new look for familiar mods'),
      text:t('Зайди в OpenTDM-X и открой меню мода. Теперь у действий есть иконки и подсказки, выбранная строка выделена, а вверху видно, в каком моде ты находишься.',
        'Open the mod menu in OpenTDM-X. Icons and hints explain each action, the selected row stands out and the header tells you which mod you’re in.'),
      detail:t('В таблице счёта сразу видна разница во фрагах. Игроки, зрители и настройки ботов собраны в отдельных блоках. На тренировке можно выбрать соперника и собрать команды прямо в игре.',
        'See the frag gap at a glance. The scoreboard groups players, spectators and bot settings separately. In practice, choose your opponent and set up teams right in the game.'),
      link:t('Настроить матч с ботами','Set up a bot match'),
      pictures:[
        ['mod',t('Меню OpenTDM-X с подсказками и выбором команды','OpenTDM-X menu with hints and team selection')],
        ['score',t('Таблица счёта','Scoreboard'),t('Счёт, фраги, смерти и пинг на одном экране.','Scores, frags, deaths and ping in one view.')],
        ['teams',t('Состав команды','Team lineup'),t('Выбери, за кого играть и кто будет твоим напарником.','Choose a side and pick your teammate.')],
        ['bots',t('Выбор соперника','Choose an opponent'),t('Сравни уровни ботов и поставь нужного в свободный слот.','Check bot skill levels before filling a slot.')],
      ],
    },
    {
      id:'video', label:t('Vulkan и отклик','Vulkan and latency'), guide:'video',
      title:t('NVIDIA Reflex и Reflex 2 в Vulkan','NVIDIA Reflex and Reflex 2 in Vulkan'),
      text:t('Включи индикатор задержки рендера и сравни Reflex с режимом Reflex + Boost. Экспериментальный Reflex 2 Frame Warp уточняет поворот камеры по последнему движению мыши перед выводом кадра.',
        'Turn on the render latency indicator and compare Reflex with Reflex + Boost. Experimental Reflex 2 Frame Warp adjusts the camera angle using the latest mouse movement just before display.'),
      detail:t('Нажми «Сравнить Vulkan, WGL и EGL». X-Q2 трижды проверит три отрезка матча на q2dm1 в каждом рендере. В одном отчёте ты увидишь частоту кадров и просадки по итогам 27 замеров.',
        'Select “Compare Vulkan, WGL and EGL”. X-Q2 runs three sections of a q2dm1 match three times on each renderer. A single report shows frame rates and lows across all 27 passes.'),
      note:t('С Beta 0.7 обе библиотеки Frame Warp входят в полный комплект и обновление. На совместимой видеокарте с подходящим драйвером включи Reflex или Reflex + Boost, затем Frame Warp.',
        'Since Beta 0.7, both the full package and the update include the two Frame Warp libraries. With a supported GPU and driver, enable Reflex or Reflex + Boost, then Frame Warp.'),
      link:t('Сравнить рендеры и задержку','Compare renderers and latency'),
      pictures:[
        ['latency',t('Reflex и Reflex 2 Frame Warp включены в Vulkan','Reflex and Reflex 2 Frame Warp enabled in Vulkan')],
        ['predict',t('Выстрел без ожидания ответа','Immediate shot feedback'),t('Включи предсказание луча рейла или взрыва ракеты. Эффект появится сразу, попадание и урон определит сервер.','Predict a rail trail or rocket explosion for immediate feedback. The server still decides hits and damage.')],
        ['physics',t('Движение и предсказание','Movement and prediction'),t('Сравни профили движения Q2PRO и «Как r1q2» на одном прыжке. Настрой чувствительность мыши при зуме.','Try the same jump with the Q2PRO and r1q2-like movement profiles. Tune mouse sensitivity while zoomed in.')],
      ],
    },
    {
      id:'network', label:t('Сеть и серверы','Network and servers'), guide:'network',
      title:t('Что случилось в момент рывка?', 'What caused that hitch?'),
      text:t('Открой «Бог сети» в режиме диагностики. Играй как обычно, а после раунда посмотри, что происходило в сети и какие изменения предлагает клиент. В режиме «С подтверждением» ты сам выбираешь, что применить.',
        'Open Network God in diagnostic mode. Play a round, then look back at network events and the changes the client suggests. With confirmation enabled, you decide which adjustments to apply.'),
      detail:t('Сравни фиксированное и адаптивное сглаживание LAGHAX на одном повороте. Его индикатор покажет, как клиент обрабатывает поправки позиции от сервера.',
        'Try the same corner with fixed and adaptive LAGHAX smoothing. The overlay shows how the client handles position corrections from the server.'),
      link:t('Проверить соединение','Check your connection'),
      pictures:[
        ['network',t('Настройки диагностики «Бог сети»','Network God diagnostics')],
        ['laghax',t('Сглаживание движения','Movement smoothing'),t('Настрой интервал коррекции позиции и следи за результатом прямо в матче.','Tune the correction interval and watch the results as you play.')],
        ['server',t('Где сейчас играют друзья?','Where are your friends playing?'),t('Найди сервер по нику игрока. Пробел обновит выбранную строку, а Enter подключит к игре.','Search by player name. Press Space to refresh the selected server and Enter to join.')],
      ],
    },
    {
      id:'practice', label:t('Тренировка','Practice'), guide:'routes',
      title:t('Успей к броне первым','Get to the armor first'),
      text:t('Разметь маршрут на локальной карте и пройди его на время. На каждой контрольной точке увидишь отрыв от личного рекорда. Так проще найти прыжок, на котором теряешь скорость.',
        'Set checkpoints on a local map and run against the clock. Each split shows how far ahead of or behind your personal best you are. Find the jump that costs you speed.'),
      detail:t('Потом сыграй с ботами OpenTDM-X и проверь, работает ли маршрут под огнём. Автоматические таймеры брони и усилений в сети работают только там, где они разрешены.',
        'Then try the route under fire against OpenTDM-X bots. Automatic timers for armor and powerups work online only where permitted.'),
      link:t('Поставить контрольные точки','Set checkpoints'),
      pictures:[
        ['routes',t('Маршруты и контрольные точки','Routes and checkpoints')],
        ['timer-dock',t('Таймеры под оружием','Timers below the weapon bar'),t('Ряды центрируются под оружием. Если места мало, нижние панели поднимаются. Появление LagHax больше не сдвигает таймеры.','Rows stay centered below the weapon bar. The lower HUD moves up to make room. Timers stay put when LagHax appears.')],
        ['timers',t('Живые таймеры','Live item timers'),t('Автозапуск при подборе требует разрешения для этого сервера. Вручную таймеры можно запускать везде.','Starting timers on pickup requires permission for that server. You can start timers manually anywhere.')],
        ['surface',t('Рисунок джампада всегда на виду','Keep jump pads visible'),t('Сохрани разметку площадки, даже если упрощаешь остальные поверхности.','Preserve jump pad markings even when you simplify the rest of the map.')],
      ],
    },
    {
      id:'tricks', label:t('Автотриксы','Automatic tricks'), guide:'routes',
      title:t('Тренировка прыжков','Jump practice'),
      rule:t('В сети автотриксы доступны только там, где они разрешены. Сервер может разрешить автоматические таймеры предметов и при этом запретить автотриксы.',
        'Online, automatic tricks are available only where permitted. A server can allow automatic item timers and still disable automatic tricks.'),
      text:t('Для тренировки доступны 343 маршрута на 18 картах. Назначь клавишу «Ближайший трикс» в разделе «Движение». Ненужные маршруты можно отключить в tricks.cfg.',
        'Practise 343 routes across 18 maps. Bind the Nearest trick key under Movement. You can disable individual routes in tricks.cfg.'),
      example:t('Пример на q2rdm2','Example on q2rdm2'),
      detail:t('В локальной игре подойди к северному мостику и нажми назначенную клавишу. По твоей команде X-Q2 воспроизведёт связку из четырёх прыжков через мегу к рейлу. Повторным нажатием её можно прервать.',
        'In a local game, approach the north bridge and press your assigned key to start a sequence of four jumps via Mega Health to the Railgun. Press it again to cancel.'),
      link:t('Назначить клавишу и настроить tricks.cfg','Set a key and edit tricks.cfg'),
      pictures:[
        ['rdm2-bridge',t('q2rdm2 · Разбег по северному мостику','q2rdm2 · The run along the north bridge')],
        ['rdm2-mega',t('Прыжок к мегаздоровью','The jump to Mega Health'),t('С площадки у меги сразу отталкиваемся для последнего прыжка.','The Mega Health platform is the takeoff point for the final jump.')],
        ['rdm2-rail',t('Финиш у рейлгана','Reaching the Railgun'),t('После приземления остаётся сделать несколько шагов до оружия.','The weapon is a few steps past the landing spot.')],
      ],
    },
    {
      id:'demos', label:t('Разбор матча','Demo review'), guide:'analysis',
      title:t('Как соперник забрал карту?','How did they take control?'),
      text:t('Открой статистику записанной дуэли. Если в ней отмечена серия фрагов, перейди прямо к этому моменту. Замедли воспроизведение и посмотри, кто контролировал ключевые предметы.',
        'Open the stats for a recorded duel. Jump straight to a listed frag streak, slow the replay down and check who held the key items.'),
      detail:t('В многовидовой записи MVD2 можно посмотреть тот же эпизод глазами соперника.',
        'In a multiview MVD2 recording, watch that same exchange from your opponent’s perspective.'),
      link:t('Открыть руководство по аналитике','Explore demo analytics'),
      pictures:[['demo',t('Панель воспроизведения демо','Demo playback controls')],['analysis',t('Аналитика демо','Demo analytics')]],
    },
  ];
};
module.exports.photoKey = photoKey;

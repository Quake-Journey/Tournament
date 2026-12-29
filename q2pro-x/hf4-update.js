'use strict';

// Extend the accepted product tour after both language adapters have run.
module.exports = function updateHF4(c) {
  const newest = require('./screenshots-162.json');
  const shots = require('./final-screenshots.json').filter(x => x.file.startsWith('V16-')).concat(require('./screenshots-161.json'));
  const current = [
    {id:'arena-hud', guide:'Hit_Feedback_Guide', title:{ru:'Точность и предупреждения HUD',en:'Fight accuracy and HUD warnings'},
      body:{ru:["В настройках HUD арены включи «Мало боеприпасов». Задай, сколько выстрелов хочешь оставить в запасе. У супердробовика четыре патрона означают всего два выстрела.", "«Опасность рейла» учитывает здоровье, тип брони и её остаток. Если на сервере изменён урон рейлгана, укажи его в настройках предупреждения.", "Открой «HUD арены» → «Точность перестрелки». Выбери, после какой паузы начинать новую серию. Подвинь счётчик так, чтобы он оставался в поле зрения и не закрывал прицел.", "Клиент считает выстрелы или очереди для рейлгана, пулемёта, чейнгана и обоих дробовиков. Знак ~ означает, что клиент оценил точность по событиям, полученным от сервера."],en:["Enable the low ammo warning in the Arena HUD settings. Set the number of shots you want to keep in reserve. Four shells buy you just two shots with the super shotgun.", "The railgun warning takes your health, armor type and remaining armor into account. If the server uses custom rail damage, enter that value in the warning settings.", "Open Arena HUD → Fight accuracy. Choose how long a pause ends a series. Move the counter close enough to read without covering the crosshair.", "The counter tracks shots or bursts for the railgun, machinegun, chaingun and both shotguns. A tilde (~) marks an estimate based on events the client received from the server."]}},
    {id:'crosshair-distance', guide:'Controls_Mouse_Zoom_Guide', title:{ru:'Прицел на дальней дистанции',en:'Crosshair size at long range'},
      body:{ru:["Открой настройки обычного прицела и выбери «Размер по расстоянию». Если крупный прицел закрывает соперника вдали, уменьши процент конечного размера. Вблизи прицел сохранит привычный размер.", "В примере прицел начинает уменьшаться после 200 единиц и достигает минимального размера на 2200. Сглаживание в 100 мс смягчает переход, когда переводишь взгляд со стены на дальний проход.", "Включи отдельный зум-прицел и открой «Размер зум-прицела вдали». У него свои границы расстояния, сглаживание и размер. Настрой их при включённом приближении, затем отпусти зум и сравни оба прицела на одной цели."],en:["Open the regular crosshair settings and select Distance scaling. If your crosshair covers a distant opponent, lower Far size. The crosshair keeps its usual size up close.", "Here the crosshair starts shrinking at 200 units and reaches its smallest size at 2,200. Smoothing over 100 ms softens the transition when you turn from a nearby wall to a distant doorway.", "Enable a separate zoom crosshair and open Zoom distance scaling. It has its own distance limits, smoothing and size. Adjust them while zoomed in, then release zoom to compare both crosshairs on the same target."]}}
  ];
  for (const groups of [c.ruNavGroups,c.enNavGroups]) {
    const ids=groups.find(([,items])=>items.includes('overlays'))[1];
    if (!ids.includes('arena-hud')) ids.push(...current.map(s=>s.id));
  }
  const collections = [c.sections, c.ruSections, c.enSections];
  for (const list of collections) {
    list.splice(list.findIndex(s=>s.id==='overlays')+1, 0,
      ...current.map(s => ({...s, slug:s.id, summary:{ru:'',en:''}, images:[], bullets:{ru:[],en:[]}})));
    for (const s of list) {
      const extra = shots.filter(x => x.section === s.id).map(x => ({
        file: x.file, caption: {ru:x.ru,en:x.en}, alt: {ru:x.ru,en:x.en}
      }));
      const recent = newest.filter(x => x.section === s.id).map(x => ({
        file:x.file, caption:{ru:x.ru,en:x.en}, alt:{ru:x.ru,en:x.en}
      }));
      s.images = [...recent, ...(s.images || []), ...extra.filter(x => !(s.images || []).some(old => old.file === x.file))];
    }
  }
  const screen = {
    id:'screenshots',slug:'screenshots',icon:'⌖',
    title:{ru:'Скриншоты с координатами',en:'Screenshots with coordinates'},
    summary:{ru:'',en:''},
    body:{
      ru:['Команда screencoor добавляет координаты и угол камеры прямо в имя снимка — например, quake001_(479 -234 -338) -90.jpg. Это удобно, когда нужно показать место на карте или передать разработчику найденную проблему: положение камеры остаётся вместе с изображением.', 'Можно указать JPG, PNG или TGA; без аргумента используется выбранный в настройках формат. Снимок сохраняется в обычную папку screenshots текущего мода.'],
      en:['The screencoor command puts camera coordinates and angle in the screenshot filename, for example quake001_(479 -234 -338) -90.jpg. It keeps the location with the image when you show a spot on a map or report a problem.', 'Choose JPG, PNG or TGA, or omit the argument to use the configured format. The image goes into the current mod’s normal screenshots folder.']
    },
    images:shots.filter(x => x.section === 'screenshots').map(x => ({file:x.file,caption:{ru:x.ru,en:x.en},alt:{ru:x.ru,en:x.en}})),
    guide:'Video_Visuals_Guide',callout:null,bullets:{ru:[],en:[]}
  };
  for (const list of collections) list.splice(list.findIndex(s => s.id === 'demos')+1,0,{...screen});
  for (const groups of [c.ruNavGroups,c.enNavGroups]) {
    const group=groups.find(([,ids])=>ids.includes('demos'));
    if (!group[1].includes('screenshots')) group[1].push('screenshots');
  }
  c.ruNavGroups.find(([,ids])=>ids.includes('demos'))[0]='Демки и снимки';
  c.enNavGroups.find(([,ids])=>ids.includes('demos'))[0]='Demos and screenshots';
  c.release.displayVersion=c.release.version;
  const title='Q2PRO-X '+c.release.displayVersion;
  c.release.version={ru:title+' by ly',en:title+' by ly'};
  c.meta.title={ru:title+' — клиент Quake II от ly',en:title+' — Quake II client by ly'};
  c.ui.releaseCta={ru:'Скачать для Windows x64',en:'Download for Windows x64'};
  c.release.sectionTitle={ru:'Скачать '+title,en:'Download '+title};
  c.release.sectionSummary={ru:'Для запуска понадобятся данные оригинальной Quake II.',en:'Requires the original Quake II game data.'};
  c.release.sectionBody={
    ru:[
      'Если обновление уже скачивается в фоне, при ручной проверке ты увидишь номер версии и ход загрузки. Вторая загрузка не запустится.',
      'В режиме «Модель+части» настройка «Чистые цвета» теперь действует и на оружие в руках других игроков. Выбери белый для рейлгана, и он станет белым. Если хочешь сохранить рисунок текстуры, отключи «Чистые цвета».',
      'В меню ботов OpenTDM-X списки «Ротация карт» и «Стиль по картам» открываются с первого клика. Кнопка «Назад» возвращает в предыдущее меню и больше не открывает список заново.',
      'После возрождения игрока тело на месте гибели сохраняет цвета модели, включая цвета отдельных частей тела.'
    ],
    en:[
      'If an update is already downloading in the background, opening the updater shows the version number and download progress. It won’t start a second download.',
      'In Model parts mode, Fullbright colors now applies to weapons held by other players. Set the railgun color to white and it will look white. Turn Fullbright colors off to keep the weapon texture visible.',
      'In the OpenTDM-X bot menu, Map rotation and Style per map now open with a single click. Back returns to the previous menu without reopening the list.',
      'When a player respawns, the body left behind keeps the model’s colors, including custom colors for individual body parts.'
    ]
  };
};

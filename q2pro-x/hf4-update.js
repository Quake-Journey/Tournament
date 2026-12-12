'use strict';

// Extend the accepted product tour after both language adapters have run.
module.exports = function updateHF4(c) {
  const shots = require('./final-screenshots.json').filter(x => x.file.startsWith('V16-')).concat(require('./screenshots-161.json'));
  const collections = [c.sections, c.ruSections, c.enSections];
  for (const list of collections) {
    for (const s of list) {
      const extra = shots.filter(x => x.section === s.id).map(x => ({
        file: x.file, caption: {ru:x.ru,en:x.en}, alt: {ru:x.ru,en:x.en}
      }));
      s.images = [...(s.images || []), ...extra.filter(x => !(s.images || []).some(old => old.file === x.file))];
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
  c.release.version={ru:'Q2PRO-X 1.6.1 by ly',en:'Q2PRO-X 1.6.1 by ly'};
  c.release.sectionBody.ru.push('Актуальная полная сборка: Q2PRO-X 1.6.1 by ly, 5 декабря 2026 года.');
  c.release.sectionBody.en.push('Current complete build: Q2PRO-X 1.6.1 by ly, December 5, 2026.');
  c.release.latestBetas = {
    href: 'https://t.me/Q2PROX',
    label: {ru: 'Последние беты в Telegram', en: 'Latest betas on Telegram'},
    text: {ru: 'В открытой группе публикуются более свежие тестовые сборки. Последняя полная сборка доступна на этой странице.', en: 'Newer test builds are posted in the public group. The latest full build is available on this page.'}
  };
};

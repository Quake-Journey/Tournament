(() => {
  'use strict';
  const one = selector => document.querySelector(selector);
  const all = selector => Array.from(document.querySelectorAll(selector));
  const media = '/q2pro-x/media/x-q2/';
  const photos = JSON.parse(one('#photos').textContent);
  const expand = one('.film .zoom');
  const label = expand.getAttribute('aria-label').split(' · ')[0];
  const scenes = photos.slice(0,4);
  const viewer = one('#viewer');
  const reader = one('#reader');
  const frame = reader.querySelector('iframe');
  const next = (index, step, size) => (index + Number(step) + size) % size;
  const normalClick = e => !e.button && !e.ctrlKey && !e.shiftKey && !e.altKey && !e.metaKey;

  // Don't fetch off-screen screenshots on the first visit.
  function loadImage(image) {
    if (!image.dataset.src) return;
    image.srcset = image.dataset.srcset;
    image.src = image.dataset.src;
    delete image.dataset.src;
    delete image.dataset.srcset;
  }
  if ('IntersectionObserver' in window) {
    const observer = new IntersectionObserver(entries => {
      entries.forEach(({target,isIntersecting}) => {
        if (!isIntersecting) return;
        loadImage(target);
        observer.unobserve(target);
      });
    }, {rootMargin:'240px 0px'});
    all('img[data-src]').forEach(image => observer.observe(image));
  } else {
    all('img[data-src]').forEach(loadImage);
  }

  function select(group, activate) {
    const buttons = all(group + ' button');
    buttons.forEach((button,i) => button.addEventListener('click', () => {
      buttons.forEach(b => b.setAttribute('aria-pressed',String(b === button)));
      activate(button,i);
    }));
  }
  select('.codes', button => {
    const sample = one('.exchange strong');
    one('.exchange b').textContent = button.textContent;
    sample.textContent = button.dataset.translation;
    const code = button.textContent.slice(1);
    sample.lang = code === 'br' ? 'pt-BR' : code;
  });
  select('#looks', button => {
    const image = one('.compare > img:nth-of-type(2)');
    loadImage(image);
    const key = button.dataset.look;
    image.alt = one('.after').textContent = button.textContent;
    image.srcset = media + key + '-sm.jpg 800w, ' + media + key + '.jpg 1920w';
    image.src = media + key + '-sm.jpg';
  });
  const drag = one('.compare input');
  function compare() {
    one('.compare').style.setProperty('--pos',drag.value+'%');
    drag.setAttribute('aria-valuetext',drag.value+'%');
    one('.before').hidden = drag.valueAsNumber < 25;
    one('.after').hidden = drag.valueAsNumber > 75;
  }
  drag.addEventListener('input', compare);
  compare();

  let scene = 0;
  all('[data-slide]').forEach(button => button.addEventListener('click', () => {
    scene = next(scene,button.dataset.slide,scenes.length);
    const [key,title] = scenes[scene];
    const image = one('#scene');
    one('.hero source').srcset = media + key + '-sm.jpg';
    image.srcset = media + key + '-sm.jpg 1100w, ' + media + key + '.jpg 2560w';
    image.src = expand.href = media + key + '.jpg';
    expand.dataset.shot = key;
    expand.setAttribute('aria-label',label + ' · ' + title);
    one('#counter b').textContent = ('0' + (scene+1)).slice(-2);
  }));

  let index = 0;
  function showShot(step) {
    index = next(index,step,photos.length);
    const [key,title] = photos[index];
    const image = viewer.querySelector('img');
    image.alt = title;
    image.src = media + key + '.jpg';
    viewer.querySelector('span').textContent = (index + 1) + ' / ' + photos.length + ' · ' + title;
  }
  all('[data-shot]').forEach(a => a.addEventListener('click',e => {
    if (!normalClick(e) || !viewer.showModal) return;
    index = photos.findIndex(([key]) => key === a.dataset.shot);
    if (index < 0) return;
    e.preventDefault();
    showShot(0);
    viewer.showModal();
  }));
  viewer.addEventListener('keydown',e => {
    if (e.key === 'ArrowLeft') showShot(-1);
    if (e.key === 'ArrowRight') showShot(1);
  });
  all('[data-move]').forEach(b => b.addEventListener('click',() => showShot(b.dataset.move)));

  // Pause the shared winter effect while a screenshot or a guide is open.
  for (const modal of [reader,viewer]) {
    new MutationObserver(() => document.body.classList.toggle('qpx-modal-locked', reader.open || viewer.open))
      .observe(modal,{attributes:true,attributeFilter:['open']});
  }

  const search = one('.search input');
  const normalize = s => s.toLowerCase().replace(/ё/g,'е');
  const terms = all('.topic').map(item => [item,normalize(item.querySelector('a').textContent + ' ' + item.querySelector('a').dataset.guide)]);
  search.addEventListener('input',() => {
    const words = normalize(search.value).trim().split(/\s+/);
    terms.forEach(([item,text]) => { item.hidden = !words.every(w => text.includes(w)); });
    const shelves = all('.shelf');
    shelves.forEach(s => { s.hidden = !s.querySelector('.topic:not([hidden])'); });
    one('#empty').hidden = shelves.some(s => !s.hidden);
  });
  all('[data-guide]').forEach(a => a.addEventListener('click',e => {
    if (!normalClick(e) || !reader.showModal) return;
    const topic = one('.topic a[data-guide="' + a.dataset.guide + '"]');
    if (!topic) return;
    e.preventDefault();
    one('#direct').href = a.href;
    one('#save').href = topic.nextElementSibling.href;
    frame.title = topic.querySelector('strong').textContent;
    frame.src = a.href + '?preview=1';
    reader.showModal();
  }));
  reader.addEventListener('close', () => frame.removeAttribute('src'));
  window.addEventListener('message',e => {
    if (e.origin === location.origin && e.source === frame.contentWindow && e.data === 'close-xq2-guide') reader.close();
  });
  all('[data-close]').forEach(b => b.addEventListener('click',() => b.closest('dialog').close()));
  [viewer, reader].forEach(dialog => dialog.addEventListener('click',e => {
    if (e.target === dialog) dialog.close();
  }));
})();

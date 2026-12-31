(() => {
  'use strict';
  const one = selector => document.querySelector(selector);
  const articles = [...document.querySelectorAll('.release')];
  const links = [...document.querySelectorAll('.release-list a')];
  const ru = document.documentElement.lang === 'ru';
  const since = one('#since');
  const search = one('.note-search input');
  const results = one('.results');
  const text = results.querySelector('span');
  const latest = articles[0].id;
  const normalize = s => s.toLowerCase().replace(/ё/g,'е');
  const title = i => links[i].querySelector('span').textContent;
  const pageTitle = document.title;
  const index = articles.map(a => ({
    title:normalize(a.querySelector('h2').textContent+' '+a.querySelector('strong').textContent),
    groups:[...a.querySelectorAll('.note-section')].map(section=>({
      section, name:normalize(section.querySelector('h3').textContent),
      lines:[...section.querySelectorAll('li')].map(item=>[item,item.textContent,normalize(item.textContent)])
    }))
  }));

  function highlight(item, original, lower, term) {
    if (!term && item.childElementCount === 0) return;
    item.textContent = '';
    let start = 0, pos;
    while (term && (pos = lower.indexOf(term,start)) !== -1) {
      const mark = document.createElement('mark');
      mark.textContent = original.slice(pos,pos+term.length);
      item.append(original.slice(start,pos),mark);
      start = pos+term.length;
    }
    item.append(original.slice(start));
  }

  function display(hash) {
    const compare = hash.startsWith('since-');
    const target = articles.findIndex(a=>a.id===(compare?hash.slice(6):hash));
    const selected = Math.max(0,target);
    const range = compare && target > 0;
    let query = '';
    if (hash.startsWith('find=')) {
      try { query = decodeURIComponent(hash.slice(5)).slice(0,96); } catch (_) {}
    }
    if (search.value !== query) search.value = query;
    since.value = range ? articles[target].id : '';
    const term = normalize(query.trim());
    const words = term.split(/\s+/);
    const match = s=>words.every(word=>s.includes(word));
    let count = 0;
    articles.forEach((article,i)=>{
      let found = false;
      const data = index[i];
      data.groups.forEach(({section,name,lines})=>{
        let any = false;
        lines.forEach(([item,original,lower])=>{
          const visible = !term || match(data.title+' '+name+' '+lower);
          item.hidden = !visible;
          highlight(item,original,lower,term);
          if (visible) any = true;
        });
        section.hidden = !any;
        if (any) found = true;
      });
      const visible = term ? found : range ? i < target : i===selected;
      article.hidden = !visible;
      if (visible) count++;
      if (visible && !range && !term) links[i].setAttribute('aria-current','page');
      else links[i].removeAttribute('aria-current');
      links[i].classList.toggle('included',!!(visible && (range || term)));
    });
    results.hidden = !term && !range;
    text.textContent = term ? (count ? (ru?'Найдено версий — ':'Releases found · ')+count : (ru?'Ничего не найдено. Попробуй другое слово.':'No matches. Try another word.'))
      : range ? title(target)+' → '+title(0) : '';
    document.title = (term ? '' : (range ? text.textContent : title(selected))+' · ')+pageTitle;
    const nav = one('.release-list');
    const link = links[selected];
    if (nav.scrollWidth > nav.clientWidth) nav.scrollLeft += link.getBoundingClientRect().left - nav.getBoundingClientRect().left - 8;
    if (nav.scrollHeight > nav.clientHeight) nav.scrollTop += link.getBoundingClientRect().top - nav.getBoundingClientRect().top - 12;
    document.querySelectorAll('.lang a').forEach(a=>{ a.hash = location.hash; });
  }
  function go(hash,replace=false) {
    const next = new URL(location.href);
    next.hash = hash;
    if (next.href !== location.href) history[replace?'replaceState':'pushState'](null,'',next);
    display(hash);
    if (!replace) window.scrollTo({top:0,behavior:'instant'});
  }
  one('.history-tools').hidden = false;
  display(location.hash.slice(1));
  window.addEventListener('hashchange',()=>display(location.hash.slice(1)));
  document.querySelectorAll('.history a[href^="#beta-"]').forEach(a=>a.addEventListener('click',e=>{
    if (e.button || e.ctrlKey || e.shiftKey || e.altKey || e.metaKey) return;
    e.preventDefault();
    go(a.hash.slice(1));
    if (!a.closest('.release-list')) one('.release:not([hidden])').focus({preventScroll:true});
  }));
  since.addEventListener('change',()=>go(since.value ? 'since-'+since.value : latest));
  search.addEventListener('input',()=>{
    const value = search.value;
    go(value ? 'find='+encodeURIComponent(value) : latest,location.hash.startsWith('#find='));
  });
  const viewer = one('#viewer');
  const image = viewer.querySelector('img');
  const close = viewer.querySelector('[data-close]');
  function changeShot(figure,choice) {
    const shot = figure.querySelector('.release-shot');
    const preview = shot.querySelector('img');
    const label = choice.title;
    figure.querySelectorAll('.frames a').forEach(button=>button.setAttribute('aria-current',String(choice===button)));
    figure.querySelector('figcaption span').textContent = label;
    shot.href = choice.href;
    shot.setAttribute('aria-label',shot.dataset.expand+' · '+label);
    preview.src = choice.href.replace(/\.jpg$/,'-sm.jpg');
    preview.alt = label;
    if (viewer.open) showShot(shot);
  }
  function showShot(shot) {
    image.src = shot.href;
    image.alt = shot.querySelector('img').alt;
    viewer.querySelector('span').textContent = image.alt;
  }
  document.querySelectorAll('.frames a').forEach(choice=>choice.addEventListener('click',e=>{
    if (e.button || e.ctrlKey || e.shiftKey || e.altKey || e.metaKey) return;
    e.preventDefault();
    changeShot(choice.closest('figure'),choice);
  }));
  let current;
  function step(delta) {
    const frames = [...current.querySelectorAll('.frames a')];
    if (!frames.length) return;
    const i = frames.findIndex(button=>button.getAttribute('aria-current')==='true');
    changeShot(current,frames[(i + delta + frames.length) % frames.length]);
  }
  viewer.querySelectorAll('[data-step]').forEach(button=>button.addEventListener('click',()=>step(Number(button.dataset.step))));
  viewer.addEventListener('keydown',e=>{
    if (e.key==='ArrowLeft') step(-1);
    if (e.key==='ArrowRight') step(1);
  });

  document.querySelectorAll('.release-shot').forEach(a=>a.addEventListener('click',e=>{
    if (!viewer.showModal || e.button || e.ctrlKey || e.shiftKey || e.altKey || e.metaKey) return;
    e.preventDefault();
    current = a.closest('figure');
    showShot(a);
    viewer.querySelectorAll('[data-step]').forEach(b=>b.hidden=!current.querySelector('.frames'));
    viewer.showModal();
    document.body.classList.add('qpx-modal-locked');
  }));
  viewer.addEventListener('close',()=>document.body.classList.remove('qpx-modal-locked'));
  viewer.addEventListener('click',e=>{ if(e.target === viewer) viewer.close(); });
  close.addEventListener('click',()=>viewer.close());
})();

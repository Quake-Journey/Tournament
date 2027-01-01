'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const preview = require('../tools/preview-clients.cjs');
const dir = path.join(__dirname, '../media/x-q2');
const notes = require('../x-q2/beta-notes.json');
const docVersion = '?v='+encodeURIComponent(Object.keys(notes)[0]);
const ids = ['install','transfer','servers','chat','interface','video','visibility','controls','network','hud','bots','routes','timers','demos','analysis'];

let server;
let base;
test.before(async () => {
  server = preview().listen(0, '127.0.0.1');
  await new Promise(resolve => server.once('listening',resolve));
  base = 'http://127.0.0.1:' + server.address().port;
});
test.after(() => server.close());
async function read(url, mime) {
  const response = await fetch(base + url);
  assert.equal(response.status, 200, url);
  assert.ok(response.headers.get('content-type').includes(mime), url);
  return response;
}
for (const lang of ['ru','en']) {
  test('default product, accessible selector and closed beta · ' + lang, async () => {
    const home = await (await read('/?lang='+lang,'text/html')).text();
    assert.match(home,/class="client-switch" data-client="q2pro-x"/);
    assert.ok(home.includes('href="/x-q2?lang='+lang+'"'));
    const page = await (await read('/x-q2?lang='+lang,'text/html')).text();
    assert.ok(page.includes('<html lang="'+lang+'"'));
    assert.match(page,/class="client-switch" data-client="x-q2"/);
    assert.ok(page.includes('href="/q2pro-x?lang='+lang+'"'));
    assert.ok(page.includes(lang==='ru'?'Закрытая бета для подписчиков Boosty':'Closed beta for Boosty subscribers'));
    assert.ok(page.includes('href="https://boosty.to/quakejourney"'));
    assert.doesNotMatch(page,/href="[^"]*(?:\.exe|\.zip|\.7z|\.rar|\/releases\/|#download|t\.me\/)/i);
    assert.equal((page.match(/class="topic"/g)||[]).length, ids.length);
    assert.equal((page.match(/class="docx"/g)||[]).length, ids.length);
    for(const id of ids) {
      assert.ok(page.includes('href="/x-q2/guides/'+lang+'/'+id+'"'));
      assert.ok(page.includes('href="/q2pro-x/media/x-q2/docs/'+lang+'/X-Q2_'+id+'_'+lang.toUpperCase()+'.docx'+docVersion+'"'));
    }
    assert.match(page, /343 /);
    const pitch = page.match(/<p class="pitch">([^<]+)<\/p>/)[1];
    const meta = page.match(/<meta name="description" content="([^"]+)"/)[1];
    assert.doesNotMatch(pitch + meta, /автотрикс|automatic trick/i);
    const tricks = page.split('id="tricks"')[1].split('</section>')[0];
    const rule = tricks.match(/<aside><strong>([^<]+)<\/strong><\/aside>/)[1];
    assert.match(rule, lang==='ru' ? /только там, где они разрешены/ : /only where permitted/);
    assert.match(rule, lang==='ru' ? /автоматические таймеры предметов/ : /automatic item timers/);
    assert.ok(tricks.indexOf(rule) < tricks.indexOf('<p>'));
    assert.equal(tricks.match(/<h2[^>]*>([^<]+)<\/h2>/)[1],lang==='ru'?'Тренировка прыжков':'Jump practice');
    const scope = tricks.indexOf(lang==='ru'?'343 маршрута на 18 картах':'343 routes across 18 maps');
    const example = lang==='ru'?'Пример на q2rdm2':'Example on q2rdm2';
    assert.ok(scope > tricks.indexOf(rule) && tricks.indexOf(example) > scope);
    assert.ok(tricks.includes('<strong>'+example+'</strong>'));
    assert.match(tricks, lang==='ru' ? /Повторным нажатием.*прервать/ : /Press it again to cancel/);
    assert.ok(page.includes('q2rdm2:3') && page.includes('tricks.cfg'));
    assert.doesNotMatch(page,/В архивы beta 0\.6|beta 0\.6 packages do not include/i);
    const [,photos] = page.match(/id="photos">([^<]+)<\/script>/);
    const keys = JSON.parse(photos).map(([name])=>name);
    assert.equal(new Set(keys).size,keys.length);
    assert.ok(page.includes(lang==='ru'?'Текущий статус: <strong>Закрытая бета':'Current status: <strong>Closed beta'));
    assert.match(page, /Vulkan · WGL · EGL<\/b>Reflex (и|and) Reflex 2/);
    assert.match(page, /NVIDIA Reflex 2|NVIDIA Reflex (и|and) Reflex 2/);
    assert.equal((page.match(/data-translation=/g)||[]).length,11);
    assert.match(page, /<b>\/pl<\/b>/);
    const gallery = page.slice(page.indexOf('id="gallery"'),page.indexOf('id="guides"'));
    const inline = Array.from(gallery.matchAll(/data-shot="([^"]+)"/g),m=>m[1]);
    assert.deepEqual(inline.sort(),[...keys].sort());
    assert.doesNotMatch(gallery,/<(?:figure|section|article) [^>]*hidden|class="more"|id="choose-feature"/);
    for(const localized of ['home','hud','combat','demo','globe','console','pick','mod','teams','score','bots','latency','network']) {
      assert.ok(keys.includes(localized+'-'+lang));
    }
    for (const key of ['config-map-'+lang,'timer-dock','rdm2-bridge','rdm2-mega','rdm2-rail']) {
      assert.ok(keys.includes(key),key);
    }
    for(const key of keys) {
      for(const size of ['','-sm']) {
        const name = key+size+'.jpg';
        const img = await read('/q2pro-x/media/x-q2/'+name, 'image/jpeg');
        const bytes = Buffer.from(await img.arrayBuffer());
        assert.ok(bytes.equals(fs.readFileSync(path.join(dir,name))), name);
        assert.equal(bytes.readUInt16BE(0),0xffd8,name);
        assert.ok(bytes.length < (size ? 135000 : 500000),name);
      }
    }
  });
  test('all previews, full guides and offline Word documents · ' + lang, async () => {
    for(const id of ids) {
      const url = '/x-q2/guides/'+lang+'/'+id;
      const full = await (await read(url,'text/html')).text();
      const embedded = await (await read(url+'?preview=1','text/html')).text();
      assert.equal(full.match(/<main>.*<\/main>/s)[0],embedded.match(/<main>.*<\/main>/s)[0]);
      assert.doesNotMatch(embedded,/<nav>|undefined/);
      if (id==='routes') assert.ok(full.includes('q2rdm2:3') && full.includes('tricks.cfg') && full.includes('xq2_trick'));
      if (id==='transfer') assert.ok(full.includes(lang==='ru'?'Карта конфигов':'Config map'));
      const name = 'X-Q2_'+id+'_'+lang.toUpperCase()+'.docx';
      const link = '/q2pro-x/media/x-q2/docs/'+lang+'/'+name+docVersion;
      assert.ok(full.includes('download href="'+link+'"'));
      const direct = await read(link.split('?')[0],'wordprocessingml.document');
      const doc = await read(link,'wordprocessingml.document');
      const bytes = Buffer.from(await doc.arrayBuffer());
      assert.ok(bytes.equals(Buffer.from(await direct.arrayBuffer())));
      assert.equal(bytes.readUInt32LE(0),0x04034b50);
      assert.ok(bytes.equals(fs.readFileSync(path.join(dir,'docs',lang,name))));
    }
  });
}
test('missing guide pages do not fall back to another language or file',async () => {
  for (const uri of ['/x-q2-other','/x-q2/private','/x-q2/guides/de/install','/x-q2/guides/en/unknown','/x-q2/guides/ru/constructor','/x-q2/guides/ru/start.json']) {
    assert.equal((await fetch(base+uri)).status,404,uri);
  }
});

test('theme cookie follows the reader across both products and guide previews',async () => {
  for (const mode of ['light','dark','auto','winter']) {
    for(const entry of ['/q2pro-x','/x-q2']) {
      const first = await read(entry+'?theme='+mode,'text/html');
      const cookie = first.headers.get('set-cookie');
      assert.equal(cookie.split(';')[0], 'qpx_theme='+mode);
      assert.ok(cookie.split('; ').includes('Path=/'));
      await first.text();
      for(const path of ['/q2pro-x','/x-q2','/x-q2?view=changes','/x-q2/guides/en/video','/x-q2/guides/ru/video?preview=1']){
        const r = await fetch(base+path,{headers:{cookie:cookie.split(';')[0]}});
        const html = await r.text();
        assert.equal(r.status,200);
        assert.ok(html.includes('data-qpx-theme-mode="'+mode+'"'),path);
        if (!path.includes('/guides/')) {
          assert.ok(html.includes('data-qpx-theme-select'));
          assert.ok(html.includes('<option value="'+mode+'" selected>'));
        } else {
          assert.match(html,/Reflex 2 Frame Warp/);
        }
      }
    }
  }
});

test('only releases for testers appear in the X-Q2 history and both languages agree',()=>{
  const keys = Object.keys(notes);
  assert.deepEqual(keys.slice(keys.indexOf('0.8')),['0.8','0.7','0.6','0.5-hf3','0.5-hf2','0.5-hf1','0.5','0.4','0.3-hf1','0.3','0.2-hf1','0.2']);
  for (const [i,key] of keys.entries()){
    const entry = notes[key];
    assert.match(entry.date,/^\d{4}-\d\d-\d\d$/);
    if(i)assert.ok(notes[keys[i-1]].date>=entry.date);
    assert.deepEqual(entry.ru.map(s=>s.items.length),entry.en.map(s=>s.items.length));
    for (const group of [...entry.ru,...entry.en]){
      assert.ok(group.title && group.items.length && group.items.every(t=>t.trim().length));
    }
  }
});

for (const lang of ['ru','en']) {
  test('X-Q2 release history, gallery and links · '+lang,async()=>{
    const home = await (await read('/x-q2?lang='+lang,'text/html')).text();
    const [url] = home.match(/\/x-q2\?view=changes&amp;lang=(?:ru|en)/);
    assert.ok(url.endsWith('='+lang));
    const button = home.split('<div class="buttons">')[1].split('</a>')[0];
    assert.ok(button.includes(url) && button.includes('Beta '+Object.keys(notes)[0].replace('-hf',' HF')));
    const html = await (await read(url.replace('&amp;','&'),'text/html')).text();
    assert.ok(html.includes('lang="'+lang+'"') && html.includes('href="/x-q2?lang='+lang+'"'));
    assert.ok(html.includes(lang==='ru'?'История изменений':'Release notes'));
    assert.ok(html.includes(lang==='ru'?'Что изменилось с':'Changes since'));
    assert.doesNotMatch(html,/href="[^"]*\.(?:exe|zip|7z|rar)"/i);
    assert.doesNotMatch(html,/O:\\Claude2|C:\\Users|undefined\.jpg|d="undefined"/);
    const rows = [...html.matchAll(/<article class="release" id="([^"]+)"[^>]*>([\s\S]+?)<\/article>/g)];
    assert.deepEqual(rows.map(m=>m[1]),Object.keys(notes).map(key=>'beta-'+key.replaceAll('.','-')));
    assert.ok(rows[0][2].includes('loading="eager"'));
    assert.ok(rows.slice(1).every(row=>row[2].includes('loading="lazy"')));
    const current08 = rows.find(row=>row[1]==='beta-0-8')[2];
    assert.match(current08,/2027-01-01/);
    assert.ok(current08.includes('href="#beta-0-7"'));
    assert.equal((current08.match(/<li>/g)||[]).length,29);
    assert.equal((current08.match(/<section class="note-section">/g)||[]).length,7);
    assert.match(current08,/cl_trick_messages/);
    assert.match(current08,/cl_menu_alpha/);
    assert.doesNotMatch(current08,/\bF7\b/);
    for(const shot of ['neon-home','gears','neon','renderers','sights']){
      assert.ok(current08.includes('/'+shot+'-'+lang+'.jpg'),shot);
    }
    const current07 = rows.find(row=>row[1]==='beta-0-7')[2];
    assert.match(current07,/2026-12-31/);
    assert.match(current07,/sv_trickses_enabled/);
    const rule = current07.match(/<aside class="caveat">([^<]+)<\/aside>/)[1];
    assert.match(rule,lang==='ru' ? /для каждой функции.*отдельно/i : /each feature separately/i);
    const changes = notes['0.7'][lang].find(section=>section.title.includes('343 '));
    assert.match(changes.items[0],/sv_trickses_enabled/);
    assert.match(changes.items[0],lang==='ru' ? /независимо от автоматических таймеров/ : /independently of automatic item timers/);
    assert.match(current07,/343 /);
    assert.ok(current07.includes('config-map-'+lang+'-sm.jpg'));
    for (const shot of ['config-map-'+lang,'timer-dock','rdm2-bridge','rdm2-mega','rdm2-rail']) {
      assert.ok(current07.includes('/'+shot+'.jpg'),shot);
    }
    assert.equal((current07.match(/<li>/g)||[]).length,18);
    for (const [i,[,id,article]] of rows.entries()){
      assert.ok(html.includes('href="#'+id+'"'));
      const record = Object.values(notes)[i];
      assert.ok(article.includes(record.date));
      assert.equal((article.match(/<li>/g)||[]).length, record[lang].flatMap(g=>g.items).length);
      assert.ok(article.includes('href="/x-q2/guides/'+lang+'/'));
      for(const [,name] of article.matchAll(/(?:href|src)="\/q2pro-x\/media\/x-q2\/([^"]+\.jpg)"/g)){
        assert.ok(fs.existsSync(path.join(dir,name)),name);
        assert.ok(fs.existsSync(path.join(dir,name.replace(/(?:-sm)?\.jpg$/,'-sm.jpg'))),name);
      }
    }
  });
}

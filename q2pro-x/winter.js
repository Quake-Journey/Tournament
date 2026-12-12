'use strict';
function holiday() {
  const root=document.documentElement;
  const toggle=document.querySelector('[data-winter-bells]');
  if (!toggle) return;
  const motion=window.matchMedia('(prefers-reduced-motion: reduce)');
  let frame=0, last=0, canvas, ctx, flakes=[], timer, audio;
  let bells=true;
  try { bells=localStorage.getItem('qpx-winter-bells')!=='off'; } catch (_) {}
  const active=()=>root.dataset.qpxThemeMode==='winter'&&!document.hidden;
  const sprites=[];
  let width=0, height=0, nextShell=0, shellIndex=0, bursts=[];
  const palette=[['#ffcc7b','#fff1d2'],['#ed8491','#f5d399'],['#7ecaca','#d9efc2']];
  const tau=Math.PI*2;
  function crystal(kind) {
    const tile=document.createElement('canvas');
    tile.width=tile.height=96;
    const g=tile.getContext('2d');g.translate(48,48);
    g.strokeStyle=['#e1f1f8','#f4f3e7','#d1edf1'][kind];g.lineWidth=2.8;g.lineCap='round';
    g.beginPath();
    for(let arm=0;arm<6;arm++){
      g.moveTo(0,0);g.lineTo(0,-40);
      for(const [distance,length] of [[13,10],[23,11],[32,kind===1?3:7]]){
        for(const side of [-1,1]){
          g.moveTo(0,-distance);g.lineTo(side*length,-distance-length*.8);
          if(kind===2&&distance===23){g.moveTo(side*length*.58,-distance-length*.49);g.lineTo(side*length*.58,-distance-length*1.16)}
        }
      }
      if(kind===1){g.moveTo(0,-12);g.lineTo(8,-20);g.lineTo(0,-26);g.lineTo(-8,-20);g.closePath()}
      if(kind===0){g.moveTo(0,-7);g.lineTo(6,-4)}
      g.rotate(tau/6);
    }
    g.stroke();return tile;
  }
  function size() {
    if (!canvas) return;
    width=innerWidth;height=innerHeight;
    const scale=Math.min(devicePixelRatio||1,2,Math.sqrt(6000000/(width*height)));
    canvas.width=Math.round(width*scale);canvas.height=Math.round(height*scale);
    ctx.setTransform(canvas.width/width,0,0,canvas.height/height,0,0);
    if(!sprites.length)for(let k=0;k<3;k++)sprites.push(crystal(k));
    const count=Math.max(40,Math.min(190,Math.ceil(width*height/17000)));
    flakes=Array.from({length:count},(_,i)=>{
      const detailed=i%4===0,near=i%12===0;
      const span=near?19+Math.random()*13:detailed?9+Math.random()*9:1.6+Math.random()*3;
      return {x:Math.random()*width,y:Math.random()*height,span,sprite:detailed?sprites[(i/4)%3]:null,
        alpha:near?.57:detailed?.48:.35,t:Math.random()*tau,spin:(Math.random()-.5)*.8,
        angle:Math.random()*tau,speed:(near?26:14)+Math.random()*22};
    });
  }
  function launch() {
    const variant=shellIndex++%3;
    const margin=width*(.08+Math.random()*.11);
    const x=shellIndex%2?width-margin:margin;
    const y=height*(.18+Math.random()*.24);
    const radius=Math.min(175,Math.max(52,Math.min(width,height)*.15));
    const stars=Array.from({length:variant===1?56:76},(_,i)=>{
      const angle=variant===1?(i%28)*tau/28:Math.random()*tau;
      const speed=variant===1?(i<28?.65:1):.28+.72*Math.sqrt(Math.random());
      return {dx:Math.cos(angle)*radius*speed,dy:Math.sin(angle)*radius*speed,
        life:1.15+Math.random()*(variant===2?1.55:.95),colour:palette[variant][i%5===0?1:0],glitter:i%5===0};
    });
    bursts.push({x,y,age:-.72,radius,stars,variant});
  }
  function fireworks(dt) {
    nextShell-=dt;
    if(nextShell<=0){launch();nextShell=3.8+Math.random()*2.2}
    for(const b of bursts){
      b.age+=dt;
      if(b.age<0){
        const rise=-b.age/.72,py=b.y+rise*rise*b.radius*1.65;
        ctx.globalAlpha=.72;ctx.strokeStyle='#f9c886';ctx.lineWidth=1.35;
        ctx.beginPath();ctx.moveTo(b.x,py);ctx.lineTo(b.x,py+4+rise*12);ctx.stroke();continue;
      }
      const t=b.age,drag=1-Math.exp(-1.85*t),previous=Math.max(0,t-(b.variant===2?.27:.16)),prevDrag=1-Math.exp(-1.85*previous);
      const gravity=b.radius*(b.variant===2?.29:.18);
      for(const star of b.stars){
        if(t>=star.life)continue;
        const alpha=Math.min(1,(star.life-t)*1.6);
        const x=b.x+star.dx*drag,y=b.y+star.dy*drag+gravity*t*t;
        ctx.globalAlpha=alpha*.86;ctx.strokeStyle=star.colour;ctx.lineWidth=1.15;
        ctx.beginPath();ctx.moveTo(b.x+star.dx*prevDrag,b.y+star.dy*prevDrag+gravity*previous*previous);
        ctx.lineTo(x,y);ctx.stroke();ctx.fillStyle=star.colour;ctx.fillRect(x-.65,y-.65,1.3,1.3);
        if(star.glitter){
          const light=alpha*(.55+.45*Math.sin(star.dx+13*t));
          ctx.globalAlpha=light*.16;ctx.beginPath();ctx.arc(x,y,3.8,0,tau);ctx.fill();
          ctx.globalAlpha=light;ctx.fillRect(x-1,y-1,2,2);
        }
      }
    }
    bursts=bursts.filter(b=>b.age<2.8);
    ctx.globalAlpha=1;
  }
  function draw(now) {
    frame=requestAnimationFrame(draw);
    if(now-last<33)return;
    const dt=Math.min(.09,(now-last)/1000);last=now;
    ctx.clearRect(0,0,width,height);fireworks(dt);
    for(const f of flakes){
      f.y+=dt*f.speed;f.x+=dt*(5+Math.sin(now*.00044+f.t)*12);
      if(f.y>height+f.span){f.y=-f.span;f.x=Math.random()*width}
      if(f.x>width+f.span)f.x=-f.span;
      if(f.x < -f.span)f.x=width+f.span;
      ctx.globalAlpha=f.alpha;
      if(f.sprite){
        f.angle+=dt*f.spin;
        ctx.save();ctx.translate(f.x,f.y);ctx.rotate(f.angle);ctx.drawImage(f.sprite,-f.span/2,-f.span/2,f.span,f.span);ctx.restore();
      }else{
        ctx.fillStyle='#e6f4f2';ctx.beginPath();ctx.arc(f.x,f.y,f.span/2,0,tau);ctx.fill();
      }
    }
    ctx.globalAlpha=1;
  }
  function chime() {
    if (!active()||!bells||!audio||audio.state!=='running')return;
    [784,988,1175,1568].forEach((hz,i)=>{
      const start=audio.currentTime+[0,.24,.53,1.04][i];
      for(const [multiple,level] of [[1,.026],[2.68,.005],[4.12,.002]]){
        const osc=audio.createOscillator(),gain=audio.createGain();
        osc.frequency.value=hz*multiple;gain.gain.setValueAtTime(.00001,start);
        gain.gain.exponentialRampToValueAtTime(level,start+.009);
        gain.gain.exponentialRampToValueAtTime(.00001,start+1.6);
        osc.connect(gain);gain.connect(audio.destination);osc.start(start);osc.stop(start+1.65);
      }
    });
  }
  function syncMotion(){
    if(frame)cancelAnimationFrame(frame);frame=0;
    if(canvas){canvas.remove();canvas=null}
    bursts=[];nextShell=.25;
    if(active()&&!motion.matches&&!document.body.classList.contains('qpx-modal-locked')){
      canvas=document.createElement('canvas');canvas.className='qpx-snow';
      canvas.setAttribute('aria-hidden','true');document.body.appendChild(canvas);
      ctx=canvas.getContext('2d');if(ctx){size();last=performance.now();frame=requestAnimationFrame(draw)}
    }
  }
  function sync(){
    syncMotion();clearInterval(timer);
    toggle.setAttribute('aria-pressed',String(bells));
    if(active()&&bells&&audio){audio.resume().then(()=>{if(active()&&bells)chime()}).catch(()=>{});timer=setInterval(chime,26000)}
    else if(audio)audio.suspend().catch(()=>{});
  }
  function unlock(){
    const C=window.AudioContext||window.webkitAudioContext;
    if(active()&&bells&&!audio&&C){audio=new C();sync()}
  }
  toggle.addEventListener('click',()=>{
    bells=!bells;try{localStorage.setItem('qpx-winter-bells',bells?'on':'off')}catch(_){}
    if(bells&&!audio)unlock();else sync();
  });
  const firstGesture=e=>{if(!toggle.contains(e.target))unlock()};
  document.addEventListener('pointerdown',firstGesture,{passive:true});
  document.addEventListener('keydown',firstGesture);
  new MutationObserver(sync).observe(root,{attributes:true,attributeFilter:['data-qpx-theme-mode']});
  new MutationObserver(syncMotion).observe(document.body,{attributes:true,attributeFilter:['class']});
  document.addEventListener('visibilitychange',sync);motion.addEventListener('change',syncMotion);
  window.addEventListener('resize',size,{passive:true});sync();
}
module.exports=';('+holiday.toString()+')();';


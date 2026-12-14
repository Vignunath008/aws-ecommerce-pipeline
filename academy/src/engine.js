/* ---------- helpers ---------- */
const $=s=>document.querySelector(s);
const esc=s=>String(s).replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
const strip=h=>h.replace(/<[^>]+>/g,'');
const store={get(k,d){try{const v=localStorage.getItem('opa.'+k);return v?JSON.parse(v):d}catch(e){return d}},set(k,v){try{localStorage.setItem('opa.'+k,JSON.stringify(v))}catch(e){}}};
const RM=matchMedia('(prefers-reduced-motion: reduce)').matches;
const NARROW=matchMedia('(max-width:1180px)');
const KIND={file:['var(--bluei)','file'],bad:['var(--red)','problem'],ctl:['var(--lil)','control'],data:['var(--org)','clean data'],sql:['var(--tealI)','query'],ok:['var(--green)','success']};
const S={done:store.get('done',{}),labs:store.get('labs',{}),seen:store.get('seen',{}),open:store.get('open',{m1:true}),lvl:'All',view:'welcome',step:0,paused:false};
const save=()=>{store.set('done',S.done);store.set('labs',S.labs);store.set('seen',S.seen);store.set('open',S.open)};
const lesson=id=>L.find(l=>l.id===id);

/* ---------- stage drawing ---------- */
const iso=(w,h,top,side,front)=>`<path d="M0 ${-h} L${w} ${-h-w/2} L${2*w} ${-h} L${w} ${-h+w/2}Z" fill="${top}" stroke="var(--ink)" stroke-width="1.6" stroke-linejoin="round"/><path d="M0 ${-h} L${w} ${-h+w/2} L${w} ${w/2} L0 0Z" fill="${front}" stroke="var(--ink)" stroke-width="1.6" stroke-linejoin="round"/><path d="M${w} ${-h+w/2} L${2*w} ${-h} L${2*w} 0 L${w} ${w/2}Z" fill="${side}" stroke="var(--ink)" stroke-width="1.6" stroke-linejoin="round"/>`;
const shadow=(rx=46)=>`<ellipse cx="0" cy="26" rx="${rx}" ry="${rx*.28}" fill="var(--ink)" opacity=".09"/>`;
const ICON={
 person:()=>shadow(38)+`<rect x="-30" y="-6" width="34" height="24" rx="3" fill="var(--blue)" stroke="var(--ink)" stroke-width="1.6"/><path d="M-36 18h46l-4 6h-38z" fill="var(--paper)" stroke="var(--ink)" stroke-width="1.6" stroke-linejoin="round"/><path d="M-24 3h22M-24 9h14" stroke="var(--ink)" stroke-width="1.4"/><circle cx="20" cy="-30" r="11" fill="#f1d3b6" stroke="var(--ink)" stroke-width="1.6"/><path d="M6 24c0-22 4-36 14-36s14 14 14 36z" fill="var(--org)" stroke="var(--ink)" stroke-width="1.6"/>`,
 bucket:(c='var(--sand)')=>shadow(40)+`<path d="M-34 -22 L-26 22 Q0 32 26 22 L34 -22" fill="${c}" stroke="var(--ink)" stroke-width="1.6" stroke-linejoin="round"/><ellipse cx="0" cy="-22" rx="34" ry="10" fill="var(--paper)" stroke="var(--ink)" stroke-width="1.6"/><path d="M-30 0 Q0 9 30 0" fill="none" stroke="var(--ink)" stroke-width="1.2" opacity=".5"/><rect x="-10" y="-30" width="18" height="13" rx="1.5" fill="var(--paper)" stroke="var(--ink)" stroke-width="1.3" transform="rotate(-8)"/>`,
 bucket2:()=>ICON.bucket('var(--teal)'),
 quar:()=>ICON.bucket('var(--rose)')+`<circle cx="22" cy="-30" r="10" fill="var(--red)" stroke="var(--ink)" stroke-width="1.5"/><path d="M18 -34l8 8M26 -34l-8 8" stroke="#fff" stroke-width="2"/>`,
 lambda:()=>shadow(44)+`<g transform="translate(-36 12)">${iso(36,40,'var(--pop)','var(--org)','var(--popd)')}</g><text x="-18" y="4" font-size="28" font-weight="800" text-anchor="middle" fill="var(--ink)">λ</text>`,
 airflow:()=>shadow(40)+`<circle r="30" fill="var(--paper)" stroke="var(--ink)" stroke-width="1.6"/>${[0,90,180,270].map((a,i)=>`<path d="M0 0 C 6 -10 18 -22 6 -28 C -2 -30 -4 -12 0 0Z" fill="${['var(--org)','var(--teal)','var(--lilac)','var(--blue)'][i]}" stroke="var(--ink)" stroke-width="1.4" transform="rotate(${a})"/>`).join('')}<circle r="4" fill="var(--ink)"/>`,
 glue:()=>shadow(52)+`<g transform="translate(-44 18)">${iso(44,34,'var(--mint)','#9cc98f','var(--paper)')}</g><path d="M14 -40v-16h10v12" fill="var(--paper)" stroke="var(--ink)" stroke-width="1.6"/><g transform="translate(-22 -2) rotate(12)"><circle r="11" fill="var(--sand)" stroke="var(--ink)" stroke-width="1.5"/>${[0,45,90,135].map(a=>`<rect x="-2.5" y="-15" width="5" height="30" fill="var(--sand)" stroke="var(--ink)" stroke-width="1.2" transform="rotate(${a})"/>`).join('')}<circle r="8" fill="var(--sand)"/><circle r="3.5" fill="var(--paper)" stroke="var(--ink)" stroke-width="1.3"/></g>`,
 redshift:()=>shadow(46)+[16,-4,-24].map((y,i)=>`<path d="M-34 ${y-10} v16 a34 10 0 0 0 68 0 v-16" fill="${['var(--lilac)','var(--blue)','var(--lilac)'][i]}" stroke="var(--ink)" stroke-width="1.6"/><ellipse cx="0" cy="${y-10}" rx="34" ry="10" fill="var(--paper)" stroke="var(--ink)" stroke-width="1.6"/>`).join(''),
 dq:()=>shadow(36)+`<rect x="-26" y="-34" width="52" height="62" rx="5" fill="var(--paper)" stroke="var(--ink)" stroke-width="1.6"/><rect x="-11" y="-40" width="22" height="10" rx="3" fill="var(--sand)" stroke="var(--ink)" stroke-width="1.5"/>${[-16,-2,12].map(y=>`<path d="M-17 ${y}l4 4 7-8" fill="none" stroke="var(--green)" stroke-width="2.4" stroke-linecap="round"/><path d="M0 ${y}h16" stroke="var(--ink)" stroke-width="1.4"/>`).join('')}`
};
const anchor=id=>{const n=NODES[id];return[n.x,n.y]};
const pathD=(a,b,bend=.12)=>{const[x1,y1]=anchor(a),[x2,y2]=anchor(b);const mx=(x1+x2)/2,my=(y1+y2)/2,dx=x2-x1,dy=y2-y1;const cx=mx-dy*bend,cy=my+dx*bend;return{d:`M${x1} ${y1} Q${cx} ${cy} ${x2} ${y2}`,mid:[(x1+2*cx+x2)/4,(y1+2*cy+y2)/4]}};

let anim=null,tokens=[];
function drawStage(step){
 const hi=new Set((step.hi||'').split(/\s+/).filter(Boolean));
 const fl=(step.fl||[]).map(s=>{const[ab,k,lab]=s.split(':');const[a,b]=ab.split('>');return{a,b,k,lab}});
 const grid=`<defs><pattern id="g" width="34" height="20" patternUnits="userSpaceOnUse"><path d="M0 10L17 0L34 10L17 20Z" fill="none" stroke="var(--grid)" stroke-width="1"/></pattern></defs><rect width="1040" height="560" fill="url(#g)"/>`;
 const edges=EDGES.map(e=>{const[a,b]=e.split('>');return`<path class="edge" d="${pathD(a,b).d}"/>`}).join('');
 const nodes=Object.entries(NODES).map(([id,n])=>{const on=!hi.size||hi.has(id);const w=Math.max(n.n.length*9.2,n.s.length*7.6)+26;
  return`<g class="nd${on?'':' dim'}${hi.has(id)&&hi.size<4?' hot':''}" transform="translate(${n.x} ${n.y})" data-id="${id}"><g transform="translate(0 -16) scale(1.32)">${ICON[n.k]()}</g><g transform="translate(0 52)"><rect class="stk" x="${-w/2}" y="-2" width="${w}" height="42" rx="9"/><text y="15" text-anchor="middle" font-size="15.5" font-weight="800" fill="var(--ink)">${esc(n.n)}</text><text y="32" text-anchor="middle" font-size="12.5" fill="var(--mute)">${esc(n.s)}</text></g></g>`}).join('');
 const flows=fl.map((f,i)=>{const p=pathD(f.a,f.b,f.a==='qua'?-.25:.12);const c=KIND[f.k]?.[0]||'var(--ink)';
  return`<path class="fpath" id="fp${i}" d="${p.d}" stroke="${c}" ${f.k==='ctl'?'stroke-dasharray="7 6"':''}/>`}).join('');
 const flabs=fl.map((f,i)=>{const p=pathD(f.a,f.b,f.a==='qua'?-.25:.12);const c=KIND[f.k]?.[0]||'var(--ink)';return`<text class="flab" x="${p.mid[0]}" y="${p.mid[1]-8}" text-anchor="middle" fill="${c}">${esc(f.lab||'')}</text>`}).join('');
 const toks=fl.map((f,i)=>{const c=KIND[f.k]?.[0]||'var(--ink)';return`<g id="tk${i}"><rect x="-11" y="-8" width="22" height="16" rx="3" fill="var(--paper)" stroke="${c}" stroke-width="2"/><path d="M-11 -7l11 8 11-8" fill="none" stroke="${c}" stroke-width="1.8"/></g>`}).join('');
 $('#stage').innerHTML=grid+edges+flows+nodes+flabs+toks;
 const used=[...new Set(fl.map(f=>f.k))];
 $('#legend').innerHTML=used.length?used.map(k=>`<span><i style="background:${KIND[k][0]}"></i>${KIND[k][1]}</span>`).join(''):'<span>Click a drawing to see what it does.</span>';
 tokens=fl.map((f,i)=>{const p=$('#fp'+i);return{p,len:p.getTotalLength(),g:$('#tk'+i),o:i*.18}});
 startAnim();
}
function startAnim(){
 cancelAnimationFrame(anim);
 const t0=performance.now();
 const tick=now=>{
  tokens.forEach(t=>{const f=RM?.55:(((now-t0)/2600+t.o)%1);const pt=t.p.getPointAtLength(f*t.len);t.g.setAttribute('transform',`translate(${pt.x} ${pt.y})`)});
  if(!RM&&!S.paused)anim=requestAnimationFrame(tick);
 };
 anim=requestAnimationFrame(tick);
}

/* ---------- code view ---------- */
function codeHTML(key,hl,tall){
 const f=FILES[key];if(!f)return'';
 const [a,b]=hl||[0,-1];
 return`<div class="code${tall?' tall':''}" data-a="${a}">${f.body.split('\n').map((ln,i)=>`<div class="${i+1>=a&&i+1<=b?'h':''}"><span>${i+1}</span><span>${esc(ln)||' '}</span></div>`).join('')}</div>`;
}
function scrollCode(root){
 root.querySelectorAll('.code').forEach(c=>{const h=c.querySelector('.h');if(h)c.scrollTop=Math.max(0,h.offsetTop-c.offsetTop-40)});
}

/* ---------- sidebar ---------- */
function side(){
 const totalLabs=L.length,passed=L.filter(l=>S.labs[l.id]).length,done=L.filter(l=>S.done[l.id]).length;
 const filt=l=>S.lvl==='All'||(S.lvl==='Labs'?!S.labs[l.id]:l.lvl===S.lvl);
 $('#side').innerHTML=`<h2>Pipeline course <small>${L.length} lessons</small></h2>
 <div class="chips" role="group" aria-label="Filter lessons">${['All','Beginner','Intermediate','Labs'].map(x=>`<button class="chip${S.lvl===x?' on':''}" data-lvl="${x}">${x==='Labs'?'Labs to do':x}</button>`).join('')}</div>
 <div>${MODS.map((m,mi)=>{const ls=L.filter(l=>l.m===m.id&&filt(l));if(!ls.length)return'';const d=L.filter(l=>l.m===m.id&&S.done[l.id]).length,all=L.filter(l=>l.m===m.id).length;
  return`<div class="mod${S.open[m.id]||ls.some(l=>l.id===S.view)?' open':''}"><button data-mod="${m.id}" aria-expanded="${!!S.open[m.id]}"><svg class="car" width="10" height="10" viewBox="0 0 10 10"><path d="M3 1.5L7 5 3 8.5" fill="none" stroke="currentColor" stroke-width="1.6"/></svg><span>${mi+1}. ${esc(m.t)}</span><small>${d}/${all}</small></button>
  <ul>${ls.map(l=>`<li><a href="#${l.id}" class="${S.view===l.id?'on':''}"><span class="box${S.done[l.id]?' y':''}" aria-label="${S.done[l.id]?'done':'not done'}">${S.done[l.id]?'✓':''}</span><span class="dot ${l.lvl}" title="${l.lvl}"></span><span>${esc(l.t)}</span><span class="lab${S.labs[l.id]?' y':''}">lab${S.labs[l.id]?' ✓':''}</span></a></li>`).join('')}</ul></div>`}).join('')}</div>
 <div class="muted"><span class="dot" style="display:inline-block"></span> Beginner &nbsp; <span class="dot Intermediate" style="display:inline-block"></span> Intermediate</div>
 <div class="prog"><div class="row"><span>Progress</span><span>${done} / ${L.length}</span></div><div class="bar"><i style="width:${done/L.length*100}%"></i></div><small>${Math.round(done/L.length*100)}% done · ${passed} / ${totalLabs} labs passed</small></div>`;
}

/* ---------- lesson view ---------- */
function lessonView(l){
 const mi=MODS.findIndex(m=>m.id===l.m),idx=L.indexOf(l);
 $('#sheet').innerHTML=`<div class="crumb">${mi+1}. ${esc(MODS[mi].t)} / Lesson ${idx+1} of ${L.length}</div>
 <h1>${esc(l.t)}</h1>
 <div class="meta"><span class="c1">${l.min} min</span><span class="c2">${l.lvl}</span><span class="c3">${l.steps.length} steps</span><span class="c4">1 lab · ${l.lab.items.length} questions</span></div>
 <p class="hook">${l.hook}</p>
 <div class="stagebox"><div class="stagetop"><b id="sttl"></b><span style="display:flex;gap:6px"><button class="btn ghost" id="replay">↻ Replay</button><button class="btn ghost" id="pause">${S.paused?'▶ Play':'❚❚ Pause'}</button></span></div>
 <svg id="stage" viewBox="0 0 1040 560" role="img" aria-label="Illustrated pipeline: shop export, S3 buckets, Lambda, Airflow, Glue, Redshift and quality checks"></svg><div class="legend" id="legend"></div></div>
 <div id="stepslot"></div><div id="fpanel"></div>
 <section class="labw" id="lab"></section>
 <div style="display:flex;justify-content:space-between;gap:8px;margin-top:18px;flex-wrap:wrap">${idx>0?`<a class="btn ghost" href="#${L[idx-1].id}">← ${esc(L[idx-1].t)}</a>`:'<span></span>'}${idx<L.length-1?`<a class="btn pri" href="#${L[idx+1].id}">Next lesson: ${esc(L[idx+1].t)} →</a>`:`<a class="btn pri" href="#play">Try the playground →</a>`}</div>`;
 $('#replay').onclick=()=>{S.paused=false;$('#pause').textContent='❚❚ Pause';renderStep()};
 $('#pause').onclick=togglePause;
 $('#stage').addEventListener('click',e=>{const g=e.target.closest('.nd');if(g)nodeCard(g.dataset.id)});
 renderLab(l);
 renderStep();
}
function togglePause(){S.paused=!S.paused;const b=$('#pause');if(b)b.textContent=S.paused?'▶ Play':'❚❚ Pause';if(!S.paused)startAnim()}
function renderStep(){
 const l=lesson(S.view);if(!l)return;
 const st=l.steps[S.step],n=l.steps.length;
 (S.seen[l.id]=S.seen[l.id]||[]);if(!S.seen[l.id].includes(S.step))S.seen[l.id].push(S.step);
 if(S.seen[l.id].length===n&&!S.done[l.id]){S.done[l.id]=true;side()}
 save();
 $('#sttl').textContent=st.t;
 drawStage(st);
 const fp=$('#fpanel');
 if(st.card)fp.innerHTML=`<div class="panel"><div class="ph">The cast</div>${st.card}</div>`;
 else if(st.f){const f=FILES[st.f];fp.innerHTML=`<div class="panel"><div class="ph"><span>${esc(f.n)}</span><small>${st.hl?`lines ${st.hl[0]}–${st.hl[1]} highlighted`:'from the repository'}</small></div>${codeHTML(st.f,st.hl)}<div class="note">${esc(f.about)}</div></div>`;scrollCode(fp)}
 else fp.innerHTML='';
 const first=(st.hi||'').split(/\s+/).filter(Boolean);
 const focus=first.length&&first.length<5?first[first.length>1&&st.fl&&st.fl.length?first.length-1:0]:null;
 const stepCard=`<div class="card" aria-live="polite"><div class="stepn"><span>Step ${S.step+1} / ${n}</span><span class="phase">${esc(st.ph)}</span></div>
 <h2>${esc(st.t)}</h2><p>${st.p}</p>${st.e?`<div class="plain"><small>In plain words</small>${st.e}</div>`:''}
 <div class="dots" role="group" aria-label="Steps">${l.steps.map((s,i)=>`<button data-step="${i}" class="${i===S.step?'on':''}${S.seen[l.id].includes(i)?' seen':''}" aria-label="Step ${i+1}: ${esc(s.t)}">${i+1}</button>`).join('')}</div>
 <div class="nav2"><button class="btn ghost" id="back"${S.step?'':' disabled'}>← Back</button>${S.step<n-1?`<button class="btn pri" id="next">Next: ${esc(l.steps[S.step+1].t)} →</button>`:`<button class="btn pri" id="tolab">Lesson done · try the lab ↓</button>`}</div>
 <div class="keys"><span><kbd>←</kbd><kbd>→</kbd> step</span><span><kbd>R</kbd> replay</span><span><kbd>Space</kbd> pause</span></div></div>`;
 const narrow=NARROW.matches;$('#stepslot').innerHTML=narrow?stepCard:'';
 $('#rail').innerHTML=(narrow?'':stepCard)+`<div class="card" id="ncard"></div>
 <div class="card"><h3>You’ll learn</h3><ul class="learn">${l.learn.map(([t,s])=>{const y=S.seen[l.id].includes(s);return`<li><span class="box${y?' y':''}">${y?'✓':''}</span><span>${esc(t)}</span></li>`}).join('')}</ul></div>
 <div class="card"><h3>Quick question</h3><details class="qa"><summary>${esc(l.q[0])}</summary><p>${esc(l.q[1])}</p></details></div>`;
 nodeCard(focus||'lam',!focus);
 $('#back').onclick=()=>go(-1);
 const nx=$('#next');if(nx)nx.onclick=()=>go(1);
 const tl=$('#tolab');if(tl)tl.onclick=()=>$('#lab').scrollIntoView({behavior:RM?'auto':'smooth'});
 document.querySelectorAll('.dots button').forEach(b=>b.onclick=()=>{S.step=+b.dataset.step;renderStep()});
}
function nodeCard(id,generic){
 const n=NODES[id],i=INFO[id],c=$('#ncard');if(!c)return;
 c.innerHTML=`<h3><span>${generic?'Tap a drawing · ':''}At ${esc(n.n)}</span></h3><dl class="io"><dt>In</dt><dd>${esc(i.in)}</dd><dt>Does</dt><dd>${esc(i.does)}</dd><dt>Out</dt><dd>${esc(i.out)}</dd><dt>Code</dt><dd><code>${esc(i.src)}</code></dd></dl>`;
}
function go(d){const l=lesson(S.view);if(!l)return;const s=S.step+d;if(s<0||s>=l.steps.length)return;S.step=s;renderStep()}

/* ---------- labs ---------- */
function renderLab(l){
 const lab=l.lab,ans=lab.items.map(()=>null);
 const box=$('#lab');
 box.innerHTML=`<div class="panel"><div class="ph"><span>Lab · ${esc(lab.t)}</span><small>${S.labs[l.id]?'passed ✓':`${lab.items.length} questions`}</small></div><div class="hint" id="hint">${esc(lab.hint)}</div>
 ${lab.items.map((it,i)=>`<div class="lab-i" data-i="${i}"><p>${i+1}. ${it.q}</p><div class="seg" role="group">${it.o.map((o,j)=>`<button data-j="${j}">${esc(o)}</button>`).join('')}</div><div class="why">${esc(it.why)}</div></div>`).join('')}
 <div class="labbar"><button class="btn pri" id="chk">Check my work</button><button class="btn ghost" id="hintb">Hint</button><button class="btn ghost" id="rst">Reset</button><button class="btn ghost" id="show">Show answers</button><span class="labmsg" id="lmsg"></span></div></div>`;
 box.querySelectorAll('.lab-i').forEach(row=>row.querySelectorAll('button').forEach(b=>b.onclick=()=>{const i=+row.dataset.i;ans[i]=+b.dataset.j;row.querySelectorAll('button').forEach(x=>x.className=x===b?'on':'');row.classList.remove('show')}));
 const mark=reveal=>{let ok=0;box.querySelectorAll('.lab-i').forEach(row=>{const i=+row.dataset.i,it=lab.items[i];row.querySelectorAll('button').forEach(x=>{const j=+x.dataset.j;x.className=(reveal&&j===it.a)?'ok':ans[i]===j?(j===it.a?'ok':'bad'):''});if(ans[i]===it.a)ok++;if(reveal||ans[i]!==null)row.classList.add('show')});return ok};
 $('#chk').onclick=()=>{const ok=mark(false),n=lab.items.length,m=$('#lmsg');
  if(ans.some(a=>a===null)){m.textContent=`Answer all ${n} first (${ans.filter(a=>a!==null).length} done).`;return}
  if(ok===n){m.textContent=`All ${n} right. Lab passed.`;S.labs[l.id]=true;save();side()}else m.textContent=`${ok} of ${n} right. Read the notes under the red ones and try again.`};
 $('#hintb').onclick=()=>$('#hint').classList.toggle('on');
 $('#rst').onclick=()=>renderLab(l);
 $('#show').onclick=()=>{mark(true);$('#lmsg').textContent='Answers shown. Reset to try on your own.'};
}

/* ---------- glossary ---------- */
function glossView(){
 const seen=t=>L.filter(l=>new RegExp('\\b'+t.replace(/[.*+?^${}()|[\]\\]/g,'\\$&')+'\\b','i').test(strip(JSON.stringify(l.steps)+l.hook))).slice(0,3);
 $('#sheet').innerHTML=`<div class="crumb">Reference</div><h1>Glossary</h1><p class="hook">${GLOSS.length} words you’ll meet in this project, what they mean and where they show up here.</p>
 <input class="field" id="gf" type="search" placeholder="Filter: COPY, sensor, Parquet…" aria-label="Filter glossary" style="max-width:420px"><div class="gl" id="gl"></div>`;
 const draw=()=>{const q=$('#gf').value.trim().toLowerCase();
  $('#gl').innerHTML=GLOSS.filter(g=>!q||g.join(' ').toLowerCase().includes(q)).map(([t,d,h])=>{const s=seen(t);return`<div id="g-${esc(t.toLowerCase().replace(/\W+/g,'-'))}"><b>${esc(t)}</b><p>${esc(d)}</p><p class="muted">In this project: ${esc(h)}</p>${s.length?`<small>Lessons: ${s.map(l=>`<a href="#${l.id}">${esc(l.t)}</a>`).join(', ')}</small>`:''}</div>`}).join('')||'<p class="muted">No matches.</p>'};
 $('#gf').oninput=draw;draw();
}

/* ---------- files ---------- */
let curFile='lambda';
function filesView(){
 $('#sheet').innerHTML=`<div class="crumb">Reference</div><h1>Source files</h1><p class="hook">The real files from the repository (commit 3b398c5), exactly as they are. Lessons highlight lines from these.</p>
 <div class="ftabs" role="tablist">${Object.entries(FILES).map(([k,f])=>`<button role="tab" data-f="${k}" class="${k===curFile?'on':''}">${esc(f.n.split('/').pop())}</button>`).join('')}</div><div id="fv"></div>`;
 const draw=()=>{const f=FILES[curFile];$('#fv').innerHTML=`<div class="panel"><div class="ph"><span>${esc(f.n)} <small>· ${f.body.split('\n').length} lines</small></span><button class="btn ghost" id="cpy">Copy</button></div><div class="note" style="border-top:0;border-bottom:1px dashed var(--line2)">${esc(f.about)}</div>${codeHTML(curFile,null,true)}</div>`;
  $('#cpy').onclick=async e=>{try{await navigator.clipboard.writeText(f.body);e.target.textContent='Copied'}catch(x){e.target.textContent='Copy blocked'}}};
 document.querySelectorAll('.ftabs button').forEach(b=>b.onclick=()=>{curFile=b.dataset.f;document.querySelectorAll('.ftabs button').forEach(x=>x.classList.toggle('on',x===b));draw()});
 draw();
}

/* ---------- playground: browser copy of the pipeline rules ---------- */
const REQ=['order_id','order_ts','customer_id','product_id','quantity','unit_price','currency','order_status'];
function parseCSV(t){const rows=[];let row=[],f='',q=false;for(let i=0;i<t.length;i++){const c=t[i];if(q){if(c==='"'){if(t[i+1]==='"'){f+='"';i++}else q=false}else f+=c}else if(c==='"')q=true;else if(c===','){row.push(f);f=''}else if(c==='\n'||c==='\r'){if(c==='\r'&&t[i+1]==='\n')i++;row.push(f);rows.push(row);row=[];f=''}else f+=c}if(f!==''||row.length){row.push(f);rows.push(row)}return rows.filter(r=>r.length>1||r[0]!=='')}
const tryTs=v=>{v=(v||'').trim();const m=v.match(/^(\d{4})-(\d{1,2})-(\d{1,2})(?:[ T](\d{1,2})(?::(\d{1,2})(?::(\d{1,2})(?:\.\d+)?)?)?)?$/);if(!m)return null;const[Y,Mo,D,h=0,mi=0,s=0]=m.slice(1).map(x=>x===undefined?0:+x);const d=new Date(Date.UTC(Y,Mo-1,D,h,mi,s));if(d.getUTCMonth()!==Mo-1||d.getUTCDate()!==D||h>23||mi>59||s>59)return null;return d};
const fmtTs=d=>d.toISOString().slice(0,19).replace('T',' ');
const tryInt=v=>{v=(v||'').trim();return/^[+-]?\d+$/.test(v)&&Math.abs(+v)<2147483648?+v:null};
const tryCents=v=>{v=(v||'').trim();if(!/^[+-]?(\d+\.?\d*|\.\d+)$/.test(v))return null;const n=Math.round(Math.abs(+v)*100)*(v.startsWith('-')?-1:1);return Math.abs(n)>=1e12?null:n};
const money=c=>(c<0?'-':'')+(Math.abs(c)/100).toFixed(2);
const PRESETS={
 'Sample file (orders_sample.csv)':['orders_sample.csv',()=>FILES.csv.body],
 'Missing column (bad_orders_missing_column.csv)':['bad_orders_missing_column.csv',()=>FILES.badcsv.body],
 'Empty file':['empty.csv',()=>''],
 'Next day: O1001 updated, new customer':['orders_day2.csv',()=>`order_id,order_ts,customer_id,product_id,quantity,unit_price,currency,order_status\nO1001,2026-11-19 08:00:00,C001,P100,2,19.99,USD,shipped\nO1007,2026-11-19 09:30:00,C099,P100,5,19.99,USD,placed\nO1008,2026-11-19 10:00:00,C002,P900,1,250.00,usd,PLACED`],
 'Wrong file type':['orders.txt',()=>FILES.csv.body]
};
let WH={cust:new Map(),prod:new Map(),fact:new Map(),runs:0};
function playView(){
 $('#sheet').innerHTML=`<div class="crumb">Hands-on</div><h1>Pipeline playground</h1><p class="hook">Paste or edit an order file and run it through browser copies of the Lambda, Glue, load and quality rules. Nothing is uploaded. Load the same file twice to see an idempotent upsert.</p>
 <div class="pg">
 <div class="pgrow"><label>Start from<select class="field" id="pre">${Object.keys(PRESETS).map(k=>`<option>${esc(k)}</option>`).join('')}</select></label><label>File name<input class="field" id="fn" value="orders_sample.csv"></label><label>Arrival day (ds)<input class="field" id="ds" type="date" value="2026-11-18"></label></div>
 <textarea class="field" id="csvin" spellcheck="false" aria-label="CSV file contents"></textarea>
 <div style="display:flex;gap:8px;flex-wrap:wrap"><button class="btn pri" id="run">Run the day →</button><button class="btn ghost" id="wipe">Empty the warehouse</button><span class="muted" id="whs" style="align-self:center"></span></div>
 <div class="stg" id="stg"></div><div id="pgout"></div>
 <p class="muted">Simplified copies of the real rules: quantities must be whole numbers, timestamps use YYYY-MM-DD[ HH:MM:SS], and ties in the dedupe keep the first row.</p></div>`;
 const setPre=()=>{const[n,f]=PRESETS[$('#pre').value];$('#fn').value=n;$('#csvin').value=f()};
 $('#pre').onchange=setPre;setPre();
 $('#run').onclick=runDay;
 $('#wipe').onclick=()=>{WH={cust:new Map(),prod:new Map(),fact:new Map(),runs:0};$('#stg').innerHTML='';$('#pgout').innerHTML='';whs()};
 whs();runDay();
}
const whs=()=>{$('#whs').textContent=`Warehouse: ${WH.fact.size} fact rows · ${WH.cust.size} customers · ${WH.prod.size} products · ${WH.runs} loads`};
function runDay(){
 const name=$('#fn').value.trim()||'file.csv',text=$('#csvin').value,ds=$('#ds').value||'2026-11-18';
 const stages=[],out=[];
 const stage=(t,cls,msg)=>stages.push(`<div class="${cls}"><b>${t}</b><small>${msg}</small></div>`);
 /* 1. S3 trigger + Lambda */
 if(!/\.csv$/.test(name)){stage('1 · Lambda','skip',`No trigger: “${esc(name)}” doesn’t end in .csv, so S3 never calls the Lambda. The file just sits in incoming/.`);return finish(stages,out)}
 const bytes=new TextEncoder().encode(text).length;let err=null;
 if(bytes===0)err='empty file';else if(bytes>500*1024*1024)err='file too large';
 else{const first=new TextDecoder().decode(new TextEncoder().encode(text).slice(0,4096)).split(/\r?\n/)[0]||'';if(!first.trim())err='missing header row';else{const h=parseCSV(first)[0].map(c=>c.trim().toLowerCase().replace(/^\ufeff/,''));const miss=REQ.filter(c=>!h.includes(c));if(miss.length)err=`missing columns: [${miss.map(m=>`'${m}'`).join(', ')}]`}}
 if(err){stage('1 · Lambda','bad',`Quarantined → quarantine/${ds}/${esc(name)}<br>reject_reason: ${esc(err)}`);stage('2 · Glue','skip','Never sees the file.');stage('3 · Load','skip','Nothing to load. With no file in validated/, the sensor times out and the run is skipped.');stage('4 · Checks','skip','Skipped.');return finish(stages,out)}
 stage('1 · Lambda','ok',`Validated → validated/${ds}/${esc(name)} (${bytes} bytes, header OK)`);
 /* 2. Glue */
 const rows=parseCSV(text),head=rows[0].map(c=>c.trim().toLowerCase().replace(/^\ufeff/,'')),ix=c=>head.indexOf(c);
 const recs=rows.slice(1).map((r,n)=>{const g=c=>(r[ix(c)]??'');const x={n:n+1,raw:r.join(','),order_id:g('order_id').trim(),customer_id:g('customer_id').trim(),product_id:g('product_id').trim(),ts:tryTs(g('order_ts')),qty:tryInt(g('quantity')),cents:tryCents(g('unit_price')),currency:g('currency').trim().toUpperCase(),status:g('order_status').trim().toLowerCase(),src:name};
  x.why=!x.order_id?'missing order_id':!x.customer_id?'missing customer_id':!x.product_id?'missing product_id':!x.ts?'order_ts not a timestamp':x.qty===null?'quantity not a whole number':x.qty<=0?'quantity must be > 0':x.cents===null?'unit_price not a number':x.cents<0?'unit_price is negative':'';return x});
 const good=recs.filter(r=>!r.why),best=new Map();
 good.forEach(r=>{const k=r.order_id+'|'+r.product_id,b=best.get(k);if(!b||r.ts>b.ts)best.set(k,r)});
 good.forEach(r=>{if(best.get(r.order_id+'|'+r.product_id)!==r)r.why=`older duplicate of ${r.order_id}/${r.product_id}`});
 const kept=[...best.values()].map(r=>({...r,total:r.qty*r.cents}));
 const drop=recs.filter(r=>r.why).length;
 if(!kept.length){stage('2 · Glue','bad',`${recs.length} rows in, 0 valid. Job fails: “No valid rows found”. Airflow retries twice, then marks the task failed.`);stage('3 · Load','skip','Not reached.');stage('4 · Checks','skip','Not reached.');out.push(rowsTable(recs));return finish(stages,out)}
 stage('2 · Glue','ok',`${recs.length} rows in → ${kept.length} out, ${drop} dropped. Overwrote curated/orders/load_date=${ds}/`);
 out.push(rowsTable(recs));
 /* 3. Load: staging dedupe, dims, upsert */
 let newC=0,newP=0,rep=0,ins=0;const loadTs=new Date();
 const minC=new Map(),minP=new Map();kept.forEach(r=>{if(!minC.has(r.customer_id)||r.ts<minC.get(r.customer_id))minC.set(r.customer_id,r.ts);if(!minP.has(r.product_id)||r.ts<minP.get(r.product_id))minP.set(r.product_id,r.ts)});
 minC.forEach((t,k)=>{if(!WH.cust.has(k)){WH.cust.set(k,t);newC++}});
 minP.forEach((t,k)=>{if(!WH.prod.has(k)){WH.prod.set(k,t);newP++}});
 kept.forEach(r=>{const k=r.order_id+'|'+r.product_id;if(WH.fact.has(k))rep++;else ins++;WH.fact.set(k,{...r,load:loadTs})});
 WH.runs++;
 stage('3 · Load','ok',`One transaction: COPY ${kept.length} rows, +${newC} customers, +${newP} products, ${rep} fact rows replaced, ${ins} inserted.`);
 /* 4. checks */
 const F=[...WH.fact.values()],soon=Date.now()+864e5;
 const C=[['staging_not_empty',kept.length?0:1],['null_keys',F.filter(f=>!f.order_id||!f.product_id||!f.customer_id).length],['duplicate_order_lines',0],['non_positive_quantity',F.filter(f=>f.qty<=0).length],['line_total_mismatch',F.filter(f=>Math.abs(f.total-f.qty*f.cents)>1).length],['future_orders',F.filter(f=>f.ts.getTime()>soon).length],['orphan_customers',F.filter(f=>!WH.cust.has(f.customer_id)).length],['orphan_products',F.filter(f=>!WH.prod.has(f.product_id)).length]];
 const bad=C.filter(c=>c[1]>0);
 stage('4 · Checks',bad.length?'bad':'ok',bad.length?`Failed: ${bad.map(c=>c.join('=')).join(', ')}. The data is already committed; the run turns red.`:'All 8 checks returned 0. The day is green.');
 out.push(`<div class="panel"><div class="ph">Quality checks <small>[DQ] name: value</small></div><div class="scroll"><table><thead><tr><th>Check</th><th>Failing rows</th><th>Result</th></tr></thead><tbody>${C.map(([n,v])=>`<tr><td>${n}</td><td>${v}</td><td><span class="pill ${v?'bad':'ok'}">${v?'fail':'pass'}</span></td></tr>`).join('')}</tbody></table></div></div>`);
 out.push(`<div class="panel"><div class="ph">analytics.fact_order_lines <small>${F.length} rows after ${WH.runs} load${WH.runs>1?'s':''}</small></div><div class="scroll" style="max-height:320px"><table><thead><tr><th>order_id</th><th>product_id</th><th>customer_id</th><th>order_date</th><th>qty</th><th>unit_price</th><th>line_total</th><th>currency</th><th>status</th></tr></thead><tbody>${F.map(f=>`<tr><td>${esc(f.order_id)}</td><td>${esc(f.product_id)}</td><td>${esc(f.customer_id)}</td><td>${fmtTs(f.ts).slice(0,10)}</td><td>${f.qty}</td><td>${money(f.cents)}</td><td>${money(f.total)}</td><td>${esc(f.currency)}</td><td>${esc(f.status)}</td></tr>`).join('')}</tbody></table></div></div>`);
 out.push(`<div class="panel"><div class="ph">Dimensions</div><div class="kpi"><div><b>${WH.cust.size}</b><small>dim_customer: ${[...WH.cust.keys()].map(esc).join(', ')}</small></div><div><b>${WH.prod.size}</b><small>dim_product: ${[...WH.prod.keys()].map(esc).join(', ')}</small></div></div></div>`);
 finish(stages,out);
}
function rowsTable(recs){
 return`<div class="panel"><div class="ph">Glue, row by row <small>${recs.filter(r=>!r.why).length} kept · ${recs.filter(r=>r.why).length} dropped</small></div><div class="scroll" style="max-height:340px"><table><thead><tr><th>#</th><th>order_id</th><th>order_ts</th><th>customer</th><th>product</th><th>qty</th><th>price</th><th>currency</th><th>status</th><th>line_total</th><th>Verdict</th></tr></thead><tbody>${recs.map(r=>`<tr class="${r.why?'drop':''}"><td>${r.n}</td><td>${esc(r.order_id)||'∅'}</td><td>${r.ts?fmtTs(r.ts):'NULL'}</td><td>${esc(r.customer_id)}</td><td>${esc(r.product_id)}</td><td>${r.qty??'NULL'}</td><td>${r.cents===null?'NULL':money(r.cents)}</td><td>${esc(r.currency)}</td><td>${esc(r.status)}</td><td>${r.why?'':money(r.qty*r.cents)}</td><td class="r">${r.why?esc(r.why):'<span class="pill ok">kept</span>'}</td></tr>`).join('')}</tbody></table></div></div>`;
}
function finish(stages,out){$('#stg').innerHTML=stages.join('');$('#pgout').innerHTML=`<div class="pg">${out.join('')}</div>`;whs()}

/* ---------- search ---------- */
function search(){
 const q=$('#q').value.trim().toLowerCase(),res=$('#res');
 if(q.length<2){res.hidden=true;return}
 const hits=[...L.filter(l=>(l.t+' '+l.hook+' '+strip(JSON.stringify(l.steps))).toLowerCase().includes(q)).map(l=>`<li><a href="#${l.id}">${esc(l.t)}<small>Lesson · ${esc(MODS.find(m=>m.id===l.m).t)}</small></a></li>`),
  ...GLOSS.filter(g=>g.join(' ').toLowerCase().includes(q)).map(g=>`<li><a href="#glossary" data-g="${esc(g[0])}">${esc(g[0])}<small>Glossary · ${esc(g[1])}</small></a></li>`)].slice(0,12);
 res.innerHTML=hits.join('')||'<li class="muted" style="padding:8px">Nothing found.</li>';res.hidden=false;
 res.querySelectorAll('a').forEach(a=>a.onclick=()=>{res.hidden=true;$('#q').value='';if(a.dataset.g)setTimeout(()=>{const f=$('#gf');if(f){f.value=a.dataset.g;f.dispatchEvent(new Event('input'))}},30)});
}

/* ---------- routing ---------- */
function route(){
 const h=location.hash.slice(1)||'welcome';
 const l=lesson(h);
 if(l&&S.view!==h){S.step=0}
 S.view=l?h:(['glossary','files','play'].includes(h)?h:'welcome');
 cancelAnimationFrame(anim);
 document.querySelectorAll('nav a').forEach(a=>a.classList.toggle('on',a.id==='nv-'+(lesson(S.view)?'learn':S.view==='glossary'?'glossary':S.view==='files'?'files':'play')));
 $('#body').classList.toggle('wide',!lesson(S.view));
 side();
 if(lesson(S.view))lessonView(lesson(S.view));else{$('#rail').innerHTML='';({glossary:glossView,files:filesView,play:playView})[S.view]()}
 $('#sheet').scrollTop=0;closeSide();
}
const closeSide=()=>{$('#side').classList.remove('open');$('#scrim').classList.remove('on')};

/* ---------- events ---------- */
$('#side').addEventListener('click',e=>{const lv=e.target.closest('[data-lvl]');if(lv){S.lvl=lv.dataset.lvl;side();return}const m=e.target.closest('[data-mod]');if(m){S.open[m.dataset.mod]=!m.parentElement.classList.contains('open');save();m.parentElement.classList.toggle('open');m.setAttribute('aria-expanded',m.parentElement.classList.contains('open'))}});
$('#menu').onclick=()=>{$('#side').classList.toggle('open');$('#scrim').classList.toggle('on')};
$('#scrim').onclick=closeSide;
$('#q').addEventListener('input',search);
$('#q').addEventListener('keydown',e=>{if(e.key==='Enter'){const a=$('#res a');if(a){a.click();location.hash=a.getAttribute('href')}}if(e.key==='Escape'){$('#res').hidden=true;e.target.blur()}});
document.addEventListener('click',e=>{if(!e.target.closest('.srch'))$('#res').hidden=true});
document.addEventListener('keydown',e=>{
 if((e.ctrlKey||e.metaKey)&&e.key.toLowerCase()==='k'){e.preventDefault();$('#q').focus();return}
 if(e.target.closest('input,textarea,select')||!lesson(S.view))return;
 if(e.key==='ArrowRight')go(1);else if(e.key==='ArrowLeft')go(-1);
 else if(e.key==='r'||e.key==='R')renderStep();
 else if(e.key===' '&&!e.target.closest('button,a')){e.preventDefault();togglePause()}
});
addEventListener('hashchange',route);
NARROW.addEventListener('change',()=>{if(lesson(S.view))renderStep()});
route();

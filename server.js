'use strict';
// SoccerPredict Pro — zero-dependency Node 18+ server. Real provider data only; nothing is simulated.
const http=require('http'),fs=require('fs'),path=require('path'),crypto=require('crypto');
const DATA=path.join(__dirname,'data');fs.mkdirSync(DATA,{recursive:true});
const E=process.env;
// Local .env supplies credentials. Existing process env wins. Values are never logged.
try{for(const line of fs.readFileSync(path.join(__dirname,'.env'),'utf8').split(/\r?\n/)){const t=line.trim();if(!t||t.startsWith('#')||!t.includes('='))continue;const i=t.indexOf('=');const k=t.slice(0,i).trim();if(!k||(E[k]!=null&&E[k]!==''))continue;let v=t.slice(i+1).trim();if((v.startsWith('"')&&v.endsWith('"'))||(v.startsWith("'")&&v.endsWith("'")))v=v.slice(1,-1);E[k]=v}}catch{}
const CFG={port:+E.PORT||3000,minEvidence:+E.MIN_EVIDENCE||6,halfLifeDays:90,priorGames:4,histDays:150,aheadDays:7,lr:0.05,
  learnNeedsCorroboration:E.LEARN_NEEDS_CORROBORATION==='1',
  acca:{minLegs:2,maxLegs:6,minLegProb:0.55,corroboratedOnly:true},
  espn:(E.ESPN_LEAGUES||'eng.1,esp.1,ger.1,ita.1,fra.1,rsa.1,uefa.champions').split(','),
  sa:{base:(E.SPORTAPI_BASE||'https://sportapi.ai/api').trim().replace(/\/+$/,''),key:(E.SPORTAPI_AI_KEY||'').trim().replace(/^["']|["']$/g,''),hdr:E.SPORTAPI_AUTH_HEADER||'X-Api-Key',scheme:E.SPORTAPI_AUTH_SCHEME??'',path:(E.SPORTAPI_FIXTURES_PATH||'/fixtures/date').replace(/\/+$/,''),map:JSON.parse(E.SPORTAPI_MAP||'{}'),concurrency:Math.max(1,Math.min(6,+E.SPORTAPI_CONCURRENCY||4))}};

// ---------- persistence (local JSON, atomic writes) ----------
const f=n=>path.join(DATA,n+'.json');
const load=(n,d)=>{try{return JSON.parse(fs.readFileSync(f(n)))}catch{return d}};
const save=(n,o)=>{fs.writeFileSync(f(n)+'.tmp',JSON.stringify(o,null,1));fs.renameSync(f(n)+'.tmp',f(n))};
const S={matches:load('matches',{}),preds:load('predictions',{}),hist:load('history',[]),snaps:load('snapshots',[]),
  model:load('model',{version:0,W:{home:0.12,away:-0.1,draw:0},learned:{}}),state:load('state',{halted:false,ingest:{}})};
if(!S.snaps.length)S.snaps.push({version:0,W:{...S.model.W},at:new Date().toISOString(),note:'prior'});
const persist=()=>{for(const [n,o] of [['matches',S.matches],['predictions',S.preds],['history',S.hist],['snapshots',S.snaps],['model',S.model],['state',S.state]])save(n,o)};

// ---------- fixtures: ingestion + cross-source recognition ----------
const norm=s=>String(s).normalize('NFD').replace(/[\u0300-\u036f]/g,'').toLowerCase().replace(/\b(fc|afc|cf|sc|the)\b/g,'').replace(/[^a-z0-9]/g,'');
const shift=(d,o)=>new Date(Date.parse(d)+o*864e5).toISOString().slice(0,10);
function upsert(m){
  const d=m.kickoff.slice(0,10),t='|'+norm(m.home)+'|'+norm(m.away);
  const key=[0,-1,1].map(o=>shift(d,o)+t).find(k=>S.matches[k])||d+t;
  const r=S.matches[key]||(S.matches[key]={key,comp:m.comp,compName:m.compName,home:m.home,away:m.away,kickoff:m.kickoff,sources:{}});
  r.sources[m.source]={status:m.status,hg:m.hg,ag:m.ag,ext:m.ext,seen:new Date().toISOString()};
}
const getJSON=async(u,h,parent)=>{const d=deadline(parent,25000);try{const r=await fetch(u,{headers:h||{},signal:d.signal});if(!r.ok){const t=(await r.text().catch(()=>'')).slice(0,140).replace(/\s+/g,' ');const err=new Error(r.status+' '+u.split('?')[0]+(t?' — '+t:''));err.status=r.status;err.retryAfter=+r.headers.get('retry-after')||0;throw err}return r.json()}finally{d.clear()}};
const deadline=(parent,ms)=>{const c=new AbortController(),t=setTimeout(()=>c.abort(),ms),stop=()=>c.abort();if(parent){if(parent.aborted)c.abort();else parent.addEventListener('abort',stop,{once:true})}return{signal:c.signal,clear(){clearTimeout(t);if(parent)parent.removeEventListener('abort',stop)}}};
const ymd=d=>d.toISOString().slice(0,10);
async function ingestESPN(signal){ // ESPN public site JSON endpoints, queried in 14-day windows (long ranges return 400)
  const a=Date.now()-CFG.histDays*864e5,b=Date.now()+CFG.aheadDays*864e5,ds=t=>ymd(new Date(t)).replace(/-/g,'');let n=0;const errs=[],wins=[];
  for(let t=a;t<b;t+=14*864e5)wins.push([t,Math.min(t+13*864e5,b)]);
  const take=(j,lg)=>{let k=0;const compName=j.leagues?.[0]?.name||lg;
    for(const ev of j.events||[]){const c=ev.competitions?.[0];if(!c)continue;
      const h=c.competitors.find(x=>x.homeAway==='home'),w=c.competitors.find(x=>x.homeAway==='away');if(!h||!w)continue;
      const s=c.status?.type?.state,done=s==='post'&&c.status.type.completed;
      upsert({source:'espn',comp:lg,compName,home:h.team.displayName,away:w.team.displayName,kickoff:ev.date,ext:ev.id,
        status:done?'final':s==='in'?'live':s==='pre'?'scheduled':'other',hg:s==='pre'?null:+h.score,ag:s==='pre'?null:+w.score});k++}
    return k};
  const U=lg=>`https://site.api.espn.com/apis/site/v2/sports/soccer/${lg}/scoreboard?dates=`;
  for(const lg of CFG.espn){if(signal?.aborted)break;let bad=0;
    for(const [s,e] of wins){if(signal?.aborted)break;
      try{n+=take(await getJSON(U(lg)+ds(s)+'-'+ds(e),{},signal),lg)}
      catch(err){if(signal?.aborted)break;let ok=false;
        for(let t=s;t<=e&&!signal?.aborted;t+=864e5){try{n+=take(await getJSON(U(lg)+ds(t),{},signal),lg);ok=true}catch{}}
        if(!ok){bad++;if(bad===1)errs.push(`${lg}: ${err.message}`);if(bad>=2)break}}}}
  return{n,errs,aborted:!!signal?.aborted};
}
const pick=(o,p)=>String(p||'').split('.').filter(Boolean).reduce((x,k)=>x==null?x:x[k],o);
const teamName=v=>v==null?'':typeof v==='string'||typeof v==='number'?String(v).trim():String(v.name||v.displayName||v.short_name||v.short||'').trim();
const countSource=src=>Object.values(S.matches).filter(m=>m.sources&&m.sources[src]).length;
function cetToIso(s){const m=String(s).match(/^(\d{4}-\d{2}-\d{2})[ T](\d{2}:\d{2}(?::\d{2})?)/);if(!m)return null;const local=Date.parse(m[1]+'T'+(m[2].length===5?m[2]+':00':m[2])+'Z');if(Number.isNaN(local))return null;const off=date=>{const p=Object.fromEntries(new Intl.DateTimeFormat('en-US',{timeZone:'Europe/Berlin',hourCycle:'h23',year:'numeric',month:'2-digit',day:'2-digit',hour:'2-digit',minute:'2-digit',second:'2-digit'}).formatToParts(date).map(x=>[x.type,x.value]));return Date.UTC(p.year,p.month-1,p.day,p.hour,p.minute,p.second)-date.getTime()};let t=local;for(let i=0;i<2;i++)t=local-off(new Date(t));const d=new Date(t);return Number.isNaN(d.getTime())?null:d.toISOString()}
function kickoffOf(x,M){const raw=pick(x,M.kickoff)||x.kickoff_utc;if(raw){const d=new Date(raw);if(!Number.isNaN(d.getTime()))return d.toISOString()}if(x.datetime){const d=cetToIso(x.datetime);if(d)return d}if(x.date&&/^\d{4}-\d{2}-\d{2}$/.test(x.date))return x.date+'T12:00:00.000Z';return null}
function mapStatus(st){const s=String(st||'').toLowerCase();if(/^(ft|aet|pens|finished|final|full.?time|ended|closed|complete)/.test(s))return 'final';if(s==='live'||s==='ht'||/inplay|in play|1st|2nd|1h|2h|half/.test(s))return 'live';if(/sched|not.?started|^ns$|upcoming|timed|notstarted/.test(s))return 'scheduled';return 'other'}
function fixtureList(j,listPath){if(Array.isArray(j))return j;if(!j||typeof j!=='object')return null;const picked=listPath?pick(j,listPath):null;if(Array.isArray(picked))return picked;if(Array.isArray(j.data))return j.data;if(Array.isArray(j.fixtures))return j.fixtures;if(Array.isArray(j.matches))return j.matches;return null}
async function ingestSportAPI(signal){ // SportAPI.ai: GET /fixtures/date/{YYYY-MM-DD}, X-Api-Key. SPORTAPI_MAP overrides field paths.
  const s=CFG.sa,stored0=countSource('sportapi');
  if(!s.base||!s.key)return{n:0,stored:stored0,errs:['SportAPI.ai not configured (set SPORTAPI_BASE and SPORTAPI_AI_KEY)']};
  const M={list:'data',home:'home_team',away:'away_team',kickoff:'kickoff_utc',status:'status',hg:'home_score',ag:'away_score',comp:'league_id',compName:'league_name',id:'id',...s.map};
  const from=Date.parse(ymd(new Date(Date.now()-(CFG.histDays+1)*864e5))),to=Date.parse(ymd(new Date(Date.now()+(CFG.aheadDays+1)*864e5)));
  const days=[];for(let t=from;t<=to;t+=864e5)days.push(ymd(new Date(t)));
  const auth=s.scheme?(/[\s]$/.test(s.scheme)?s.scheme+s.key:s.scheme+' '+s.key):s.key;
  const headers={[s.hdr]:auth};let n=0,cursor=0,dirty=0;const errs=[];let stop=false;
  const takeDay=async day=>{
    const url=`${s.base}${s.path}/${day}`;
    let j;try{j=await getJSON(url,headers,signal)}catch(e){
      if(signal?.aborted)throw e;
      if(e.status===429){await new Promise(r=>setTimeout(r,Math.min((e.retryAfter||2)*1000,15000)));j=await getJSON(url,headers,signal)}
      else throw e}
    if(j&&j.success===false)throw new Error(String(j.error||j.message||'success false').slice(0,120));
    const list=fixtureList(j,M.list);if(!list)throw new Error('no fixture list'+(j&&(j.message||j.error)?' — '+String(j.message||j.error).slice(0,80):''));
    for(const x of list){const home=teamName(pick(x,M.home)),away=teamName(pick(x,M.away)),ko=kickoffOf(x,M);if(!home||!away||!ko)continue;
      const hg=pick(x,M.hg),ag=pick(x,M.ag);
      upsert({source:'sportapi',comp:String(pick(x,M.comp)??''),compName:String(pick(x,M.compName)||''),home,away,kickoff:ko,ext:pick(x,M.id),status:mapStatus(pick(x,M.status)),hg:hg==null||hg===''?null:+hg,ag:ag==null||ag===''?null:+ag});
      n++;if(++dirty%80===0)persist()}}
  const worker=async()=>{while(!stop&&!signal?.aborted){const i=cursor++;if(i>=days.length)return;const day=days[i];
    try{await takeDay(day)}catch(e){if(signal?.aborted)return;const msg=String(e.message||e).slice(0,180);errs.push(day+': '+msg);if(e.status===401||e.status===403||errs.length>=8)stop=true}}};
  try{await Promise.all(Array.from({length:Math.min(s.concurrency,days.length)},worker))}
  finally{persist()}
  return{n,days:days.length,stored:countSource('sportapi'),errs,aborted:!!signal?.aborted,stopped:stop};
}
const verification=r=>Object.keys(r.sources).length>1?'corroborated':'recognised'; // recognised ≠ independently verified
function result(r){ // settled result only from provider-final scores; conflicting sources => dispute
  const fs_=Object.values(r.sources).filter(s=>s.status==='final'&&s.hg!=null&&s.ag!=null);if(!fs_.length)return null;
  if(fs_.some(s=>s.hg!==fs_[0].hg||s.ag!==fs_[0].ag))return{conflict:true};
  return{hg:fs_[0].hg,ag:fs_[0].ag,n:fs_.length};
}

// ---------- team evidence ----------
function teamStats(asOf){
  const T={};let H=0,A=0,N=0;
  for(const r of Object.values(S.matches)){const x=result(r);if(!x||x.conflict||new Date(r.kickoff)>=asOf)continue;
    const w=Math.pow(0.5,(asOf-new Date(r.kickoff))/864e5/CFG.halfLifeDays);H+=x.hg;A+=x.ag;N++;
    for(const [t,gf,ga] of [[r.home,x.hg,x.ag],[r.away,x.ag,x.hg]]){const s=T[norm(t)]||(T[norm(t)]={name:t,n:0,w:0,gf:0,ga:0,pts:0,form:[]});
      s.n++;s.w+=w;s.gf+=w*gf;s.ga+=w*ga;s.pts+=gf>ga?3:gf===ga?1:0;s.form.push([r.kickoff,gf>ga?'W':gf===ga?'D':'L'])}}
  for(const s of Object.values(T)){s.form=s.form.sort().slice(-5).map(x=>x[1]).join('')}
  return{T,avgH:N?H/N:0,avgA:N?A/N:0,N};
}

// ---------- 1X2 engine: shrunk Poisson strengths + learned calibration weights ----------
const pois=(l,k)=>{let p=Math.exp(-l);for(let i=1;i<=k;i++)p*=l/i;return p};
const lam=(x,W)=>[x.lg*x.attH*x.defA*Math.exp(W.home),x.lg*x.attA*x.defH*Math.exp(W.away)];
function probs(lh,la,W){let H=0,D=0,A=0;for(let i=0;i<=10;i++)for(let j=0;j<=10;j++){let p=pois(lh,i)*pois(la,j);if(i===j){p*=Math.exp(W.draw);D+=p}else if(i>j)H+=p;else A+=p}const s=H+D+A;return{H:H/s,D:D/s,A:A/s}}

function generate(){
  const now=new Date(),st=teamStats(now),o={made:0,withheld:0,frozen:0,skipped:0};
  for(const r of Object.values(S.matches)){
    const ko=new Date(r.kickoff),ex=S.preds[r.key];
    if(ex&&!ex.frozen&&ko<=now){ex.frozen=true;ex.frozenAt=now.toISOString();o.frozen++}
    const sched=Object.values(r.sources).some(s=>s.status==='scheduled');
    if(ko<=now||!sched||ko-now>CFG.aheadDays*864e5)continue;
    if(S.state.halted||(ex&&ex.frozen)){o.skipped++;continue}
    const hs=st.T[norm(r.home)],as=st.T[norm(r.away)],ev=t=>({n:t?t.n:0,ok:!!t&&t.n>=CFG.minEvidence});
    const eh=ev(hs),ea=ev(as),why=[];
    if(!eh.ok)why.push(`${r.home}: ${eh.n}/${CFG.minEvidence} qualifying results`);
    if(!ea.ok)why.push(`${r.away}: ${ea.n}/${CFG.minEvidence} qualifying results`);
    const base={id:r.key,key:r.key,home:r.home,away:r.away,comp:r.compName,kickoff:r.kickoff,createdAt:now.toISOString(),frozen:false,
      fixture:{verification:verification(r),sources:Object.keys(r.sources)},evidence:{home:eh,away:ea}};
    if(why.length){S.preds[r.key]={...base,status:'withheld',reasons:why};o.withheld++;continue}
    const lg=(st.avgH+st.avgA)/2,k=CFG.priorGames,att=t=>(t.gf+k*lg)/(t.w+k)/lg,def=t=>(t.ga+k*lg)/(t.w+k)/lg;
    const x={lg,attH:att(hs),defH:def(hs),attA:att(as),defA:def(as)},W=S.model.W,[lh,la]=lam(x,W),p=probs(lh,la,W);
    const pk=Object.keys(p).sort((a,b)=>p[b]-p[a])[0];
    S.preds[r.key]={...base,status:'predicted',probs:p,pick:pk,confidence:p[pk],xg:[lh,la],features:x,weightsVersion:S.model.version};o.made++;
  }
  persist();return o;
}
function settle(){let n=0,disputed=0;
  for(const p of Object.values(S.preds)){if(p.settled)continue;const r=S.matches[p.key],x=r&&result(r);if(!x)continue;
    if(x.conflict){p.dispute=true;disputed++;continue}
    const o=x.hg>x.ag?'H':x.hg===x.ag?'D':'A';p.frozen=true;p.settled={hg:x.hg,ag:x.ag,outcome:o,sources:x.n,at:new Date().toISOString()};
    if(p.status==='predicted'){p.settled.brier=['H','D','A'].reduce((s,k)=>s+(p.probs[k]-(k===o?1:0))**2,0);p.settled.logloss=-Math.log(Math.max(p.probs[o],1e-9));p.settled.correct=p.pick===o}
    n++}
  persist();return{settled:n,disputed};
}
// ---------- online learning (gradient descent on log-loss, one verified settled match at a time) ----------
const clamp=(v,a,b)=>Math.max(a,Math.min(b,v)),LIM={home:[-.6,.6],away:[-.6,.6],draw:[-.5,.8]};
const sha=o=>crypto.createHash('sha256').update(JSON.stringify(o)).digest('hex');
function learn(){let n=0;
  const L=Object.values(S.preds).filter(p=>p.status==='predicted'&&p.settled&&!p.dispute&&!S.model.learned[p.id]&&(!CFG.learnNeedsCorroboration||p.settled.sources>1)).sort((a,b)=>a.kickoff<b.kickoff?-1:1);
  for(const p of L){const B={...S.model.W},o=p.settled.outcome,loss=W=>-Math.log(Math.max(probs(...lam(p.features,W),W)[o],1e-9)),W={};
    for(const k in B){const a={...B},b={...B};a[k]+=1e-4;b[k]-=1e-4;W[k]=clamp(B[k]-CFG.lr*(loss(a)-loss(b))/2e-4,...LIM[k])}
    S.model.W=W;S.model.version++;S.model.learned[p.id]=S.model.version;
    S.snaps.push({version:S.model.version,W:{...W},at:new Date().toISOString()});
    const e={seq:S.hist.length+1,type:'learn',predId:p.id,outcome:o,before:B,after:W,lossBefore:loss(B),lossAfter:loss(W),version:S.model.version,at:new Date().toISOString(),prev:S.hist.at(-1)?.hash||'genesis'};
    e.hash=sha(e);S.hist.push(e);n++}
  persist();return{learned:n,version:S.model.version};
}
function rollback(v){const s=S.snaps.find(x=>x.version===v);if(!s)return{error:'unknown version'};
  S.model.W={...s.W};S.model.version++;S.snaps.push({version:S.model.version,W:{...s.W},at:new Date().toISOString(),note:'rollback to v'+v});
  const e={seq:S.hist.length+1,type:'rollback',to:v,version:S.model.version,at:new Date().toISOString(),prev:S.hist.at(-1)?.hash||'genesis'};e.hash=sha(e);S.hist.push(e);persist();return{version:S.model.version};}
const chainOK=()=>S.hist.every((e,i)=>{const{hash,...r}=e;return e.prev===(i?S.hist[i-1].hash:'genesis')&&sha(r)===hash});

// ---------- analytics + accumulators ----------
function analytics(){const all=Object.values(S.preds),d=all.filter(p=>p.status==='predicted'&&p.settled),m=a=>a.length?a.reduce((x,y)=>x+y,0)/a.length:null,bins={},comp={};
  for(const p of d){const b=Math.min(Math.floor(p.confidence*10),9)/10;const q=bins[b]||(bins[b]={n:0,hit:0,conf:0});q.n++;q.hit+=+p.settled.correct;q.conf+=p.confidence;
    const c=comp[p.comp]||(comp[p.comp]={n:0,hit:0});c.n++;c.hit+=+p.settled.correct}
  return{total:all.length,predicted:all.filter(p=>p.status==='predicted').length,withheld:all.filter(p=>p.status==='withheld').length,settled:d.length,
    accuracy:m(d.map(p=>+p.settled.correct)),brier:m(d.map(p=>p.settled.brier)),logloss:m(d.map(p=>p.settled.logloss)),baselineLogloss:Math.log(3),
    calibration:Object.entries(bins).map(([b,q])=>({bin:+b,n:q.n,predicted:q.conf/q.n,actual:q.hit/q.n})),byComp:comp};}
function accumulators(){const A=CFG.acca,now=new Date();
  const c=Object.values(S.preds).filter(p=>p.status==='predicted'&&!p.settled&&new Date(p.kickoff)>now&&p.confidence>=A.minLegProb&&(!A.corroboratedOnly||p.fixture.verification==='corroborated')).sort((a,b)=>b.confidence-a.confidence).slice(0,A.maxLegs);
  if(c.length<A.minLegs)return{eligible:false,rules:A,reason:`${c.length} qualifying leg(s); need ${A.minLegs}. Legs must be corroborated fixtures with model probability ≥ ${A.minLegProb}. Odds are never used.`};
  return{eligible:true,rules:A,legs:c.map(p=>({home:p.home,away:p.away,kickoff:p.kickoff,pick:p.pick,probability:p.confidence})),combinedProbability:c.reduce((s,p)=>s*p.confidence,1)};}

// ---------- operations ----------
// One in-flight POST at a time. A hung run is aborted after OP_MAX_MS so the lock cannot stick
// for the life of the process; fixtures already upserted are still persisted by the ingest.
let activeOp=null;
const OP_MAX_MS=12*60*1000;
function startOp(name){
  if(activeOp&&!activeOp.finished){
    const age=Date.now()-activeOp.started;
    if(age<OP_MAX_MS){const err=new Error('operation in progress');err.status=409;err.body={error:'operation in progress',operation:activeOp.name,startedAt:new Date(activeOp.started).toISOString(),ageMs:age};throw err}
    try{activeOp.ctrl.abort()}catch{}
    activeOp.finished=true}
  const ctrl=new AbortController(),cur={name,started:Date.now(),ctrl,finished:false},killer=setTimeout(()=>ctrl.abort(),OP_MAX_MS);
  activeOp=cur;
  return{signal:ctrl.signal,finish(){clearTimeout(killer);cur.finished=true;if(activeOp===cur)activeOp=null}};}
const ingest=async(_b,signal)=>{const espn=await ingestESPN(signal);const sportapi=signal?.aborted?{n:0,stored:countSource('sportapi'),errs:['aborted before SportAPI'],aborted:true}:await ingestSportAPI(signal);S.state.ingest={at:new Date().toISOString(),espn,sportapi};persist();return{espn,sportapi}};
const cycle=async(_b,signal)=>{const ing=await ingest(null,signal);if(signal?.aborted)return{ingest:ing,aborted:true};return{ingest:ing,settle:settle(),learn:learn(),predict:generate()}};
const send=(res,c,o)=>{res.writeHead(c,{'content-type':'application/json'});res.end(JSON.stringify(o))};
const body=q=>new Promise(r=>{let d='';q.on('data',c=>d+=c);q.on('end',()=>{try{r(JSON.parse(d||'{}'))}catch{r({})}})});
const GET={
  status:()=>({halted:S.state.halted,operation:activeOp&&!activeOp.finished?{name:activeOp.name,startedAt:new Date(activeOp.started).toISOString()}:null,ingest:S.state.ingest,sources:{sportapi:{configured:!!(CFG.sa.base&&CFG.sa.key),stored:countSource('sportapi'),last:S.state.ingest?.sportapi||null},espn:{leagues:CFG.espn,stored:countSource('espn'),last:S.state.ingest?.espn||null}},model:{version:S.model.version,W:S.model.W},matches:Object.keys(S.matches).length,chainValid:chainOK(),sportapiConfigured:!!(CFG.sa.base&&CFG.sa.key),espnLeagues:CFG.espn,config:{minEvidence:CFG.minEvidence,acca:CFG.acca}}),
  fixtures:()=>Object.values(S.matches).filter(r=>new Date(r.kickoff)>Date.now()-864e5).sort((a,b)=>a.kickoff<b.kickoff?-1:1).map(r=>({...r,verification:verification(r),prediction:S.preds[r.key]||null})),
  predictions:()=>Object.values(S.preds).sort((a,b)=>a.kickoff<b.kickoff?1:-1).slice(0,500),
  teams:()=>Object.values(teamStats(new Date()).T).map(t=>({name:t.name,n:t.n,qualifying:t.n>=CFG.minEvidence,gf:+(t.gf/t.w).toFixed(2),ga:+(t.ga/t.w).toFixed(2),points:t.pts,form:t.form})).sort((a,b)=>b.n-a.n),
  analytics,accumulators,learning:()=>({model:S.model.W,version:S.model.version,snapshots:S.snaps,history:S.hist.slice(-200).reverse(),chainValid:chainOK()})};
const POST={
  ingest,settle:async()=>settle(),learn:async()=>learn(),predict:async()=>generate(),run:cycle,
  freeze:async b=>{if(b.mode==='lock'){let n=0;for(const p of Object.values(S.preds))if(!p.settled&&!p.frozen){p.frozen=true;p.frozenAt=new Date().toISOString();n++}persist();return{locked:n}}
    S.state.halted=b.mode==='halt';persist();return{halted:S.state.halted}},
  rollback:async b=>rollback(+b.version)};
http.createServer(async(q,res)=>{const u=new URL(q.url,'http://x'),k=u.pathname.replace('/api/','');
  try{
    if(u.pathname.startsWith('/api/')){
      if(q.method==='GET'&&GET[k])return send(res,200,GET[k]());
      if(q.method==='POST'&&POST[k]){const b=await body(q);let slot;try{slot=startOp(k)}catch(e){if(e.status===409)return send(res,409,e.body);throw e}try{return send(res,200,await POST[k](b,slot.signal))}finally{slot.finish()}}
      return send(res,404,{error:'not found'})}
    res.writeHead(200,{'content-type':'text/html'});res.end(fs.readFileSync(path.join(__dirname,'public','index.html')));
  }catch(e){send(res,500,{error:e.message})}
}).listen(CFG.port,()=>console.log('SoccerPredict Pro on :'+CFG.port));
if(E.AUTO_CYCLE_MIN)setInterval(()=>{let slot;try{slot=startOp('auto')}catch{return}cycle(null,slot.signal).catch(e=>console.error(String(e&&e.message||e))).finally(()=>slot.finish())},+E.AUTO_CYCLE_MIN*6e4);

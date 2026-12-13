import {durationKeys,countKeys,flat,fields,labels,daysLeft,day,addDays,today,month,hh,stats,manned,active,verified,airports,normalize,conflict,clocks,taxi,parseNumber,qualTypes,currency,ruleVersion,filterFlights} from './logbook-core.js';
import {esc as e,download,readTransfer,mapTransfer,sheet,vaultArchive} from './logbook-transfer.js';
import {spread,printHTML} from './logbook-spread.js';
import {createArchive,openArchive,verifySnapshot,archiveLimit,checksum} from './ledger-archive.js';
import {unlockCopy,provision} from './ledger-offline.js';
import {activityWindow} from './logbook-insights.js';

const field=document.body.classList.contains('lb-field');
let cache,restore,fieldMessage='',hiddenAt,syncing=false;
const root=document.getElementById('pilotLedger'),crew=document.getElementById('crewLogbook');
const reader=document.createElement('dialog');
reader.id='lb-reader';
reader.setAttribute('aria-label','Full-screen logbook');
document.body.append(reader);
reader.addEventListener('cancel',ev=>{ev.preventDefault();full=false;render();});
const api='/api/pilot-ledger';
const tabs={overview:'Pilot overview',book:'Digital logbook',add:'Add flight',history:'Flight history',currency:'Currency & recency',stats:'Statistics',licences:'Licences & qualifications',aircraft:'Aircraft',endorsements:'Endorsements',documents:'Documents',career:'Career progress',transfer:'Import & export',audit:'Audit & verification',crew:'Crew records'};
let state,view='overview',flight={},page=1,side=innerWidth<960?'left':'both',paper=true,review=false,zoom=100,full=false,editQ={},query={},assessment=today(),options={},error='',pending=false;
let includeFAA=false, report='activity', measure='total', monthOffset=0, returnTo=null;
function readPreferences(){
  try{includeFAA=localStorage.getItem('nga-lb-faa:'+state.owner)==='yes';}catch{includeFAA=false;}
}
const shownResults=c=>c.results.filter(r=>r.agency==='EASA'||includeFAA);
const visibleQualification=q=>includeFAA||!['FAA certificate','FAA medical','FAA IR','Flight review','Review alternative','IPC','Part 107'].includes(q.type);
let fileData,preview,originals,mapping={},fileLabel,docSearch='',geo,drills=[],selection=null;
const button=(text,cmd,cls='')=>'<button type="button" class="'+cls+'" data-cmd="'+e(cmd)+'">'+e(text)+'</button>';
const actions=(...a)=>'<div class="lb-actions">'+a.join('')+'</div>';
const card=(title,s,cls='')=>'<section class="lb-card '+cls+'"><h3>'+e(title)+'</h3>'+s+'</section>';
const grid=(...s)=>'<div class="lb-grid">'+s.join('')+'</div>';
const note=s=>'<p class="lb-note">'+e(s)+'</p>';
const metric=(k,v,sub='')=>'<div class="lb-metric"><small>'+e(k)+'</small><strong>'+e(v??'—')+'</strong><small>'+e(sub)+'</small></div>';
const input=(k,label,v='',type='text',extra='')=>'<label>'+e(label)+'<input type="'+type+'" name="'+e(k)+'" value="'+e(v)+'" '+extra+'></label>';
const select=(k,label,v,choices)=>'<label>'+e(label)+'<select data-native-select name="'+e(k)+'">'+choices.map(c=>{
  const [id,text]=Array.isArray(c)?c:[c,c];
  return '<option value="'+e(id)+'" '+(id===v?'selected':'')+'>'+e(text)+'</option>';
}).join('')+'</select></label>';
const link=(text,url)=>'<a target="_blank" rel="noopener noreferrer" href="'+e(url)+'">'+e(text)+' ↗</a>';
const easa='https://eur-lex.europa.eu/eli/reg/2011/1178/2026-02-22/eng';
const faa=(n,sub='A')=>'https://www.ecfr.gov/current/title-14/chapter-I/subchapter-D/part-61/subpart-'+sub+'/section-61.'+n;
const docs=(v,label='Source document')=>select('docId',label,v,[['','None linked'],...state.documents.map(d=>[d.id,d.name+' · '+d.created.slice(0,10)])]);
const formData=form=>Object.fromEntries(new FormData(form));
const findFlight=id=>state.flights.find(f=>f.id===id);
const unique=values=>[...new Set(values.filter(Boolean))].sort();
const sorted=rows=>[...rows].sort((a,b)=>b.date.localeCompare(a.date)||b.number-a.number);
const rows=()=>filterFlights(state.flights,query);
const fmt=(s,k,time=true)=>s[k]==null?(s.flights?'—':time?'00:00':'0'):(time?hh(s[k]):String(s[k]))+(s.partial.includes(k)?'*':'');
const limits=()=>Math.max(1,...(state.baseline?.spreads||[]).map(s=>s.spread),...state.flights.map(f=>f.spread));
const dbDate=()=>new Date().toISOString();
async function request(path='',data){
  const r=await fetch(api+path,{cache:'no-store',signal:AbortSignal.timeout(30000),...(data?{method:'POST',headers:{'Content-Type':'application/json','X-NGA-Ledger':'1'},body:JSON.stringify({revision:state.revision,...data})}:{})});
  const result=await r.json().catch(()=>({}));
  if(!r.ok)throw Object.assign(Error(result.error||'Unable to reach the private logbook.'),{status:r.status});
  return result;
}
function message(text){
  const el=root.querySelector('[role=status]');if(!el)return;
  el.textContent=text;el.hidden=!text;
  if(text)el.scrollIntoView({block:'nearest'});
}
async function reload(){
  state=await request();error='';
  readPreferences();
  if(!root.dataset.ready){page=limits();root.dataset.ready='yes';}
  home();
}
async function write(path,data,next=view){
  const result=await request(path,data);
  await reload();view=next;render();return result;
}
function reminders(c,d){
  const intervals=state.settings.remind||[90,60,30,14,7];
  const events=[...state.qualifications.filter(q=>visibleQualification(q)&&q.expiry&&q.status!=='Superseded').map(q=>[q.title,q.expiry]),
    ...state.documents.filter(d=>d.metadata.expiry&&!state.documents.some(v=>v.previous===d.id)).map(d=>[d.name,d.metadata.expiry]),
    ...(includeFAA?[['FAA review',c.reviewEnd]]:[]),
    ...shownResults(c).filter(r=>r.recorded>=r.target).map(r=>[r.agency+(r.night?' night':' general')+' count',r.expiry])];
  return unique(events.flatMap(([k,v])=>{
    if(!v||!intervals.length)return [];
    const left=daysLeft(v,d),stage=Math.min(...intervals.filter(n=>n>=left));
    if(!Number.isFinite(stage))return [];
    return [k+' · '+v+' · '+(left<0?'past date':stage+'-day reminder · '+left+' days left')];
  }));
}
function home(){
  const el=document.getElementById('lbHome');
  const d=today(),c=currency(state.flights,state.qualifications,d),s=stats(state.flights);
  const next=state.qualifications.filter(q=>visibleQualification(q)&&q.expiry>=d&&q.status!=='Superseded').sort((a,b)=>a.expiry.localeCompare(b.expiry))[0];
  el.innerHTML='<summary>Pilot status · '+fmt(s,'total')+' · '+reminders(c,d).length+' reminders</summary>'+
    note('Year '+fmt(stats(state.flights.filter(f=>f.date.startsWith(d.slice(0,4)))),'total')+' · Last 90 days '+manned(state.flights).filter(f=>f.date>addDays(d,-90)).length+' flights')+
    note('Recorded only · '+shownResults(c).map(r=>r.agency+(r.night?' night ':' ')+r.recorded+'/'+r.target).join(' · '))+
    note('Next: '+(next?next.title+' '+next.expiry:'—')+' · Medical printed: '+(state.qualifications.find(q=>q.type==='Medical'&&q.status!=='Superseded')?.expiry||'—')+(includeFAA?' · FAA review: '+(c.reviewEnd||'—'):'')+' · SEP '+fmt(c.working,'total')+'/12:00');
  el.hidden=false;
}
function history(list){
  if(!list.length)return note('No matching flights.');
  return '<div class="lb-list">'+sorted(list).map(f=>'<button type="button" data-cmd="edit:'+e(f.id)+'"><small>#'+e(f.number)+' · '+e(f.date)+'</small><b>'+e(f.from||f.kind)+' → '+e(f.to||f.model)+'</b><span>'+e(f.registration)+' · '+e(f.role)+'</span><strong>'+hh(f.total)+'</strong><small>'+e(f.status==='Draft'?'Draft':f.evidence)+'</small></button>').join('')+'</div>';
}
function overview(){
  const list=manned(state.flights),s=stats(list),c=currency(state.flights,state.qualifications,today());
  const alerts=reminders(c,today()),drafts=state.flights.filter(f=>f.status==='Draft');
  return '<div class="lb-hero"><div><small>PERSONAL FLYING RECORD &nbsp; / &nbsp; '+e(state.name)+'</small><h2>'+fmt(s,'total')+' <small>flight time</small></h2>'+e(s.flights)+' flights · '+unique(list.map(f=>f.registration)).length+' aircraft</div>'+
    actions(button('Open spread','go:book','prime'),button('Import records','go:transfer'))+'</div>'+
    grid(metric('Pilot in command',fmt(s,'pic')),metric('Dual received',fmt(s,'dual')),metric('Night',fmt(s,'night')),metric('Simulated instrument',fmt(s,'hood')),metric('Landings',fmt(s,'landings',false)))+
    (drafts.length?card('Awaiting confirmation',history(drafts)):'')+
    '<div class="lb-split">'+card('Recent flights',history(sorted(list).slice(0,5))+button('All flights','go:history'))+
    card('Passenger experience',shownResults(c).map(r=>'<p class="lb-line"><span>'+r.agency+(r.night?' · night':' · general')+'</span><b>'+r.recorded+' / '+r.target+'</b></p>').join('')+note('Recorded pairs only. Not a privileges check.')+button('Review evidence','go:currency'))+'</div>'+
    (alerts.length?card('Dates to review',alerts.map(note).join('')):'')+
    '<details class="lb-card" '+(!list.length?'open':'')+'><summary>Profile & in-app reminders</summary><form id="lb-settings">'+
    input('name','Name for manual entries · restore a .nga backup before editing',state.name,'text','required maxlength="100"')+actions(...[90,60,30,14,7].map(n=>'<label><input type="checkbox" name="r'+n+'" '+((state.settings.remind||[90,60,30,14,7]).includes(n)?'checked':'')+'> '+n+' days</label>'))+
    '<button>Save preferences</button></form></details>'+note('Only confirmed entries contribute. — unknown · * incomplete. Pilot verification is not authority approval.');
}
function evidence(kind,target,primary){
  if(!target)return '';
  const ids=unique([primary,...(state.links||[]).filter(l=>l.kind===kind&&l.target===String(target)).map(l=>l.document_id)]);
  const files=state.documents.filter(d=>ids.includes(d.id));
  const signed=(state.attestations||[]).filter(a=>a.entity===target);
  return actions(...files.map(d=>button('View '+d.name,'doc:'+d.id)),
    field?'':button('Link evidence','link:'+kind+':'+target),
    field||kind==='spread'?'':button('Pilot sign-off','attest:'+kind+':'+target))+
    signed.map(a=>note('Pilot review · '+a.actor+' · '+a.recorded.slice(0,10)+' · applies to saved revision '+a.digest.slice(0,12)+' only')).join('');
}
function book(){
  return actions(button('‹','prev'),select('lbPage','Spread',String(page),Array.from({length:limits()},(_,i)=>String(i+1))),button('›','next'),
    ...['left','both','right'].map(k=>button(k==='both'?'Two pages':k==='left'?'1–8':'9–12','side:'+k,k===side?'on':'')),
    button('−','minus'),button(zoom+'%','resetZoom'),button('+','plus'),button('Fit','fit'),button(paper?'Dark':'Paper','paper'),button(review?'Reading':'Review','review'),button(full?'Exit':'Full screen','full'),button('Print / PDF','print:single'))+
    evidence('spread',page)+
    (review?note('Grey · recorded    Green · reviewed    Amber · reconstructed    Red · unused or missing'):'')+
    '<div class="lb-scroll '+(paper?'paper ':'')+(review?'review':'')+'" style="--zoom:'+zoom/100+'">'+spread(state.flights,page,state.name,side)+'</div>'+note('Totals reflect recorded rows only. Drafts are in Flight history. Select a row to inspect or enter it.');
}
function editor(){
  let sections='';
  for(const [section,schema] of Object.entries(fields)){
    sections+='<details class="lb-card" open><summary>'+section+'</summary><div class="lb-grid">';
    for(const [k,t] of Object.entries(schema)){
      const v=flight[k]??'';
      if(Array.isArray(t))sections+=select(k,labels[k]||k,v,t);
      else if(['source','remarks','endorsement','reason'].includes(k))sections+='<label>'+t+'<textarea name="'+k+'">'+e(v)+'</textarea></label>';
      else if(durationKeys.includes(k))sections+=input(k,t+' · H:MM',v===''?'':hh(v),'text','placeholder="—"');
      else if(k==='ground')sections+=input(k,t,v,'number','min="0" list="lb-ground"');
      else sections+=input(k,t,v,k==='date'?'date':['out','off','on','in'].includes(k)?'datetime-local':[...countKeys,'row','number','spread','distance'].includes(k)?'number':'text',
        ['from','to'].includes(k)?'list="weatherAirportOptions"':k==='registration'?'list="lb-reg"':k==='distance'?'step="any" min="0"':['out','off','on','in'].includes(k)?'step="any"':'');
    }
    sections+='</div>';
    if(section==='Route & clocks')sections+=actions(...['Unknown',0,5,10,15,20].map(v=>button(v==='Unknown'?v:v+' min','taxi:'+v)),button('Estimate twilight','solar'))+
      '<div id="lb-timeline"></div>'+actions(button('Use block as qualifying time','useBlock'),button('Use air + taxi as qualifying time','useAir'))+'<div id="lb-solar">'+showSolar(flight.solar)+'</div>'+note('Use full dates, including after midnight. Taxi allocation splits odd minutes toward taxi-in. Enter qualifying time separately.');
    if(section==='Sources & sign-off')sections+=docs(flight.docId)+note('Only verify when the source supports the credit. Confirmed rows affect your working totals. Changes to a confirmed flight require a reason.');
    sections+='</details>';
  }
  const correcting=flight.importIndex!=null;
  return (correcting?note('Import row '+(flight.importIndex+1)+' · correct only from evidence. The original source is preserved.'):!flight.id?actions(button('Use active EFB flight','prefill'),button('Select crew entry','go:crew')):actions(button('Revision history','revisions:'+flight.id),button('Void entry','void:'+flight.id)))+
    (flight.id&&!flight.queued?card('Source & revision',evidence('flight',flight.id,flight.docId)+
      note(flight.reason||flight.source||'No evidence note')+
      (flight.writtenOut?note('Written UTC '+flight.writtenOut+' – '+flight.writtenIn+' · Taxi out / in: '+hh(flight.taxiOut)+' / '+hh(flight.taxiIn)):'')+
      '<details><summary>Field evidence</summary>'+Object.entries(flight.provenance||{}).map(([k,v])=>note(k+' · '+v.status+' · '+v.source)).join('')+'</details>'):'')+
    (flight.flightId?note('Linked EFB file: '+flight.flightId+' · check actual route and timestamps before confirming.'):'')+
    '<form id="lb-flight"><datalist id="lb-reg">'+unique(state.flights.map(f=>f.registration)).map(x=>'<option>'+e(x)+'</option>').join('')+'</datalist>'+sections+
    '<footer class="lb-actions lb-sticky">'+(correcting?button('Cancel','go:transfer')+'<button type="submit" class="prime">Update preview</button>':'<button type="submit" value="draft">'+(flight.status==='Confirmed'?'Move to draft':'Save draft')+'</button><button type="submit" value="confirm" class="prime">Confirm entry</button>')+'</footer></form>';
}
function showSolar(s){
  if(!s)return note('Night unknown until coordinates and OUT / IN clocks are available.');
  return note('Estimate only · '+s.samples+'/'+s.count+' GPS minutes; remaining minutes interpolate endpoints. Civil twilight (EASA default / FAA logging): '+hh(s.day)+' day · '+hh(s.night)+' night. FAA passenger window estimate '+hh(s.window)+' · verify event times against published data.')+
    [s.departure,s.arrival].map((p,i)=>note((i?'Arrival':'Departure')+' UTC · '+Object.entries(p).map(([k,t])=>k+' '+(t?t.slice(5,16).replace('T',' '):'—')).join(' · '))).join('')+
    '<div class="lb-track">'+s.changes.map((c,i)=>'<i style="background:'+(c.dark?'#294375':'#f3bf69')+';flex:'+
    ((Date.parse(s.changes[i+1]?.time)||Date.parse(s.changes[0].time)+s.count*60000)-Date.parse(c.time))+'"></i>').join('')+'</div>'+
    note(s.changes.map(c=>c.time.slice(11,16)+'Z '+(c.dark?'night':'day')).join(' → '));
}
function timeline(){
  const el=root.querySelector('#lb-timeline');if(!el)return;
  try{
    const f=formData(el.closest('form')),c=clocks({...f,ground:parseNumber(f.ground,'ground')});
    const parts=[c.before,c.air??parseNumber(f.air,'air'),c.after];
    el.innerHTML='<div class="lb-track">'+parts.map((n,i)=>'<i style="flex:'+(n||0)+'"></i>').join('')+'</div>'+
      note('Taxi out '+hh(parts[0])+' · Air '+hh(parts[1])+' · Taxi in '+hh(parts[2])+' · Block '+hh(c.block))+
      note(Object.values(c.utc).map(x=>x?x.slice(0,16).replace('T',' ')+'Z':'—').join(' → '));
  }catch(err){el.textContent=err.message;}
}
const current=()=>currency(state.flights,state.qualifications,assessment,options);
function drill(label,list,cls=''){
  const index=drills.push(list)-1;
  return button(label,'drill:'+index,cls);
}
function recency(c=current()){
  function passengerCards(agency){
    return '<div class="lb-split lb-passengers">'+c.results.filter(r=>r.agency===agency).map(r=>{
      const caution=['Insufficient','Count expires soon','Pending documentation'].includes(r.status);
      const tally=(label,count)=>'<div><small>'+label+'</small><strong>'+count+' <span>/ '+r.target+'</span></strong>'+
        '<progress max="'+r.target+'" value="'+Math.min(count,r.target)+'" aria-label="'+label+'"></progress></div>';
      return card(r.agency+' · '+(r.night?'Night passengers':'General passengers'),
        '<div class="lb-line"><b class="lb-verdict'+(caution?' caution':'')+'">'+e(r.status)+'</b>'+link(r.ref,r.agency==='FAA'?faa(57):easa)+'</div>'+
        '<div class="lb-tallies">'+tally('Recorded pairs',r.recorded)+tally('Supported',r.supported)+'</div>'+
        note(r.takeoffs+' T/O · '+r.landings+(r.night&&r.agency==='FAA'?' full stops':' landings')+(r.agency==='EASA'?' · '+r.approaches+' supported approaches':''))+
        (r.needs.length?note('Verify: '+r.needs.join(', ')+'.'):'')+
        (r.expiry?note('Count boundary '+r.expiry+' · '+daysLeft(r.expiry,assessment)+' days.'):'')+
        '<details><summary>Contributors & exclusions</summary>'+r.details.map(x=>'<div class="lb-line">'+button('#'+(x.f.number??'—')+' · '+x.f.date,'edit:'+x.f.id)+'<small>'+e(x.boundary?x.to+' / '+x.ld+' · boundary '+x.boundary+' · ':'')+e(x.reason||'Supported')+'</small></div>').join('')+'</details>');
    }).join('')+'</div>';
  }
  const version=includeFAA?ruleVersion:ruleVersion.split(' / ')[0];
  return note('As of '+assessment+' · '+version+'. Verify event times at the boundary. Counts alone do not establish eligibility.')+
    passengerCards('EASA')+
    card('SEP Land · FCL.740.A',c.sep?note(c.start+' — '+c.sep.expiry+' · '+daysLeft(c.sep.expiry,assessment)+' days to printed expiry. Standard experience route.')+
      grid(...[['Total','total',720],['PIC','pic',360],['Takeoffs','takeoffs',12],['Landings','landings',12]].map(([k,key,v])=>metric(k,fmt(c.working,key,v>12)+' / '+(v>12?hh(v):v),'Supported '+fmt(c.credit,key,v>12))),metric('FI / CRI',hh(c.training)+' / 01:00',c.exempt?'Exemption on record':'Document refresher'))+
      note(c.checkOK?'Check on record · review examiner evidence':'Alternative: relevant check within final 3 months. Review any training exemption.')+drill('View SEP evidence',c.pool):note('Enter the actual SEP expiry to calculate the experience window.'))+
    (includeFAA?passengerCards('FAA')+card('FAA review & instrument experience',grid(metric('§61.56 · review',c.reviewEnd||'Pending',c.review?'Last '+c.review.issue:'Add an endorsed review or alternative'),metric('§61.57(c) · approaches',c.instrument.count+' / 6','Hold: '+(c.instrument.hold?'yes':'unconfirmed')+' · Track: '+(c.instrument.track?'yes':'unconfirmed')))+
      note(month(assessment,-6)+' to assessment · '+c.instrument.status+(c.instrument.until?' · supported through '+c.instrument.until:''))+drill('Instrument records',c.instrument.rows)):'')+
    card('Privilege checks',state.qualifications.filter(q=>visibleQualification(q)&&['FAA certificate','FAA medical','Medical','Licence','Endorsement','EASA IR','FAA IR'].includes(q.type)).map(q=>note(q.title+' · '+q.status+(q.expiry?' · printed '+q.expiry:''))).join('')+note('Printed dates are not a determination of fitness. Check original documents, restrictions, flight review, endorsements and foreign credit.'));
}
function currencyView(){
  return '<form id="lb-currency" class="lb-card"><div class="lb-controls">'+
    input('date','Assessment date',assessment,'date','required')+
    select('operation','Operation',options.dayOnly?'Day':'Day & night',['Day & night','Day'])+
    '<label class="lb-switch"><input name="includeFAA" type="checkbox" role="switch" '+(includeFAA?'checked':'')+'> Include FAA</label>'+
    '<button class="prime">Recalculate</button></div>'+
    '<details><summary>Class & type · '+e(options.className||'SEP Land')+(includeFAA?' / '+e(options.faaClass||'ASEL'):'')+'</summary>'+
    grid(input('className','EASA single-pilot class',options.className||'SEP Land'),input('typeRating','Type if required',options.typeRating),
       includeFAA?input('faaClass','FAA airplane class',options.faaClass||'ASEL')+'<label><input name="tailwheel" type="checkbox" '+(options.tailwheel?'checked':'')+'> FAA tailwheel</label>':'')+
    '</details></form>'+recency();
}
function qualifications(endorsements){
  const list=state.qualifications.filter(q=>!endorsements||['Endorsement','Complex','Training','Flight review','IPC','SEP check'].includes(q.type)),q=editQ;
  return card(q.id?'Revise qualification':'Add qualification', '<form id="lb-qualification">'+grid(select('type','Record type',q.type||(endorsements?'Endorsement':'Licence'),qualTypes),input('title','Title',q.title,'text','required'),input('issue','Issue / completion',q.issue,'date'),input('expiry','Printed expiry',q.expiry,'date'),input('authority','Issuer / instructor',q.authority),select('status','Evidence status',q.status,['Pending','Recorded','Verified','Superseded']),docs(q.docId),input('notes','Limitations / evidence',q.notes))+
    actions('<button class="prime">Save record</button>',q.id?button('New record','newQ'):'')+'</form>'+note('Verified means you checked a linked source, not official approval. Upload a signed endorsement in Documents. Medical expiry is not a fitness assessment.'))+
    '<div class="lb-split">'+list.map(q=>card(q.title,'<b>'+e(q.type)+' · '+e(q.status)+'</b>'+note([q.authority,q.issue,q.expiry?'Printed '+q.expiry+' ('+daysLeft(q.expiry,today())+' days)':'',q.notes].filter(Boolean).join(' · '))+actions(button('Review','qual:'+q.id),evidence('qualification',q.id,q.docId)))).join('')+'</div>';
}
const categories=['Pilot licence','Medical','FAA verification','IACRA','Training','Skill test','Instructor endorsement','Night rating','Language','Differences','Flight review','Personal logbook','Journey log','Jeppesen photograph','Other'];
function documents(){
  const list=state.documents.filter(d=>[d.name,d.metadata.category,d.metadata.authority].join(' ').toLowerCase().includes(docSearch.toLowerCase()));
  return card('Private vault','<form id="lb-upload">'+grid(input('file','PDF, JPEG or PNG · 2 MiB','','file','accept="application/pdf,image/png,image/jpeg" required'),select('category','Category','',categories),input('authority','Issuer'),input('issue','Issued','','date'),input('expiry','Expiry','','date'),docs('','Previous version'),select('verification','Review','',['Unverified','Checked against original']))+'<button>Upload document</button></form>'+note('Link a document from a flight or qualification. Originals and prior versions are retained.'))+
    '<form class="lb-actions" id="lb-search">'+input('search','Find a document',docSearch,'search')+'<button>Search</button></form><div class="lb-split">'+
    list.map(d=>card(d.name,note(d.metadata.category+' · '+d.metadata.verification+' · '+d.created.slice(0,10)+(d.previous?' · Replaces '+state.documents.find(x=>x.id===d.previous)?.name:'')+(d.metadata.expiry?' · Expires '+d.metadata.expiry:''))+
      actions(button('Preview','doc:'+d.id),'<a download href="'+api+'/documents/'+d.id+'?download=1">Download</a>')+state.qualifications.filter(q=>q.docId===d.id).map(q=>note(q.title)).join('')+history(state.flights.filter(f=>f.docId===d.id)))).join('')+'</div>'+
    (state.baseline?card('Source checklist',state.baseline.expectedDocuments.map(note).join('')):'');
}
function modal(title,content){
  const d=document.createElement('dialog');d.className='lb-dialog';d.innerHTML='<header><b>'+e(title)+'</b><button type="button">Done</button></header>'+content;
  document.body.append(d);d.querySelector('button').onclick=()=>d.close();d.onclose=()=>d.remove();d.showModal();return d;
}
const ranges=['All time','Today','This week','This month','This year','Previous year','Last 30 days','Last 90 days','Last 12 months','Custom'];
function filters(compact=false){
  const list=state.flights;
  const extra=Object.keys(query).filter(k=>query[k]&&!['start','end'].includes(k));
  const details='<summary>Filters'+(extra.length?' ('+extra.length+')':'')+(compact?' · '+rows().length+' rows':' · '+e(query.start||'Beginning')+' → '+e(query.end||'Latest')+' · '+rows().length+' rows')+'</summary>';
  return '<details class="'+(compact?'lb-filter-line':'lb-card')+'">'+details+'<form id="lb-filter">'+
    grid(select('period','Period','Custom',ranges),input('start','From',query.start,'date'),input('end','To',query.end,'date'),input('search','Find a flight',query.search,'search'),input('airport','Airport',query.airport),
    ...['registration','model','country','purpose','role','light','xc','instructorName','phase','evidence','status'].map(k=>select(k,labels[k]||({country:'Country',light:'Light',status:'Status'}[k])||(Array.isArray(flat[k])?k:flat[k]),query[k],[['','Any'],...unique(k==='country'?list.flatMap(f=>(f.places||[]).map(p=>p?.country)):k==='light'?['Day','Night']:list.map(f=>f[k]))])))+
    actions('<button class="prime">Apply filters</button>',button('Reset','clear'))+'</form></details>';
}
function setDates(o){
  const d=today(),year=Number(d.slice(0,4)),mode=ranges.indexOf(o.period);
  if(mode===9)return;
  o.start=['',d,addDays(d,-((new Date(d).getUTCDay()+6)%7)),month(d),year+'-01-01',(year-1)+'-01-01',addDays(d,-29),addDays(d,-89),month(d,-11)][mode];
  o.end=mode===0?'':mode===5?(year-1)+'-12-31':d;
}
function metrics(list){
  const flights=sorted(manned(list)),s=stats(list);
  return grid(...Object.entries({total:'Total',pic:'PIC',dual:'Dual',solo:'Solo',postPic:'Post-licence PIC',xc:'General XC',picXC:'PIC XC',dualXC:'Dual XC',soloXC:'Solo XC',international:'International',faaXC:'FAA XC · documented',night:'Night',actual:'Actual instrument',hood:'Simulated instrument',ifr:'IFR',se:'Single engine',me:'Multi-engine',sim:'Device · separate',drone:'Drone · separate'}).map(([k,v])=>metric(v,fmt(s,k))),
    ...Object.entries({flights:'Flights',takeoffs:'Takeoffs',landings:'Landings',full:'Full stops',touch:'Touch & go',approaches:'Approaches'}).map(([k,v])=>metric(v,fmt(s,k,false))),
    metric('Types',unique(flights.map(f=>f.model)).length),metric('Registrations',unique(flights.map(f=>f.registration)).length),metric('Airports',unique(flights.flatMap(airports)).length),
    metric('Known countries',unique(flights.flatMap(f=>(f.places||[]).map(p=>p?.country))).length||'—'),
    metric('Recorded NM',s.distance==null?'—':s.distance.toFixed(1)+(s.partial.includes('distance')?'*':'')),metric('Average',s.flights?hh(Math.round(s.total/s.flights)):'—'),metric('Longest',s.flights?hh(Math.max(...flights.map(f=>f.total))):'—'),metric('First flight',flights.at(-1)?.date),metric('Most recent',flights[0]?.date))+
    note('Confirmed only · — unknown · * incomplete sum · Devices and drones excluded from flight experience.');
}
function groups(list,key){
  const map=new Map();
  for(const f of list)for(const k of new Set([key(f)].flat().filter(Boolean))){if(!map.has(k))map.set(k,[]);map.get(k).push(f);}
  return [...map.entries()].sort(([a],[b])=>a.localeCompare(b));
}
function bars(title,series,mode='time'){
  const ranked=series.map(([k,a,v,partial])=>[k,a,v??(mode==='time'?stats(a).total:a.length),partial]);
  const max=Math.max(1,...ranked.map(x=>x[2]));
  if(mode==='count')ranked.sort((a,b)=>b[2]-a[2]);
  return card(title,!ranked.length?note('No data recorded.'):'<div class="lb-bars">'+ranked.map(([k,a,v,partial])=>
    '<button type="button" '+(a.length?'data-cmd="drill:'+(drills.push(a)-1)+'"':'disabled')+'><span>'+e(k)+'</span><b>'+e(mode==='time'?hh(v):v)+(partial?'*':'')+'</b>'+
    '<span class="lb-meter"><i style="width:'+100*v/max+'%"></i></span></button>').join('')+'</div>');
}
function segments(label,choices,value,cmd){
  return '<div class="lb-segments" role="group" aria-label="'+e(label)+'">'+Object.entries(choices).map(([id,text])=>
    '<button type="button" aria-pressed="'+(value===id)+'" data-cmd="'+cmd+':'+id+'">'+e(text)+'</button>').join('')+'</div>';
}
const calendarLabel=new Intl.DateTimeFormat('en-GB',{month:'short',timeZone:'UTC'});
const measures={total:'Hours',flights:'Flights',landings:'Landings',running:'Cumulative'};
function monthlyChart(list){
  const window=activityWindow(list,measure,monthOffset);
  monthOffset=window.offset;
  const time=['total','running'].includes(measure);
  const title=measure==='running'?'Cumulative hours':'Monthly '+measures[measure].toLowerCase();
  const columns=window.points.map(({date,list:group,value,partial})=>{
    const stamp=calendarLabel.format(new Date(date)),year=date.slice(0,4);
    const number=value==null?'—':(time?hh(value):value)+(partial?'*':'');
    const cmd=group.length?'data-cmd="drill:'+(drills.push(group)-1)+'"':'disabled';
    return '<button type="button" '+cmd+' aria-label="'+e(stamp+' '+year+' · '+number+(group.length?' · Review flights':' · no flights'))+'">'+
      '<b>'+e(number)+'</b><span class="lb-column"><i style="height:'+((value??0)/window.peak*100)+'%"></i></span>'+
      '<span>'+stamp+'<small>'+year+'</small></span></button>';
  }).join('');
  return '<section class="lb-card lb-chart"><div class="lb-line"><h3>'+title+'</h3>'+
    '<div class="lb-pager"><button aria-label="Previous six months" data-cmd="months:older" '+(window.older?'':'disabled')+'>‹</button>'+
    '<button aria-label="Next six months" data-cmd="months:newer" '+(window.offset?'':'disabled')+'>›</button></div></div>'+
    segments('Chart measure',measures,measure,'measure')+
    '<div class="lb-columns">'+columns+'</div>'+note('Select a month to inspect '+(measure==='running'?'all filtered flights through that month.':'its flights.'))+'</section>';
}
function headline(list,s){
  const values=[['total','Flight time'],['pic','PIC'],['dual','Dual'],['night','Night'],['hood','Sim. inst.'],['landings','Landings']];
  return '<section class="lb-headline" aria-label="Flight totals">'+values.map(([k,label])=>{
    const group=k==='total'?list:list.filter(f=>k==='landings'?f.dayLD||f.nightLD:f[k]>0);
    return '<button type="button" '+(group.length?'data-cmd="drill:'+(drills.push(group)-1)+'"':'disabled')+'>'+
      '<span>'+label+'</span><strong>'+e(fmt(s,k,k!=='landings'))+'</strong></button>';
  }).join('')+'</section>';
}
function analytics(){
  const filtered=rows(),list=manned(filtered),s=stats(list);
  const reports={activity:'Activity',routes:'Aircraft & routes',events:'Movements',figures:'All figures'};
  const range=Object.keys(query).some(k=>query[k]);
  const period=ranges.find(r=>{const p={period:r};setDates(p);return r!=='Custom'&&p.start===(query.start||'')&&p.end===(query.end||'');})||'Custom';
  const head='<div class="lb-report-head">'+segments('Statistics report',reports,report,'report')+
    select('lbPeriod','Period',period,ranges)+filters(true)+'</div>'+
    (period==='Custom'?note((query.start||'Beginning')+' → '+(query.end||'Latest')):'')+headline(list,s);
  const legend=note(s.flights+' confirmed flights · H:MM · — no data · * incomplete sum. Devices and drones are separate.');
  if(report==='figures')return head+metrics(filtered);
  if(!list.length)return head+card('No confirmed flights'+(range?' in this selection':''),note('Drafts and device entries do not count toward flight time.')+
    actions(range?button('Clear filters','clear','prime'):button('Add flight','go:add','prime'),button('View history','go:history')));
  if(report==='routes'){
    return head+'<div class="lb-split">'+bars('Aircraft · hours',groups(list,f=>f.registration))+bars('Airport visits',groups(list,airports),'count')+
      bars('Routes',groups(list,f=>airports(f).join(' → ')),'count')+bars('Duration',groups(list,f=>f.total<30?'< 30 min':f.total<60?'30–59 min':f.total<120?'1–2 h':'≥ 2 h'),'count')+'</div>'+
      (field?'':card('Flight geography','<div id="lb-map"></div>'+note('Recorded airports only · lines join landing points, not flown tracks. Select a marker to review flights.')))+legend;
  }
  if(report==='events'){
    const months=groups(list,f=>f.date.slice(0,7));
    return head+'<div class="lb-split">'+bars('Takeoffs & landings',months.flatMap(([k,a])=>{
      const totals=stats(a);
      return ['takeoffs','landings'].filter(x=>totals[x]!=null).map(x=>[k+' '+x,a,totals[x],totals.partial.includes(x)]);
    }),'events')+card('Flying days · hours','<div class="lb-days">'+groups(list,f=>f.date).map(([d,a])=>'<button type="button" style="--heat:'+Math.min(90,20+stats(a).total/2)+'%" data-cmd="drill:'+(drills.push(a)-1)+'">'+d+'<br>'+hh(stats(a).total)+'</button>').join('')+'</div>')+'</div>'+legend;
  }
  const split={pic:'Pilot in command',dual:'Dual received',day:'Day',night:'Night',local:'Local',xc:'Cross-country'};
  const series=Object.entries(split).filter(([k])=>s[k]!=null).map(([k,name])=>[name,
    list.filter(f=>k==='day'?f.night!=null&&f.total>f.night:k==='xc'?f.xc==='General XC':k==='local'?f.xc==='Local':f[k]>0),s[k],s.partial.includes(k)]);
  return head+'<div class="lb-activity">'+monthlyChart(list)+bars('Flight time breakdown',series)+'</div>'+legend+
    bars('By year · hours',groups(list,f=>f.date.slice(0,4)));
}
function mapView(){
  const box=root.querySelector('#lb-map');if(!box)return;
  const list=manned(rows()),points=list.flatMap(f=>f.places.filter(Boolean));
  if(!points.length||!window.L){box.textContent='Coordinates or map library unavailable.';return;}
  geo=L.map(box,{scrollWheelZoom:false});
  if(!state.local)L.tileLayer('https://tile.openstreetmap.org/{z}/{x}/{y}.png',{attribution:'© <a href="https://www.openstreetmap.org/copyright">OpenStreetMap</a>'}).addTo(geo);
  const position=p=>[p.lat,p.lon];
  for(const f of list)if(f.places.every(Boolean))L.polyline(f.places.map(position),{color:'#125797'}).addTo(geo);
  for(const [code,group] of groups(list,airports)){
    const pt=points.find(p=>p.code===code);if(!pt)continue;
    const label=document.createElement('span');label.textContent=code;
    L.circleMarker(position(pt),{radius:9,fillOpacity:1}).bindTooltip(label,{permanent:true}).addTo(geo).on('click',()=>showDrill(group));
  }
  geo.fitBounds(points.map(position),{padding:[35,35],maxZoom:10});
}
function career(){
  const all=manned(state.flights),qual=state.qualifications,c=current(),lines=[];
  const prog=(label,key,target,group)=>drill(label+' · '+hh(stats(group)[key]||0)+' / '+hh(target),group);
  const doc=(...types)=>types.map(t=>button(t+' · '+(qual.find(q=>q.type===t)?.status||'No evidence'),'go:licences'));
  const step=(title,ref,url,...items)=>lines.push(card(title,link(ref,url)+actions(...items)));
  const accepted=all.filter(f=>verified(f)&&f.faaAccepted==='Yes'&&f.category==='Aeroplane');
  const xc=purpose=>accepted.filter(f=>f.farthest>50&&['Both',purpose].includes(f.faaXC)&&f.xc==='General XC');
  step('SEP revalidation','FCL.740.A',easa,button('Review experience & FI credit','go:currency'),drill('Review qualifying period',c.pool));
  step('Foreign-based private','§61.75',faa(75,'B'),...doc('Licence','Verification','FAA medical','FAA certificate'));
  step('Flight review','§61.56',faa(56),...doc('Flight review','Review alternative'));
  step('Complex aeroplane','§61.31(e)',faa(31),...doc('Complex'));
  step('FAA instrument','§61.65(d)',faa(65,'B'),prog('Documented XC PIC','pic',3000,xc('IR')),drill('Review instrument training, long XC & approaches',accepted.filter(f=>f.actual||f.hood)),...doc('FAA IR'));
  step('FAA commercial · single engine','§61.129(a)',faa(129,'F'),prog('Airplane time toward total','total',15000,accepted),prog('Airplane PIC','pic',6000,accepted),prog('XC PIC','pic',3000,xc('Commercial')));
  step('EASA instrument','FCL.610 / Appendix 6',easa,drill('Review PIC cross-country',all.filter(f=>f.pic&&f.xc==='General XC')),...doc('EASA IR'));
  step('EASA CPL & ATPL','FCL.315 / FCL.510.A',easa,drill('Review verified aeroplane time',all.filter(f=>verified(f)&&f.category==='Aeroplane')),...doc('Training','Milestone'));
  step('Remote pilot','§107.61','https://www.ecfr.gov/current/title-14/chapter-I/subchapter-F/part-107/subpart-C/section-107.61',...doc('Part 107'));
  return note('Selected progress checks, not complete eligibility pathways. A landing over 50 NM from departure is a distance screen only. Verify coordinates, navigation, rating purpose, training and endorsements.')+
    '<div class="lb-split">'+lines.join('')+'</div>'+card('Training timeline',qual.filter(q=>q.issue).map(q=>note(q.issue+' · '+q.title+' · '+q.status)).join(''))+
    card('Journeys · farthest known landing',all.filter(f=>f.xc==='General XC').map(f=>button('#'+f.number+' · '+airports(f).join(' → ')+' · '+(f.farthest==null?'unknown':f.farthest.toFixed(1)+' NM'),'edit:'+f.id)).join(''));
}
function audit(){
  const b=state.baseline,records=manned(state.flights);
  let html='';
  if(b){
    const limit=b.targets.find(t=>t.key==='flights')?.target||0;
    const list=records.filter(f=>f.number<=limit),working=stats(list),supported=stats(list.filter(verified));
    const missing=Array.from({length:Math.min(10000,limit)},(_,i)=>i+1).filter(n=>!list.some(f=>f.number===n));
    html=card('Historical audit · '+b.auditDate,note(list.length+' / '+limit+' records. Missing: '+(missing.join(', ')||'none'))+
      b.spreads.map(t=>{
        const group=list.filter(f=>f.spread===t.spread),s=stats(group);
        return drill('Spread '+t.spread+' · '+group.length+' rows · total '+hh(s.total||0)+' / '+hh(t.total)+' · PIC '+hh(s.pic||0)+' / '+hh(t.pic)+' · dual '+hh(s.dual||0)+' / '+hh(t.dual),group);
      }).join(''))+
      card('Reconciliation · flight records only','<div class="lb-table"><table><thead><tr><th>Measure</th><th>Target</th><th>Working</th><th>Difference</th><th>Verified</th></tr></thead><tbody>'+
      b.targets.map(({key:k,time,target,label})=>'<tr><td>'+e(label)+'</td><td>'+(time?hh(target):target)+'</td><td>'+e(fmt(working,k,time))+'</td><td>'+(working[k]==null?'—':time?hh(working[k]-target):working[k]-target)+'</td><td>'+e(fmt(supported,k,time))+'</td></tr>').join('')+'</tbody></table></div>'+note('— unknown · * incomplete. Differences reflect available records only, not errors to correct by adjusting time.'))+
      card('Source discrepancies','<form id="lb-notes">'+b.discrepancies.map((v,i)=>input('n'+i,v,state.settings.notes?.['n'+i]||'','text','placeholder="Open · add resolution or evidence"')).join('')+'<button>Save review notes</button></form>');
  }
  return html+card('Recent changes',button('Download audit trail','auditFile')+state.revisions.map(r=>note(r.recorded.slice(0,16)+'Z · '+r.actor+' · '+r.action)).join(''));
}
function protection(){
  const pass=input('passphrase','Archive passphrase','','password','minlength="14" required autocomplete="off"');
  const destination=state.local?'Local logbook':'Online · '+state.account;
  const recovery=state.revision?note('Restore requires an unused logbook. Existing records and preferences will not be overwritten.'):
    restore?note('From: '+restore.archive.profile.name+' · '+restore.archive.created.slice(0,10))+
      grid(...['flight','qualification','document','revision'].map(k=>metric(k+'s',restore.archive.manifest[k].count)))+
      note('Destination: '+destination)+
      (state.local?'':'<label><input type="checkbox" id="lb-personal"> This is my private, unshared account. Upload my records, documents and audit history to Pilot Ops.</label>')+
      actions(button('Restore verified archive','restore','prime'),button('Cancel','cancelRestore')):
    note('Choose your own .nga file. Preview and decryption happen on this device. Your passphrase stays here.'+(state.local?'':' Online restore limit: 8 MiB.'))+
    '<form id="lb-recover">'+grid(input('file','Recovery archive','','file','accept=".nga" required'),pass)+'<button>Verify & preview</button></form>';
  return card('Restore logbook',recovery)+card('Recovery & offline access',
    note('Create a separate passphrase of at least 14 characters. Keep it apart from the backup. A lost passphrase cannot be reset.')+
    '<form id="lb-secure">'+grid(pass,input('repeat','Confirm passphrase','','password','minlength="14" required autocomplete="off"'))+
    actions('<button class="prime" value="archive">Save encrypted archive</button>','<button value="device">Download offline copy</button>',
      '<a href="/pilot-fieldbook.html">Open downloaded logbook</a>')+'</form>'+
    note('All saved records, drafts, evidence and revisions. 60 MiB archive limit. Browser storage can be evicted. Test offline before travel. Refresh the copy after editing online.'));
}
function fieldBar(){
  return card('Device copy · '+cache.created.slice(0,10),'<div id="lb-state" role="note">'+e(syncLabel())+'</div>'+
    actions(button('Retry sync','sync'),button('Review conflict','rebase'),button('Export queued drafts','queueFile'),
      '<a href="/booking-ops#logbook">Back to Pilot Ops</a>'));
}
function syncLabel(){
  return (navigator.onLine?'Network available':'Offline')+' · '+cache.count+' unsent draft(s). '+fieldMessage;
}
function restrictCopy(){
  root.querySelectorAll('#lb-settings,#lb-notes,#lb-upload,#lb-qualification,[data-cmd="go:transfer"],[data-cmd="prefill"],[data-cmd="go:crew"],[data-cmd="solar"],[data-cmd^="void:"],a[download],[value="confirm"],[data-cmd^="qual:"],#lb-map').forEach(el=>el.remove());
  if(flight.status==='Confirmed')root.querySelectorAll('#lb-flight :is(input,textarea,select,button)').forEach(el=>el.disabled=true);
}

async function syncCopy(){
  if(!cache||syncing||!navigator.onLine||!cache.count)return;
  syncing=true;
  const local=cache;
  try{
    await local.sync(request);
    if(local!==cache)return;
    fieldMessage='Drafts acknowledged. Review in Pilot Ops to confirm.';
  }catch(err){
    if(local!==cache)return;
    fieldMessage='Sync paused: '+err.message+' Drafts retained.';
  }finally{
    syncing=false;
    if(local===cache){
      state=local.display();
      const label=root.querySelector('#lb-state');
      if(label)label.textContent=syncLabel();
      if(view==='history'||view==='overview')render();
    }
  }
}
function lockCopy(){
  cache=null;state=null;flight={};drills=[];full=false;
  document.querySelectorAll('.lb-dialog,#lb-print').forEach(el=>el.remove());
  if(reader.open){crew.before(root);reader.close();}
  root.classList.remove('lb-full');
  root.innerHTML=card('Downloaded logbook','<form id="lb-unseal">'+input('passphrase','Offline passphrase','','password','required autocomplete="off"')+
    actions('<button class="prime">Unlock copy</button>','<a href="/booking-ops#logbook">Back to Pilot Ops</a>')+'</form><p role="status" hidden></p>');
}
function transfer(){
  const keys=['',...Object.keys(flat),'flightId','legacyId','docId'];
  let output=card('Import records','<form id="lb-load">'+input('file','CSV, Excel (.xlsx) or JSON','','file','accept=".json,.csv,.xlsx" required')+'<button class="prime">Read file</button></form>'+
    note('First sheet, header row. Times as H:MM or whole minutes; dates YYYY-MM-DD or DD/MM/YYYY. Give every row a pilot and original paper number or spread + row. Draft and void records are excluded. Review provisional sources before confirmation.'));
  if(fileData){
    output+=card(fileLabel,'<form id="lb-mapfields"><details><summary>Match source columns</summary>'+grid(...Object.keys(mapping).map((k,i)=>select('c'+i,k,mapping[k],keys)))+'<button>Update preview</button></details></form>');
    output+='<form id="lb-import">'+card('Review before confirming',note((fileData.qualifications?.length||0)+' qualification records · '+(fileData.baseline?'includes reconciliation targets':'no targets')+' · '+state.name)+docs('','Link a source to selected rows')+
    preview.map((v,i)=>'<details><summary>'+e((i+1)+' · '+(v.raw.date||'No date')+' · '+(v.raw.from||'')+' → '+(v.raw.to||'')+' · '+(v.issue||hh(v.f.total)))+'</summary><pre>'+e(JSON.stringify(v.raw,null,2))+'</pre>'+button('Review / correct','correct:'+i)+'</details><label><input type="checkbox" name="i'+i+'" '+(v.issue?'disabled':v.excluded?'':'checked')+'> Include row '+(i+1)+'</label>').join('')+
    (fileData.qualifications?.length?'<details><summary>Review qualifications</summary><pre>'+e(JSON.stringify(fileData.qualifications,null,2))+'</pre></details>':'')+
    '<label><input type="checkbox" required> I reviewed these rows and their evidence for my own logbook.</label>'+actions('<button class="prime">Confirm batch</button>',button('Discard preview','discard')))+'</form>';
  }
  return protection()+output+filters()+card('Export · filtered entries',actions(...['CSV','XLSX','All spreads','EASA report','FAA report','Yearly','Currency','Qualifications'].map(k=>button(k,'export:'+k)))+
    note('All spreads always prints the complete book. Currency uses the assessment date and full history. Use Print → Save as PDF.')+
    '<form id="lb-selected">'+input('numbers','Paper numbers within filters (optional)','','text','placeholder="1, 4, 20-23"')+
    actions('<label><input type="checkbox" name="appendix"> Source and discrepancy appendix</label>','<button>Print selected flights</button>')+'</form>')+
    card('Private backup · all dates',actions(button('JSON backup','backup'),button('Vault & audit ZIP','vault'),button('Audit JSON','auditFile'))+note('Protect these unencrypted downloads. JSON restores confirmed records via import review. Original documents and audit trail are exported separately.'))+
    card('Import history',state.batches.map(b=>'<p class="lb-line">'+e(b.created.slice(0,10)+' · '+b.label)+(b.rolled_back?' · Rolled back':button('Roll back','rollback:'+b.id))+'</p>').join(''));
}
function validatePreview(){
  const seen=state.flights.slice();
  for(const item of preview){
    item.issue='';
    try{
      const f=normalize(item.raw);
      if(f.docId&&!state.documents.some(d=>d.id===f.docId))throw Error('Missing source file · upload the original in Documents, then reopen the backup');
      if(!f.number)throw Error('Missing paper position');
      if(f.pilot.toLowerCase()!==state.name.toLowerCase())throw Error('Missing or different pilot');
      if(item.raw.status&&item.raw.status!=='Confirmed')throw Error('Not confirmed');
      for(const row of seen){const reason=conflict(f,row);if(reason)throw Error(reason+' #'+row.number);}
      seen.push(f);item.f=f;
    }catch(err){item.issue=err.message;}
  }
}
const destinations={
  overview:['Overview','M3 3h7v8H3z M14 3h7v5h-7z M3 15h7v6H3z M14 12h7v9h-7z'],
  book:['Logbook','M12 6Q8 3 2 5v15q6-2 10 1 4-3 10-1V5q-6-2-10 1v15'],
  history:['History','M3 11a9 9 0 1 1 2 7 M3 5v6h6 M12 7v5l4 2'],
  stats:['Statistics','M4 20v-6h3v6z M11 20V4h3v16z M18 20V9h3v11z'],
  currency:['Currency','M21 12a9 9 0 1 1-9-9q2 0 4 1 M8 11l4 4 9-10']
};
function navigation(){
  const icon=d=>'<svg width="20" height="20" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><path d="'+d+'"/></svg>';
  const items=Object.entries(destinations).map(([k,[label,d]])=>'<button type="button" data-cmd="go:'+k+'"'+
    (view===k?' aria-current="page"':'')+'>'+icon(d)+'<span>'+label+'</span></button>').join('');
  const choices=Object.entries(tabs).filter(([k])=>!field||!['transfer','crew'].includes(k));
  return '<nav aria-label="Logbook sections" class="lb-nav">'+items+
    '<label class="lb-more'+(Object.hasOwn(destinations,view)?'':' selected')+'">'+icon('M5 12h.1 M12 12h.1 M19 12h.1')+
    '<span>More</span><select name="lbNavigate" data-native-select aria-label="All logbook sections">'+
    choices.map(([k,label])=>'<option value="'+k+'" '+(view===k?'selected':'')+'>'+e(label)+'</option>').join('')+'</select></label></nav>';
}
function render(){
  geo?.remove();geo=null;drills=[];
  if(full&&view==='book'&&!reader.open){reader.append(root);reader.showModal();}
  if((!full||view!=='book')&&reader.open){full=false;crew.before(root);reader.close();}
  root.classList.toggle('lb-full',full&&view==='book');
  crew.hidden=view!=='crew';
  let html='';
  if(state){
    const screens={overview,book,add:editor,history:()=>filters()+history(rows()),currency:currencyView,stats:analytics,licences:()=>qualifications(false),endorsements:()=>qualifications(true),
      aircraft:()=>filters()+bars('Flight hours by registration',groups(manned(rows()),f=>f.registration+' · '+f.model)),
      documents,career,transfer,audit,crew:()=>card('Copy crew record to personal draft',actions(...logbookEntries.filter(f=>f.status!=='VOID').map(f=>button(f.date+' · '+f.departure+' → '+f.destination,'legacy:'+f.id)))+note('Crew records below remain separate. No automatic credit.'))};
    html=screens[view]();
  }else if(view!=='crew')html=card('Pilot logbook',note(error||'Opening private record…')+button('Retry','reload'));
  root.innerHTML='<header class="lb-head"><div><small>PILOT LOGBOOK'+(state?.local?' · LOCAL':'')+'</small><h2>'+e(view==='add'&&flight.id?'Flight #'+flight.number:tabs[view])+'</h2></div>'+
    (state?navigation():'')+
    actions(view==='add'&&returnTo?button('‹ '+tabs[returnTo.view],'back'):'',
      field?button('Lock copy','lockCopy'):'',state&&view!=='add'?button('+ Flight','go:add','prime'):'' )+'</header>'+
    (field?fieldBar():'')+(!state&&!field?button('Crew records','go:crew'):'')+
    '<p role="status" hidden></p>'+html;
  timeline();
  if(field)restrictCopy();else mapView();
}
function navigate(next){
  if(field&&['crew','transfer'].includes(next))return;
  if(next==='add'&&view!=='add')returnTo={view,scroll:document.querySelector('.efb-content').scrollTop};
  if(next!=='add')returnTo=null;
  if(next!=='transfer')restore=null;
  view=next;selection=null;
  if(next==='add')flight={pilot:state.name,date:today(),depZone:'UTC',arrZone:'UTC'};
  if(next==='licences'||next==='endorsements')editQ={};
  if(next==='crew')loadCrewLogbook().then(()=>{if(view==='crew'&&state)render();}).catch(()=>{});
  render();document.querySelector('.efb-content').scrollTo(0,0);
}
function showDrill(list){
  selection=list;
  modal('Supporting records',history(list));
  const d=document.querySelector('.lb-dialog:last-of-type');
  d?.addEventListener('click',ev=>{
    const cmd=ev.target.closest('[data-cmd]')?.dataset.cmd;
    if(cmd){d.close();run(()=>act(cmd));}
  });
}
function applyMapping(){
  preview=mapTransfer(originals,mapping).map((raw,i)=>({raw:{...raw,status:originals[i].status}}));
  validatePreview();render();
}
function exportReport(name){
  const list=rows(),d=today();
  if(['CSV','XLSX'].includes(name))return sheet(list,name.toLowerCase(),d);
  const title=name+' · '+state.name+(['All spreads','Qualifications','Currency'].includes(name)?'':' · '+(query.start||'Beginning')+' — '+(query.end||'Latest'));
  let content='';
  if(name==='All spreads')content=Array.from({length:limits()},(_,i)=>spread(state.flights,i+1,state.name)).join('');
  else if(name==='Qualifications')content=state.qualifications.map(q=>card(q.title,note([q.type,q.status,q.issue,q.expiry,q.authority,q.notes].filter(Boolean).join(' · ')))).join('');
  else if(name==='Currency')content=recency();
  else if(name==='Yearly')content=groups(manned(list),f=>f.date.slice(0,4)).map(([k,a])=>card(k,metrics(a))).join('');
  else content=metrics(list)+note(name==='FAA report'?'FAA credit not inferred. Confirm §61.51 basis, XC, sole manipulation and endorsements.':'FCL.050 working summary. Check original evidence and sign-off.')+history(manned(list));
  printHTML(title,content,d);
}
async function run(fn){
  if(pending)return;
  pending=true;root.setAttribute('aria-busy','true');
  try{message('');await fn();}catch(err){message(err.message);}finally{pending=false;root.removeAttribute('aria-busy');}
}
async function act(cmd){
  const [action,id]=cmd.split(':');
  switch(action){
    case 'attest':
    case 'link':{
      const target=cmd.split(':')[2];
      const attest=action==='attest';
      const d=modal(attest?'Pilot review':'Attach original evidence','<form class="lb-card">'+
        (attest?note('I reviewed this specific saved record as its pilot. This is not an instructor or examiner signature. Unsaved edits are excluded.')+input('code','Your pilot code','','password','required autocomplete="off"'):docs(''))+
        '<button type="submit">'+(attest?'Confirm review':'Link document')+'</button><p role="status"></p></form>');
      d.querySelector('form').onsubmit=async ev=>{
        ev.preventDefault();const form=ev.target;
        const values=formData(form);form.reset();form.querySelector('button').disabled=true;
        try{await write('/'+action,{kind:id,target,...values});d.close();}
        catch(err){form.querySelector('p[role]').textContent=err.message;form.querySelector('button').disabled=false;}
      };
      return;
    }
    case 'lockCopy':return lockCopy();
    case 'sync':return syncCopy();
    case 'queueFile':
      if(confirm('Download an unencrypted copy of pending drafts for manual review?'))download('Unsent-drafts.json',JSON.stringify(cache.pending()),'application/json');
      return;
    case 'rebase':{
      const latest=await request();
      if(latest.owner!==state.owner)throw Error('Sign in with the downloaded pilot profile.');
      if(confirm('Refresh from server revision '+latest.revision+' and retry non-conflicting drafts? Changed drafts will be blocked.')){
        await cache.rebase(latest);state=cache.display();render();await syncCopy();
      }
      return;
    }
    case 'restore':{
      if(!restore||restore.owner!==state.owner)throw Error('Preview the backup for this account first.');
      const personalAccount=root.querySelector('#lb-personal')?.checked===true;
      if(!state.local&&!personalAccount)throw Error('Confirm that this is your own private pilot account.');
      if(!confirm('Restore the reviewed archive to '+(state.local?'this local ledger':state.account+' online')+'?'))return;
      message('Checking and restoring records…');
      await write('/recovery/restore',{...restore,personalAccount},'overview');
      restore=null;page=limits();return;
    }
    case 'cancelRestore':restore=null;break;
    case 'go':return navigate(id);
    case 'back':{
      if(!returnTo)return;
      const {view:target,scroll}=returnTo;
      navigate(target);
      document.querySelector('.efb-content').scrollTo(0,scroll);
      return;
    }
    case 'reload':await reload();break;
    case 'edit':navigate('add');flight=findFlight(id);break;
    case 'new':navigate('add');flight.number=+id;break;
    case 'drill':return showDrill(drills[id]);
    case 'prev':page=Math.max(1,page-1);break;
    case 'next':page=Math.min(limits(),page+1);break;
    case 'side':side=id;zoom=100;break;
    case 'minus':zoom=Math.max(40,zoom-10);break;
    case 'plus':zoom=Math.min(170,zoom+10);break;
    case 'resetZoom':zoom=100;break;
    case 'fit':{
      const sheet=root.querySelector('.lb-spread'),box=sheet.parentElement;
      const sizes=Array.from(sheet.querySelectorAll('.lb-sheet'),t=>parseFloat(t.style.getPropertyValue('--sheet-width')));
      const width=sizes.reduce((a,b)=>a+b,28)+(sizes.length-1)*16;
      zoom=Math.max(35,Math.min(120,Math.floor(100*box.clientWidth/width)));break;
    }
    case 'review':review=!review;break;
    case 'paper':paper=!paper;break;
    case 'full':full=!full;break;
    case 'print':return printHTML('Spread '+page,spread(state.flights,page,state.name),today());
    case 'taxi':root.querySelector('[name=ground]').value=id==='Unknown'?'':id;return timeline();
    case 'useBlock':
    case 'useAir':{
      const form=root.querySelector('#lb-flight'),f=formData(form);
      const ground=parseNumber(f.ground,'ground'),c=clocks({...f,ground});
      const air=parseNumber(f.air,'air')??c.air;
      const value=action==='useBlock'?c.block:ground!=null&&air!=null?air+ground:null;
      if(value==null)throw Error('Provide verified OUT and IN or airborne and known ground duration first.');
      if(!f.total||confirm('Replace qualifying time with '+hh(value)+'?'))form.elements.total.value=hh(value);
      return;
    }
    case 'solar':{
      const data=await request('/estimate',{record:{...flight,...formData(root.querySelector('#lb-flight'))}});
      root.querySelector('#lb-solar').innerHTML=showSolar(data.solar);return;
    }
    case 'clear':query={};monthOffset=0;break;
    case 'report':report=id;break;
    case 'measure':measure=id;break;
    case 'months':monthOffset+=id==='older'?6:-6;break;
    case 'qual':editQ=state.qualifications.find(q=>q.id===id);document.querySelector('.efb-content').scrollTo(0,0);break;
    case 'newQ':editQ={};break;
    case 'doc':{
      const d=state.documents.find(d=>d.id===id);
      const url=field?URL.createObjectURL(new Blob([cache.document(d.id)],{type:d.mime})):api+'/documents/'+d.id;
      const dialog=modal(d.name,d.mime==='application/pdf'?'<iframe title="Private document" src="'+e(url)+'"></iframe>':'<img alt="Private evidence" src="'+e(url)+'">');
      if(field)dialog.addEventListener('close',()=>URL.revokeObjectURL(url),{once:true});
      return;
    }
    case 'revisions':return modal('Source and revision history','<pre>'+e(JSON.stringify((field?cache.audit():await request('/audit')).filter(a=>a.entity===id),null,2))+'</pre>');
    case 'void':{const reason=prompt('Reason for voiding this entry?');if(reason)return write('/void',{id,reason},'history');return;}
    case 'rollback':if(confirm('Void unrevised flights and archive unmodified qualifications in this import? Original evidence and audit remain.'))return write('/rollback',{id});return;
    case 'discard':fileData=null;preview=null;break;
    case 'correct':{
      const raw=preview[id].raw;
      navigate('add');flight={...raw,importIndex:+id};
      for(const k of durationKeys)if(raw[k]!=null&&raw[k]!==''){
        try{flight[k]=parseNumber(raw[k],k);}catch{flight[k]=null;}
      }
      break;
    }
    case 'auditFile':return download('Audit-'+today()+'.json',JSON.stringify(await request('/audit'),null,2),'application/json');
    case 'backup':return download('Private-'+today()+'.json',JSON.stringify({...state,created:dbDate(),version:1},null,2),'application/json');
    case 'vault':return vaultArchive(state.documents,api,await request('/audit'));
    case 'export':return exportReport(id);
    case 'legacy':{
      const r=logbookEntries.find(f=>f.id===id);
      navigate('add');flight={...flight,legacyId:id,flightId:r.flightId||'',date:r.date,from:r.departure,to:r.destination,registration:r.aircraftRegistration,model:r.aircraftType,pic:r.picMinutes,sic:r.sicMinutes,dual:r.dualMinutes,night:r.nightMinutes,dayLD:r.landingsDay,nightLD:r.landingsNight,total:r.blockMinutes,remarks:r.remarks,source:'Crew entry '+id,role:r.role==='DUAL'?'Dual':r.role};
      for(const k of ['out','off','on','in'])flight[k]=r[k+'At']?.replace(/Z$/,'');
      break;
    }
    case 'prefill':{
      if(!selected?.id)throw Error('Select the completed flight in Flights first.');
      const p=selected.operationalFlightPlan||{};
      if(!p.actualInIso&&!p.actualOnIso)throw Error('No recorded ON or IN timestamp. Record movements in Flights first.');
      flight={pilot:state.name,flightId:selected.id,from:p.departure||selected.dep,to:p.destination||selected.arr,
        registration:p.aircraftRegistration,model:p.aircraftModel||p.aircraftCode,depZone:'UTC',arrZone:'UTC',picName:p.commanderName,
        date:(p.actualOutIso||p.actualOffIso||p.actualOnIso||p.actualInIso).slice(0,10),
        source:'EFB '+selected.id+' · OFP '+(p.flightReference||'')+' · planned route '+[p.departure,p.route,p.destination].filter(Boolean).join(' ')+' · verify endpoints',
        remarks:[p.weatherSummary,p.weatherRemarks].filter(x=>typeof x==='string').join(' ')};
      for(const k of ['Out','Off','On','In'])flight[k.toLowerCase()]=p['actual'+k+'Iso']?.replace(/Z$/,'');
      const c=clocks(flight);flight.air=c.air;
      if(selected.trackCount===1){
        const r=await fetch('/api/booking-ops/imports/files/'+encodeURIComponent(selected.id));
        if(r.ok){const track=(await r.json()).imports.find(r=>r.kind==='track');if(track){flight.distance=track.summary?.distanceNm;flight.source+=' · GPS '+track.id;}}
      }
      break;
    }
  }
  render();
}
async function submit(form,submitter){
  const data=formData(form);
  switch(form.id){
    case 'lb-selected':{
      const ranges=data.numbers.split(',').map(s=>s.trim()).filter(Boolean).map(s=>{
        if(!/^\d{1,6}(-\d{1,6})?$/.test(s))throw Error('Use numbers and ranges such as 1, 4, 20-23.');
        const [from,to=from]=s.split('-').map(Number);
        if(!from||to<from)throw Error('Check the paper number range.');
        return [from,to];
      });
      const list=active(rows()).filter(f=>f.kind!=='Drone'&&(!ranges.length||ranges.some(([a,b])=>f.number>=a&&f.number<=b)));
      if(!list.length)throw Error('No matching confirmed records.');
      const pages=[...new Set(list.map(f=>f.spread))].sort((a,b)=>a-b);
      let output=pages.map(n=>spread(list,n,state.name+' · SELECTED ONLY')).join('');
      if(data.appendix)output+='<section style="break-before:page"><h2>Sources & open discrepancies</h2>'+list.map(f=>
        card('Flight '+f.number+' · '+f.date,note([f.source,f.reason,f.nightReason].filter(Boolean).join(' · ')))).join('')+'</section>';
      return printHTML('Selected records · totals within selection only',output,today());
    }
    case 'lb-unseal':{
      form.reset();
      const unlocked=await unlockCopy(data.passphrase);
      if(!form.isConnected||document.hidden)return;
      cache=unlocked;state=cache.display();readPreferences();view='overview';page=limits();fieldMessage='';render();return syncCopy();
    }
    case 'lb-secure':{
      if(data.passphrase!==data.repeat)throw Error('Passphrases differ.');
      form.reset();message('Checking all records and evidence…');
      const snapshot=await verifySnapshot(await request('/archive'));
      if(snapshot.profile.revision!==state.revision||snapshot.profile.name!==state.name)throw Error('Reload the current pilot profile.');
      if(submitter?.value==='device'){
        if(!navigator.serviceWorker?.controller)throw Error('App shell not installed. Reload once after installation.');
        await provision(state,snapshot,data.passphrase);
        message('Encrypted device copy saved. Open it now to check your passphrase.');
      }else{
        download('Pilot-ledger-'+today()+'.nga',await createArchive(snapshot,data.passphrase),'application/octet-stream');
        message('Download requested. Save independently and verify in a fresh local ledger.');
      }
      return;
    }
    case 'lb-recover':{
      restore=null;form.reset();
      const owner=state.owner;
      if(!state.local&&data.file.size>8*1024*1024-256)throw Error('This archive exceeds the online restore limit. No data uploaded.');
      if(data.file.size>archiveLimit)throw Error('Maximum recovery file size is 60 MiB.');
      message('Checking your archive on this device…');
      const archive=await openArchive(new Uint8Array(await data.file.arrayBuffer()),data.passphrase);
      const fingerprint=await checksum(new TextEncoder().encode(JSON.stringify(archive.manifest)));
      if(!form.isConnected||owner!==state.owner)return;
      restore={archive,owner,confirm:fingerprint};break;
    }
    case 'lb-settings':return write('/settings',{name:data.name,notes:state.settings.notes||{},remind:[90,60,30,14,7].filter(n=>data['r'+n])});
    case 'lb-notes':return write('/settings',{name:state.name,remind:state.settings.remind||[90,60,30,14,7],notes:data});
    case 'lb-flight':{
      const record={...flight,...data};
      if(field){
        const local=cache;
        await local.save(record);
        if(cache!==local)return;
        fieldMessage='Saved to device only.';state=local.display();query={};navigate('history');return syncCopy();
      }
      if(flight.importIndex!=null){
        if(!data.reason.trim())throw Error('Document the correction and evidence in Sources & sign-off.');
        preview[flight.importIndex].raw=record;validatePreview();return navigate('transfer');
      }
      const confirmEntry=submitter?.value==='confirm';
      if(!flight.id&&(flight.flightId||flight.legacyId)&&confirmEntry)throw Error('Save the linked draft first, then review and confirm.');
      if(confirmEntry&&!confirm('I have reviewed the recorded values and estimates. Add to working totals?'))return;
      const saved=await write('/flight',{record,confirm:confirmEntry},'history');
      page=saved.spread;query={};render();return;
    }
    case 'lb-currency':{
      const nextFAA=!!data.includeFAA;
      assessment=data.date;
      options={...options,...data,dayOnly:data.operation==='Day',tailwheel:includeFAA?!!data.tailwheel:options.tailwheel};
      includeFAA=nextFAA;
      try{localStorage.setItem('nga-lb-faa:'+state.owner,includeFAA?'yes':'no');}catch{}
      if(!field)home();
      break;
    }
    case 'lb-qualification':await write('/qualification',{record:{...editQ,...data}});editQ={};break;
    case 'lb-filter':setDates(data);delete data.period;if(data.end&&data.start>data.end)throw Error('Check filter dates.');query=data;monthOffset=0;break;
    case 'lb-search':docSearch=data.search;break;
    case 'lb-upload':{
      const {file,docId,...metadata}=data;
      if(!file.size||file.size>2097152)throw Error('Choose a file up to 2 MiB.');
      const base64=await new Promise((ok,no)=>{const reader=new FileReader();reader.onload=()=>ok(reader.result.split(',')[1]);reader.onerror=no;reader.readAsDataURL(file);});
      return write('/documents',{base64,previous:docId,metadata,name:file.name,mime:file.type});
    }
    case 'lb-load':{
      if(/logbook[_ -]transfer.*\.xlsx/i.test(data.file.name))throw Error('Outdated provisional workbook. Use the corrected transcription.');
      const file=await readTransfer(data.file);
      if(!Array.isArray(file.flights)||file.flights.length>500||file.flights.some(r=>!r||typeof r!=='object'))throw Error('Expected up to 500 flight objects.');
      if(file.name&&file.version&&file.name.toLowerCase()!==state.name.toLowerCase())throw Error('Backup belongs to a different pilot. Check your profile name.');
      if(file.qualifications&&!Array.isArray(file.qualifications))throw Error('Invalid qualification list.');
      // UUIDs change on vault recovery. Reconnect only byte-for-byte identical
      // files in this pilot’s own vault; a filename is not proof of identity.
      if(Array.isArray(file.documents)){
        for(const row of [...file.flights,...file.qualifications||[]]){
          if(!row.docId)continue;
          const source=file.documents.find(d=>d.id===row.docId);
          const restored=state.documents.find(d=>d.digest===source?.digest);
          if(!restored)throw Error('Upload the original '+(source?.name||'source document')+' to Documents before reopening this backup.');
          row.docId=restored.id;
        }
      }
      fileData=file;fileLabel=data.file.name;originals=file.flights;
      const keys=unique(originals.flatMap(r=>Object.keys(r)));
      if(keys.length>200)throw Error('Too many columns.');
      mapping=Object.fromEntries(keys.map(k=>[k,[...Object.keys(flat),'docId','flightId','legacyId'].find(v=>v.toLowerCase()===k.toLowerCase())||'']));
      return applyMapping();
    }
    case 'lb-mapfields':Object.keys(mapping).forEach((k,i)=>mapping[k]=data['c'+i]);return applyMapping();
    case 'lb-import':{
      const flights=[],sources=[];
      preview.forEach((v,i)=>{if(data['i'+i]&&!v.issue){flights.push({...v.raw,docId:data.docId||v.raw.docId});sources.push(originals[i]);}});
      if(!flights.length&&preview.length)throw Error('No valid rows selected. Resolve conflicts first.');
      if(!confirm('Confirm '+flights.length+' rows and '+(fileData.qualifications?.length||0)+' qualification records?'))return;
      await write('/import',{flights,originals:sources,label:fileLabel,baseline:fileData.baseline,qualifications:fileData.qualifications},'overview');
      fileData=null;preview=null;page=limits();break;
    }
  }
  render();
}
root.addEventListener('click',ev=>{
  const cmd=ev.target.closest('[data-cmd]')?.dataset.cmd;
  if(cmd)run(()=>act(cmd));
});
root.addEventListener('keydown',ev=>{
  if(ev.key==='Enter'&&ev.target.matches('tr[data-cmd]'))ev.target.click();
  if(ev.key==='Escape'&&full){ev.preventDefault();full=false;render();}
});
root.addEventListener('submit',ev=>{ev.preventDefault();run(()=>submit(ev.target,ev.submitter));});
root.addEventListener('input',ev=>{if(ev.target.closest('#lb-flight'))timeline();});
root.addEventListener('change',ev=>{
  const {name,value}=ev.target;
  if(name==='includeFAA')return ev.target.form.requestSubmit();
  if(name==='lbPeriod'){
    const details=root.querySelector('.lb-filter-line');
    if(value==='Custom'){details.open=true;details.querySelector('[name=start]').focus();return;}
    const window={period:value};setDates(window);
    query={...query,start:window.start,end:window.end};monthOffset=0;render();
  }
  if(ev.target.closest('#lb-import')&&/^i\d+$/.test(name))preview[Number(name.slice(1))].excluded=!ev.target.checked;
  if(name==='lbNavigate')navigate(value);
  if(name==='lbPage'){page=Number(value);render();}
  if(ev.target.closest('#lb-filter')&&['start','end'].includes(name))ev.target.form.elements.period.value='Custom';
  if(ev.target.closest('#lb-flight')){
    timeline();
    if(['out','off','on','in','depZone','arrZone','from','to'].includes(name))root.querySelector('#lb-solar').textContent='Clocks or route changed. Recalculate twilight.';
    if(name==='registration'){
      const prev=state.flights.find(f=>f.registration===value);
      if(prev)for(const k of ['model','className','faaClass','category','engine','tailwheel','typeRating'])ev.target.form.elements[k].value=prev[k];
    }
  }
});
async function open(){
  try{await reload();}catch(err){state=null;error=err.message;}
  render();
}
window.addEventListener('nga-pilot-unlocked',async()=>{
  if(!state)return open();
  try{const data=await request();if(data.owner!==state.owner||data.name!==state.name){restore=null;state=null;location.reload();}}catch{restore=null;state=null;root.replaceChildren();document.getElementById('lbHome').hidden=true;}
});
// A cold launch can first invalidate an old session while the foreground lock is shown.
if(field){
  lockCopy();
  window.addEventListener('online',syncCopy);
  window.addEventListener('offline',()=>{if(cache)root.querySelector('#lb-state').textContent=syncLabel();});
  document.addEventListener('visibilitychange',()=>{
    if(document.hidden){hiddenAt=Date.now();document.documentElement.classList.add('lb-away');}
    else {
      if(!hiddenAt||Date.now()<hiddenAt||Date.now()-hiddenAt>=3600000)lockCopy();
      document.documentElement.classList.remove('lb-away');hiddenAt=null;
      if(cache)syncCopy();
    }
  });
  window.addEventListener('pagehide',lockCopy);
}
else if(window.NGAPilotLock?.locked)window.NGAPilotLock.ready.then(()=>{if(!state&&!root.childElementCount)open();});
else open();

// Shared by the editor and server. Empty inputs stay null; all time credits are integer minutes.
export const durationKeys='total air pic dual solo sic instructor night ifr actual hood refresher'.split(' ');
export const countKeys='dayTO nightTO dayLD nightLD dayFull nightFull touch approaches nightApproaches instrumentApproaches passengers faaNightTO faaNightFull'.split(' ');
export const fields={
  'Record & aircraft':{pilot:'Pilot',date:'Flight date',number:'Paper flight #',spread:'Spread',row:'Row (1–18)',kind:['Flight','Simulator','Drone'],registration:'Registration / device',model:'Make, model, variant',category:['Aeroplane','Helicopter','Other'],engine:['SE','ME','MP'],className:'EASA class / type',faaClass:'FAA category / class',typeRating:'Required type code',tailwheel:['Unknown','Yes','No'],phase:['Unknown','Student','Skill test','Post-licence'],role:['PIC','Dual','SIC','Instructor','Other'],picName:'PIC name',instructorName:'Instructor / reference',purpose:'Purpose'},
  'Route & clocks':{from:'Departure',to:'Destination',stops:'Landing points in order (space separated)',touchPoints:'Touch-and-go locations',route:'Recorded route',distance:'Recorded distance · NM',xc:['Unknown','Local','General XC'],faaXC:['Unknown','IR','Commercial','Both','No'],depZone:'Departure zone · IANA',arrZone:'Arrival zone · IANA',out:'OUT · local',off:'OFF · local',on:'ON · local',in:'IN · local',ground:'Ground minutes',allocation:['Unknown','Before','After','Split'],air:'Airborne',total:'Qualifying / device'},
  'Pilot time & conditions':{pic:'PIC',dual:'Dual',solo:'Solo',sic:'Co-pilot',instructor:'Instructor',night:'Night',ifr:'Operational IFR',actual:'Actual instrument',hood:'Simulated instrument',refresher:'SEP refresher · FI/CRI',nightReason:'Night correction reason'},
  'Events & recency evidence':{dayTO:'Day takeoffs',nightTO:'Night takeoffs',dayLD:'Day landings',nightLD:'Night landings',dayFull:'Day full stops',nightFull:'Night full stops',touch:'Touch-and-go',approaches:'All approaches',nightApproaches:'Night approaches',instrumentApproaches:'Instrument approaches',approachTypes:'Approach types & locations',safetyPilot:'Safety pilot',holding:['Unknown','Yes','No'],tracking:['Unknown','Yes','No'],pf:['Unknown','Yes','No'],sole:['Unknown','Yes','No'],faaAccepted:['Unknown','Yes','No'],faaNightTO:'FAA window takeoffs',faaNightFull:'FAA window full stops',simCredit:['None','EASA FFS','FAA Part 142 FFS','FAA instrument device'],passengers:'Passengers'},
  'Sources & sign-off':{evidence:['Provisional','Estimated','Reviewed','Verified','Instructor confirmed'],source:'Evidence / reference',remarks:'Remarks',endorsement:'Endorsements',reason:'Correction / discrepancy note'}
};
export const labels={pf:'Pilot flying',sole:'Sole manipulator',faaAccepted:'FAA credit documented',simCredit:'Approved credit · evidence required',holding:'Holding tasks',tracking:'Intercept & track',faaXC:'FAA XC evidence',phase:'Licence period',kind:'Record type',tailwheel:'Tailwheel',className:'EASA class',engine:'Operation',xc:'Route type',allocation:'Taxi allocation',role:'Pilot function'};
// A blank form is not evidence of PIC or a particular aircraft category.
for(const key of ['category','engine','role'])fields['Record & aircraft'][key].unshift('Unknown');
Object.assign(labels,{category:'Category',engine:'Single / multi-pilot'});
export const flat=Object.assign({},...Object.values(fields));
export const day=d=>new Date(d).toISOString().slice(0,10);
export const today=()=>day(Date.now());
export const validDate=d=>/^\d{4}-\d\d-\d\d$/.test(d)&&Number.isFinite(Date.parse(d))&&day(d)===d;
export const addDays=(d,n)=>day(Date.parse(d)+86400000*n);
export const month=(d,n=0,end=false)=>day(Date.UTC(+d.slice(0,4),+d.slice(5,7)-1+n+(end?1:0),end?0:1));
const priorDate=(d,n)=>addDays(month(d,-n),Math.min(Number(d.slice(-2)),Number(month(d,-n,true).slice(-2)))-1);
export const hh=m=>m==null?'—':(m<0?'−':'')+String(Math.floor(Math.abs(m)/60)).padStart(2,'0')+':'+String(Math.abs(m)%60).padStart(2,'0');
export const verified=f=>['Verified','Instructor confirmed'].includes(f.evidence)&&!!f.source;
export const minutes=(a,b)=>a&&b?Math.round((Date.parse(b)-Date.parse(a))/60000):null;
export function parseNumber(v,key){
  if(v==null||String(v).trim()==='')return null;
  let s=String(v).trim();
  if(durationKeys.includes(key)&&/^\d+:[0-5]\d$/.test(s))return Number(s.split(':')[0])*60+Number(s.slice(-2));
  if(!/^\d+$/.test(s)&&!(key==='distance'&&/^\d+\.\d+$/.test(s)))throw Error(key+': use positive minutes or H:MM for time and whole numbers for counts.');
  return Number(s);
}
export function localUtc(value,zone){
  if(!value)return null;
  if(!/^\d{4}-\d\d-\d\dT([01]\d|2[0-3]):[0-5]\d(:[0-5]\d(\.\d{1,3})?)?Z?$/.test(value)||!validDate(value.slice(0,10)))throw Error('Invalid local date or clock: '+value);
  const t=Date.parse(value.replace(/Z$/,'')+'Z');
  if(value.endsWith('Z')||zone==='UTC')return new Date(t).toISOString();
  if(!zone)throw Error('Provide both IANA time zones or use UTC.');
  const fmt=new Intl.DateTimeFormat('sv-SE',{timeZone:zone,year:'numeric',month:'2-digit',day:'2-digit',hour:'2-digit',minute:'2-digit',hourCycle:'h23'});
  const render=t=>fmt.format(t).replace(' ','T');
  const offsets=new Set([-1,0,1].map(delta=>{const x=t+delta*86400000;return Date.parse(render(x)+'Z')-Math.floor(x/60000)*60000;}));
  const candidates=[...offsets].map(o=>t-o).filter(x=>render(x)===value.slice(0,16));
  if(candidates.length!==1)throw Error('Ambiguous or skipped DST time: use the verified UTC date and time.');
  return new Date(candidates[0]).toISOString();
}
export function taxi(ground,allocation){
  if(ground==null||!allocation||allocation==='Unknown')return [null,null];
  const before=allocation==='Before'?ground:allocation==='Split'?Math.floor(ground/2):0;
  return [before,ground-before];
}
export function clocks(f){
  const utc={};
  for(const key of ['out','off','on','in'])utc[key]=localUtc(f[key],['out','off'].includes(key)?f.depZone:f.arrZone);
  const times=Object.values(utc).filter(Boolean);
  if(times.some((t,i)=>i&&t<times[i-1]))throw Error('OUT → OFF → ON → IN must be ordered in UTC. Check dates across midnight.');
  const block=minutes(utc.out,utc.in),air=minutes(utc.off,utc.on);
  const [before,after]=taxi(f.ground,f.allocation);
  return {utc,block,air,before:minutes(utc.out,utc.off)??before,after:minutes(utc.on,utc.in)??after};
}
export function normalize(raw,confirmed=true){
  if(!raw||typeof raw!=='object')throw Error('Expected a flight record.');
  const f={};
  for(const [k,desc] of Object.entries(flat)){
    const v=raw[k];
    if([...durationKeys,...countKeys,'number','spread','row','ground','distance'].includes(k)){
      f[k]=parseNumber(v,k);
      if(f[k]>(k==='distance'?100000:k==='row'?18:k==='spread'?10000:k==='number'?180000:4320))throw Error('Out of range: '+k);
    }else if(Array.isArray(desc)){
      f[k]=v||desc[0];if(!desc.includes(f[k]))throw Error('Invalid '+k+': '+f[k]);
    }else{
      f[k]=String(v??'').trim();
      if(f[k].length>(['source','reason','remarks','endorsement','route'].includes(k)?3000:120))throw Error(k+' is too long.');
    }
  }
  for(const k of ['flightId','docId','legacyId'])f[k]=String(raw[k]||'').slice(0,100);
  f.provenance={};
  for(const [key,entry] of Object.entries(raw.provenance||{})){
    if(!Object.hasOwn(flat,key)||!['Estimated','Transcribed','Pilot correction','Documented','Unresolved'].includes(entry?.status)||
      !entry.source?.trim()||entry.source.length>500)throw Error('Provide a source and evidence status for '+key);
    f.provenance[key]={status:entry.status,source:entry.source.trim()};
  }
  for(const k of ['registration','from','to','stops','touchPoints','faaClass'])f[k]=f[k].toUpperCase();
  if(!validDate(f.date))throw Error('Enter a real calendar date.');
  if(f.number!=null){
    const spread=Math.ceil(f.number/18),row=(f.number-1)%18+1;
    if(!f.number||f.spread!=null&&f.spread!==spread||f.row!=null&&f.row!==row)throw Error('Paper number disagrees with spread or row.');
    Object.assign(f,{spread,row});
  }else if(f.spread!=null||f.row!=null){
    if(!f.spread||!f.row)throw Error('Include both spread and row.');
    f.number=(f.spread-1)*18+f.row;
  }
  // A working transcription may have an unreadable PIC. Never infer the
  // examiner's name or silently promote a missing identity to verified status.
  const missingPIC=!f.picName&&!(f.number&&f.source&&f.reason&&f.provenance.picName?.status==='Unresolved'&&!verified(f));
  if(confirmed&&(!f.registration||!f.model||!f.pilot||f.kind==='Flight'&&(!f.from||!f.to||missingPIC||[f.engine,f.category,f.role].includes('Unknown'))))throw Error('Pilot, aircraft, category, operation, role, registration, PIC and route required.');
  for(const key of ['writtenOut','writtenIn']){
    const value=raw[key];
    if(value!=null&&value!==''){
      if(!/^([01]\d|2[0-3]):[0-5]\d$/.test(value))throw Error('Check written clock.');
      f[key]=String(value);
    }
  }
  if(confirmed&&f.date>today())throw Error('Future flights must remain drafts.');
  const calc=clocks(f);
  f.utc=calc.utc; f.block=calc.block;f.taxiOut=calc.before;f.taxiIn=calc.after;
  if(f.allocation==='Unknown'&&raw.sourceTaxi!=null){
    const pair=raw.sourceTaxi;
    if(!Array.isArray(pair)||pair.length!==2||pair.some(v=>!Number.isInteger(v)||v<0)||pair[0]+pair[1]!==f.ground)throw Error('Check the recorded taxi split.');
    f.sourceTaxi=pair;f.taxiOut??=pair[0];f.taxiIn??=pair[1];
  }
  f.air??=calc.air;
  if(confirmed&&!f.total)throw Error('Enter qualifying time. Block time is not automatically credited.');
  if(f.total!=null)for(const k of durationKeys)if(k!=='air'&&f[k]>f.total)throw Error(k+' exceeds qualifying time.');
  if((f.actual||0)+(f.hood||0)>f.total&&f.total!=null)throw Error('Combined instrument time exceeds total.');
  for(const [a,b] of [['nightFull','nightLD'],['dayFull','dayLD'],['nightApproaches','approaches'],['instrumentApproaches','approaches'],['faaNightTO','nightTO'],['faaNightFull','nightFull'],['refresher','dual']]){
    if(f[a]>0&&(f[b]==null||f[a]>f[b]))throw Error(a+' needs a matching '+b+' count / duration.');
  }
  if(['Verified','Instructor confirmed'].includes(f.evidence)&&!f.source)throw Error('A source is required for verification.');
  const warnings=[];
  if(f.out&&f.out.slice(0,10)!==f.date&&calc.utc.out.slice(0,10)!==f.date)warnings.push('Flight date differs from both local and UTC departure');
  if(f.utc.out&&f.utc.in&&f.block>4320)throw Error('Block interval exceeds 72 hours.');
  if(f.air!=null&&f.total!=null&&f.air>f.total)warnings.push('Airborne time exceeds credit');
  if(f.utc.off&&f.utc.on&&f.utc.out&&f.utc.in&&f.ground!=null&&(f.ground!==calc.before+calc.after||taxi(f.ground,f.allocation)[0]!=null&&calc.before!==taxi(f.ground,f.allocation)[0]))warnings.push('Taxi allocation disagrees with clocks');
  const differ=(a,b)=>a!=null&&b!=null&&a!==b;
  if(differ(f.total,f.block)||differ(calc.air,f.air)||f.air!=null&&f.total!=null&&f.ground!=null&&f.air+f.ground!==f.total)warnings.push('Clock, ground or credited duration differs');
  if(f.kind==='Flight'&&[f.dayTO,f.nightTO,f.dayLD,f.nightLD].every(x=>x!=null)){
    if(f.dayTO+f.nightTO!==f.dayLD+f.nightLD)warnings.push('Unequal takeoff and landing totals');
    if(f.touch+f.dayFull+f.nightFull>f.dayLD+f.nightLD)throw Error('More landing classifications than landings.');
  }
  if(f.xc==='Local'&&f.from!==f.to)warnings.push('Local route has different endpoints');
  if(confirmed&&warnings.length&&!f.reason)throw Error(warnings.join('; ')+'. Explain in correction note.');
  f.warnings=warnings;
  return f;
}
export function conflict(a,b){
  if(a.id&&a.id===b.id)return '';
  if(a.number&&a.number===b.number)return 'Paper row occupied';
  if(a.flightId&&a.flightId===b.flightId||a.legacyId&&a.legacyId===b.legacyId)return 'Source already linked';
  if(a.registration!==b.registration)return '';
  const start=f=>f.utc?.out||f.utc?.off,end=f=>f.utc?.in||f.utc?.on;
  if(start(a)&&start(b)&&(start(a)===start(b)||start(a)<end(b)&&start(b)<end(a)))return 'Overlapping aircraft time';
  if(a.date===b.date&&a.from===b.from&&a.to===b.to&&start(a)===start(b)&&a.total===b.total)return 'Duplicate flight';
  return '';
}
export const airports=f=>[f.from,...(f.stops||'').split(/[\s,;]+/),f.to].filter(Boolean);
export const active=flights=>flights.filter(f=>f.status==='Confirmed');
export const manned=flights=>active(flights).filter(f=>f.kind==='Flight');
export function stats(flights){
  const list=manned(flights),s={flights:list.length},seen=new Set(),partial=[];
  function sum(k,v){if(v==null){partial.push(k);return;}seen.add(k);s[k]=(s[k]||0)+v;}
  for(const f of list){
    for(const k of [...durationKeys,...countKeys,'distance'])sum(k,f[k]);
    const xc=f.xc==='General XC',post=f.phase==='Post-licence',local=f.xc==='Local';
    for(const [k,v] of Object.entries({se:f.engine==='SE',me:f.engine==='ME',mp:f.engine==='MP',xc,local,
      international:new Set(f.places?.map(p=>p?.country).filter(Boolean)).size>1,
      faaXC:xc&&verified(f)&&f.faaAccepted==='Yes'&&f.farthest>50&&['Both','IR','Commercial'].includes(f.faaXC),
      in2026:f.date.startsWith('2026'),through2025:f.date<'2026'}))sum(k,v?f.total:0);
    for(const [k,v] of Object.entries({postPic:post,skillPic:f.phase==='Skill test',picXC:xc,postLocal:post&&local,postXC:post&&xc,xc2026:xc&&f.date.startsWith('2026')}))sum(k,v?f.pic:0);
    sum('soloLocal',local?f.solo:0);sum('soloXC',xc?f.solo:0);sum('dualXC',xc?f.dual:0);
    sum('day',f.night==null?null:f.total-f.night);
    for(const [k,r] of [['dualNight',f.dual],['soloNight',f.solo],['postNight',post?f.pic:0]])sum(k,r===f.total?f.night:r===0||f.night===0?0:null);
    sum('soloFull',f.solo===f.total?f.nightFull:f.solo===0||f.nightFull===0?0:null);
  }
  for(const k of [...durationKeys,...countKeys,'distance'])if(!seen.has(k)&&list.length)s[k]=null;
  for(const [k,a,b] of [['takeoffs','dayTO','nightTO'],['landings','dayLD','nightLD'],['full','dayFull','nightFull']]){
    s[k]=s[a]==null&&s[b]==null&&list.length?null:(s[a]||0)+(s[b]||0);
    if(partial.includes(a)||partial.includes(b))partial.push(k);
  }
  s.sim=active(flights).filter(f=>f.kind==='Simulator').reduce((n,f)=>n+f.total,0);
  s.drone=active(flights).filter(f=>f.kind==='Drone').reduce((n,f)=>n+f.total,0);
  return {...s,partial:[...new Set(partial)]};
}
export function pageTotals(rows,spread){
  const before=rows.filter(f=>f.spread<spread),here=rows.filter(f=>f.spread===spread);
  return [stats(here),stats(before),stats([...before,...here])];
}
export function filterFlights(list,filters={}){
  return list.filter(f=>Object.entries(filters).every(([k,v])=>!v||(
    k==='start'?f.date>=v:k==='end'?f.date<=v:k==='airport'?airports(f).includes(v.toUpperCase()):
    k==='country'?f.places?.some(p=>p?.country===v):k==='light'?f.night!=null&&(v==='Night'?f.night>0:f.total>f.night):
    k==='search'?[f.number,f.from,f.to,f.registration,f.model,f.remarks,f.purpose,f.route].join(' ').toLowerCase().includes(v.toLowerCase()):f[k]===v)));
}
export const ruleVersion='Private aeroplane · review 2026-12-13 · EU 1178/2011 consolidated 2026-02-22 / 14 CFR 61';
export const qualTypes=['Licence','SEP','Medical','Endorsement','Language','EASA IR','FAA certificate','FAA IR','FAA medical','Verification','Flight review','Review alternative','Complex','Part 107','Training','SEP check','Refresher exemption','IPC','Milestone'];
export const daysLeft=(until,d)=>until?Math.round((Date.parse(until)-Date.parse(d))/86400000):null;
export function currency(entries,quals,date,options={}){
  if(!validDate(date))throw Error('Choose a valid assessment date.');
  const className=options.className||'SEP Land',faaClass=options.faaClass||'ASEL',type=options.typeRating||'';
  const recent=active(entries).filter(f=>f.date<=date);
  const documents=quals.filter(q=>q.status==='Verified'&&q.docId&&q.issue&&q.issue<=date);
  const current=t=>documents.find(q=>q.type===t&&(!q.expiry||q.expiry>=date));
  const last=types=>documents.filter(q=>types.includes(q.type)).sort((a,b)=>b.issue.localeCompare(a.issue))[0];
  const review=last(['Flight review','Review alternative']),reviewEnd=review&&month(review.issue,24,true);
  const results=[];
  for(const faa of [false,true])for(const night of [false,true]){
    const target=faa||!night?3:1,details=[];
    let takeoffs=0,landings=0,creditedTO=0,creditedLD=0,approaches=0;
    for(const f of recent){
      const boundary=addDays(f.date,90);
      let reason='';
      if(date>=boundary)reason='Outside 90-day screen';
      else if(f.category!=='Aeroplane'||(faa?f.faaClass!==faaClass:f.className!==className)||(type||f.typeRating)&&(f.typeRating||'')!==type)reason='Class or type mismatch';
      else if(f.kind!=='Flight'&&!(f.kind==='Simulator'&&verified(f)&&f.docId&&f.simCredit===(faa?'FAA Part 142 FFS':'EASA FFS')))reason='No supported simulator evidence';
      else if(!faa&&f.engine==='MP')reason='Single-pilot screen only';
      else if(faa&&options.tailwheel&&f.tailwheel!=='Yes')reason='Tailwheel not evidenced';
      if(reason){details.push({f,reason});continue;}
      const full=faa&&(night||options.tailwheel);
      const to=night?(faa?f.faaNightTO??f.nightTO:f.nightTO):(f.dayTO||0)+(f.nightTO||0);
      const ld=night?(faa?f.faaNightFull??f.nightFull:f.nightLD):full?(f.dayFull||0)+(f.nightFull||0):(f.dayLD||0)+(f.nightLD||0);
      const ap=(night?f.nightApproaches:f.approaches)||0;
      if(!to&&!ld&&!ap){details.push({f,reason:'No matching events recorded'});continue;}
      takeoffs+=to||0;landings+=ld||0;
      const issues=[];
      if(!verified(f))issues.push(f.evidence||'Verify source');
      if(faa){
        if(f.sole!=='Yes')issues.push('Sole manipulation');
        if(f.faaAccepted!=='Yes')issues.push('FAA acceptance');
        if(night&&(f.faaNightTO==null||f.faaNightFull==null))issues.push('Confirm one-hour solar window');
      }else{
        if(f.pf!=='Yes')issues.push('Pilot flying');
        if(!ap)issues.push('No approaches documented');
      }
      if(!issues.length){creditedTO+=to||0;creditedLD+=ld||0;approaches+=ap;}
      details.push({f,boundary,to:to||0,ld:ld||0,reason:issues.join(' · ')});
    }
    const recorded=Math.min(takeoffs,landings),supported=Math.min(creditedTO,creditedLD,faa?Infinity:approaches);
    const ir=!faa&&night&&!!current('EASA IR')?.expiry;
    const boundaries=[...new Set(details.map(x=>x.boundary).filter(Boolean))].sort();
    const expiry=recorded>=target?boundaries.find(b=>{
      const later=details.filter(x=>x.boundary>b&&(supported<target||!x.reason));
      return Math.min(...['to','ld',...(!faa&&supported>=target?['ap']:[])].map(k=>later.reduce((s,x)=>s+(k==='ap'?(night?x.f.nightApproaches:x.f.approaches):x[k]),0)))<target;
    }):null;
    const pending=faa?[
      !current('FAA certificate')&&'Certificate',
      (!reviewEnd||reviewEnd<date)&&'Review or alternative',
      !current('FAA medical')?.expiry&&'Medical basis'
    ]:[
      !current('Licence')&&'Licence',
      !current('Medical')?.expiry&&'Medical',
      (className!=='SEP Land'||!current('SEP')?.expiry)&&'Class / type',
      night&&!ir&&!documents.some(q=>q.type==='Endorsement'&&/night/i.test(q.title)&&(!q.expiry||q.expiry>=date))&&'Night privilege'
    ];
    const needs=pending.filter(Boolean);
    const privilege=!needs.length;
    const status=night&&options.dayOnly?'Not applicable':ir?'IR alternative · verify scope':!recent.length?'Unknown':recorded<target?'Insufficient':
      supported<target||!privilege?'Pending documentation':daysLeft(expiry,date)<=14?'Count expires soon':'Numerical count met';
    results.push({agency:faa?'FAA':'EASA',night,target,takeoffs,landings,approaches,supported,recorded,deficit:Math.max(0,target-recorded),status,expiry,boundaries,details,
      needs,ref:faa?'§61.57('+(night?'b':'a')+')':'FCL.060(b)('+(night?'2':'1')+')'});
  }
  const sep=quals.filter(q=>q.type==='SEP'&&q.expiry&&(!q.issue||q.issue<=date)&&['Recorded','Verified'].includes(q.status)).sort((a,b)=>b.expiry.localeCompare(a.expiry))[0];
  const start=sep&&[addDays(priorDate(sep.expiry,12),1),sep.issue||''].sort().at(-1);
  const pool=sep?recent.filter(f=>f.date>=start&&f.date<=sep.expiry&&f.className==='SEP Land'&&f.category==='Aeroplane'&&f.kind==='Flight'):[];
  const supported=pool.filter(verified);
  const check=last(['SEP check']),exemption=last(['Refresher exemption']);
  const checkOK=!!(sep&&check&&check.issue>priorDate(sep.expiry,3)&&check.issue<=sep.expiry);
  const exempt=!!(sep&&exemption&&exemption.issue>=start&&exemption.issue<=sep.expiry);
  const ir=current('FAA IR'),ipc=last(['IPC']);
  const instrument=recent.filter(f=>verified(f)&&f.category==='Aeroplane'&&f.faaAccepted==='Yes'&&
    (f.kind==='Simulator'?f.simCredit==='FAA instrument device'&&f.docId:f.kind==='Flight'&&(f.actual>0||f.hood>0&&(f.safetyPilot||f.instructorName))));
  const ifrRows=instrument.filter(f=>f.date>=month(date,-6));
  const tasks=rows=>({count:rows.reduce((n,f)=>n+(f.approachTypes?f.instrumentApproaches||0:0),0),hold:rows.some(f=>f.holding==='Yes'),track:rows.some(f=>f.tracking==='Yes')});
  const met=t=>t.count>=6&&t.hold&&t.track;
  const anchor=[ir?.issue,ipc?.issue].filter(Boolean).sort().at(-1);
  let ipcRequired=false,until=anchor&&month(anchor,6,true);
  if(anchor){
    for(const d of [...new Set(instrument.map(f=>f.date).filter(d=>d>=anchor))].sort()){
      if(d>month(until,6,true)){ipcRequired=true;break;}
      if(met(tasks(instrument.filter(f=>f.date>=month(d,-6)&&f.date<=d)))){
        for(let i=1;i<=6;i++){
          if(!met(tasks(instrument.filter(f=>f.date>=month(d,i-6)&&f.date<=d))))break;
          if(month(d,i,true)>until)until=month(d,i,true);
        }
      }
    }
    if(date>month(until,6,true))ipcRequired=true;
  }
  return {results,review,reviewEnd,sep,start,pool,working:stats(pool),credit:stats(supported),checkOK,exempt,
    training:supported.filter(f=>f.instructorName&&f.docId).reduce((n,f)=>n+(f.refresher||0),0),
    instrument:{...tasks(ifrRows),rows:ifrRows,until,status:!ir?'Unknown · FAA IR not evidenced':ipcRequired?'IPC required on available record':date<=until?'Documented window · verify':'Insufficient · review grace period'}};
}

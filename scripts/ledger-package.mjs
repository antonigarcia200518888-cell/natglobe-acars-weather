// Import only explicitly selected entries; never extract user-provided paths.
import {readFile,stat} from 'node:fs/promises';
import {createHash} from 'node:crypto';
import {unzipSync,strFromU8} from 'fflate';
import {normalize,conflict,manned} from '../public/logbook-core.js';

const sha=bytes=>createHash('sha256').update(bytes).digest('hex');
function check(ok,message){if(!ok)throw Error(message);}
const sourceName='Jeppesen_81_flights.json';
const photo=n=>'Jeppesen_spread_'+n+'.jpeg';
export async function readPackage(file){
  check((await stat(file)).size<20*1024*1024,'Oversize package.');
  const bytes=await readFile(file);
  const entries=new Set([sourceName,...[1,2,3,4].map(photo)]);
  const files=unzipSync(bytes,{filter:f=>entries.delete(f.name)&&f.originalSize<=2097152});
  const data=JSON.parse(strFromU8(files[sourceName]));
  check(data.schema==='natglobe.jeppesen.working-transfer.v1'&&data.flights?.length===81,'Expected full working transfer v1.');
  const rows=[...data.flights].sort((a,b)=>a.flight_number-b.flight_number);
  rows.forEach((f,i)=>check(f.flight_number===i+1&&f.spread===1+Math.floor(i/18)&&f.spread_row===1+i%18,'Missing, duplicate or displaced paper row '+(i+1)));
  for(let n=1;n<=4;n++)check(files[photo(n)]?.length,'Missing original photograph '+n);
  return {data,rows,files,digest:sha(files[sourceName])};
}

function mapRecord(r,pilot,prior,docId){
  const n=r.flight_number,solo=r.pilot_function==='student_solo',post=r.pilot_function==='post_licence_pic';
  const dual=r.pilot_function==='dual',test=r.pilot_function==='skill_test_pic';
  check((solo||post||dual||test)&&r.aircraft_class==='SEP Land'&&r.single_pilot_se_minutes===r.total_minutes,'Review aircraft credit #'+n);
  const out=r.taxi_out_minutes,inn=r.taxi_in_minutes;
  const ground=out==null||inn==null?null:out+inn;
  const allocation=ground==null?'Unknown':out===0?'After':inn===0?'Before':out===inn?'Split':'Unknown';
  const source=r.source+' · '+r.review_status;
  const transcribed={status:'Transcribed',source};
  const estimated={status:'Estimated',source:r.source+' · allocated, not independently timed'};
  const clock=r.block_time_status==='estimated'?estimated:{status:'Unresolved',source:r.audit_notes||source};
  const provenance={...prior?.provenance,out:clock,in:clock,total:transcribed,pic:transcribed,dual:transcribed,
    hood:transcribed,night:r.night_status==='provisional'?{status:'Estimated',source:r.night_status+' · '+source}:transcribed};
  if(ground!=null)Object.assign(provenance,{ground:estimated,allocation:estimated});
  if(!r.pic_name)provenance.picName={status:'Unresolved',source:'Name absent from working transfer; check original.'};
  if(/correction after photo: date|user selected.*20\d\d/i.test(r.audit_notes))provenance.date={status:'Pilot correction',source:r.audit_notes};
  if(/correction after photo: [A-Z]{4}/.test(r.audit_notes))provenance.from=provenance.to={status:'Pilot correction',source:r.audit_notes};
  const touchPoints=r.remarks.match(/\b([A-Z]{4}) T&G/)?.[1]||'';
  const xc=r.general_pic_xc_minutes>0||/\bXC\b/.test(r.remarks)?'General XC':/local|sightseeing/i.test(r.remarks)||solo?'Local':'Unknown';
  check(r.general_pic_xc_minutes===(xc==='General XC'?r.pic_minutes:0),'Partial PIC XC requires review #'+n);
  const local=prior?.depZone&&prior.depZone!=='UTC';
  const record={...prior,number:n,spread:r.spread,row:r.spread_row,pilot,date:r.date_utc,
    registration:r.registration,model:r.aircraft_model,className:r.aircraft_class,category:'Aeroplane',engine:'SE',faaClass:'ASEL',
    from:r.departure,to:r.arrival,stops:touchPoints,touchPoints,
    writtenOut:r.jeppesen_departure_utc_written,writtenIn:r.jeppesen_arrival_utc_written,
    out:local?prior.out:r.off_block_utc?.slice(0,16),in:local?prior.in:r.on_block_utc?.slice(0,16),
    depZone:prior?.depZone||'UTC',arrZone:prior?.arrZone||'UTC',
    air:r.airborne_minutes,ground,allocation,sourceTaxi:ground!==null&&allocation==='Unknown'?[out,inn]:undefined,
    total:r.total_minutes,pic:r.pic_minutes,dual:r.dual_minutes,solo:r.solo_minutes,picName:r.pic_name,
    phase:test?'Skill test':post?'Post-licence':'Student',role:dual?'Dual':'PIC',xc,
    night:r.night_minutes,hood:r.simulated_instrument_minutes,ifr:r.ifr_minutes,actual:r.actual_instrument_minutes,
    dayTO:r.day_takeoffs,dayLD:r.day_landings,nightTO:r.night_takeoffs,nightLD:r.night_landings,nightFull:r.night_full_stop_landings,
    passengers:r.passengers,remarks:r.remarks,docId:docId||prior?.docId,provenance,
    evidence:clock.status==='Estimated'?'Estimated':'Provisional',source,
    reason:r.audit_notes||'Reconciled with primary working transcription. Review before certification.'};
  const f=normalize(record);
  check(f.utc.out===(r.off_block_utc?new Date(r.off_block_utc).toISOString():null)&&f.utc.in===(r.on_block_utc?new Date(r.on_block_utc).toISOString():null),'Clock mismatch #'+n);
  check(f.taxiOut===out&&f.taxiIn===inn,'Taxi mismatch #'+n);
  if(prior)check(['date','registration','total','from','to','pic','dual','night'].every(k=>prior[k]===f[k]),'Existing correction needs review #'+n);
  return record;
}

export async function migrate(call,pkg,{preview=false}={}){
  const {data,rows,files,digest}=pkg;
  const state=await call();
  check(state.name===data.pilot,'Different pilot.');
  const byNo=new Map(state.flights.map(f=>[f.number,f]));
  const batchLabel='Paper transcription · '+digest;
  if(state.batches.some(b=>b.label===batchLabel&&!b.rolled_back)){
    check(rows.every(r=>byNo.has(r.flight_number)),'Previously imported rows changed. Reconcile manually.');
    return {added:0,retained:81};
  }
  check(state.flights.every(f=>f.number>=73&&f.number<=81&&f.status==='Confirmed'&&f.evidence==='Estimated'),'Review existing entries before migrating.');
  const seen=[];
  for(const row of rows){
    const value=normalize(mapRecord(row,state.name,byNo.get(row.flight_number)));
    for(const f of seen)check(!conflict(value,f),'Conflict #'+value.number+' with #'+f.number+' '+conflict(value,f));
    seen.push(value);
  }
  const summary={added:81-state.flights.length,retained:state.flights.length};
  if(preview)return summary;
  let revision=state.revision;
  const post=(path,body)=>call(path,{...body,revision:revision++});
  const docs={};
  for(let n=1;n<=4;n++){
    const name=photo(n),bytes=files[name];
    const file=state.documents.find(d=>d.digest===sha(bytes))||await post('/documents',{
      name,mime:'image/jpeg',base64:Buffer.from(bytes).toString('base64'),
      metadata:{category:'Personal logbook',spread:n,verification:'Working source · later corrections take precedence'}});
    docs[n]=file.id;
    await post('/link',{kind:'spread',target:String(n),docId:file.id});
  }
  const originals=rows.filter(r=>!byNo.has(r.flight_number));
  const flights=originals.map(r=>mapRecord(r,state.name,null,docs[r.spread]));
  const {flights:ignored,...metadata}=data;
  await post('/import',{flights,originals,label:batchLabel,baseline:{...state.baseline,sourcePackage:metadata}});
  for(const row of rows.filter(r=>byNo.has(r.flight_number))){
    const old=byNo.get(row.flight_number);
    await post('/flight',{record:mapRecord(row,state.name,old),transcription:row,confirm:true});
  }
  const after=await call();
  check(manned(after.flights).length===81&&state.flights.every(f=>after.flights.some(r=>r.id===f.id&&r.number===f.number)),'Unexpected record identities.');
  return summary;
}

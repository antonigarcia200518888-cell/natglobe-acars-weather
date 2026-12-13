import test from 'node:test';
import assert from 'node:assert/strict';
import {readFile} from 'node:fs/promises';
import express from 'express';
import {PGlite} from '@electric-sql/pglite';
import {mountLedger,schema} from '../lib/pilot-ledger.js';
import {checksum} from '../public/ledger-archive.js';
import {placesFor,solar} from '../lib/logbook-solar.js';
import {hh,normalize,localUtc,taxi,stats,conflict,pageTotals,filterFlights,currency,addDays} from '../public/logbook-core.js';

const row={pilot:'Crew One',picName:'Self',registration:'EXAMPLE',model:'Single',date:'2025-03-20',from:'TEST',to:'TEST',total:60,pic:60,dayLD:3,dayTO:3,nightTO:0,nightLD:0,className:'SEP Land',faaClass:'ASEL',out:'2025-03-20T17:00',in:'2025-03-20T18:00',depZone:'UTC',arrZone:'UTC'};
Object.assign(row,{engine:'SE',role:'PIC',category:'Aeroplane'});
const entry=o=>({...normalize({...row,...o}),status:'Confirmed'});
test('integer credit, UTC conversion, midnight and ambiguous local clocks',()=>{
  assert.equal(localUtc('2025-07-14T01:15','Europe/Helsinki'),'2025-07-13T22:15:00.000Z');
  assert.equal(localUtc('2025-01-14T01:15','Europe/Helsinki'),'2025-01-13T23:15:00.000Z');
  assert.throws(()=>localUtc('2025-10-26T03:30','Europe/Helsinki'),/DST/);
  assert.throws(()=>localUtc('2025-03-30T03:30','Europe/Helsinki'),/DST/);
  assert.equal(entry({out:'2025-03-20T23:30',in:'2025-03-21T02:30',arrZone:'Europe/Helsinki'}).block,60);
  assert.equal(hh(6015),'100:15');
  assert.deepEqual(taxi(15,'Split'),[7,8]);assert.deepEqual(taxi(0,'Before'),[0,0]);assert.deepEqual(taxi(null,'After'),[null,null]);
  assert.equal(entry({}).ground,null);
});
test('reject invalid, contradictory and incomplete records without inventing fields',()=>{
  for(const bad of [{date:'2025-06-31'},{night:61},{total:'1:85'},{in:'2025-03-20T00:00'},{registration:''},{pic:-1},{number:3,row:2},{dayLD:2},{role:'Invalid'},{total:70},{nightFull:2},{evidence:'Verified'}])assert.throws(()=>entry(bad));
  assert.equal(entry({total:'1:10',reason:'Source discrepancy'}).warnings.length,1);
  assert.equal(stats([entry({})]).distance,null);assert.equal(stats([entry({})]).approaches,null);
  assert.match(conflict(entry({}),entry({number:1})),/Overlapping/);
});
test('solar estimate: at equinox, equatorial twilight follows sunset; passenger window differs',()=>{
  const f=entry({in:'2025-03-20T20:00',total:180});
  assert.equal(solar(f),null);
  Object.assign(f,placesFor(f,new Map([['TEST',{lat:0,lon:0}]])));
  const s=solar(f);
  assert.ok(s.night>80&&s.night<95);assert.equal(s.day+s.night,180);
  assert.ok(s.window<s.night);assert.ok(s.arrival.dusk>s.arrival.sunset);assert.equal(s.changes.length,2);
  assert.equal(solar(f,[{lat:0,lon:0,time:f.utc.out},{lat:0,lon:0,time:'2025-03-20T17:02Z'}]).samples,2);
});
test('spread order survives a date correction and totals recalculate; exclude draft, device and drone',()=>{
  const rows=[entry({number:1}),entry({number:19,date:'2024-01-01',out:'',in:''}),entry({number:37}),entry({kind:'Simulator',number:20}),entry({kind:'Drone',number:21}),{...entry({number:22}),status:'Draft'}];
  assert.equal(pageTotals(rows,3)[2].total,180);rows[0].total=54;
  assert.equal(pageTotals(rows,2)[1].total,54);assert.equal(pageTotals(rows,3)[2].total,174);
  assert.equal(stats(rows).sim,60);assert.equal(stats(rows).drone,60);
  assert.equal(filterFlights(rows,{end:'2024-12-31',airport:'TEST'})[0].number,19);
});
test('rolling counts are not qualification credit; class, type, evidence, PF and full stops',()=>{
  const f=entry({evidence:'Estimated'});
  const assess=(f,opts,d='2025-04-01')=>currency([f],[],d,opts).results;
  assert.equal(assess(f)[0].recorded,3);assert.equal(assess(f)[0].supported,0);
  assert.equal(assess(f,{},addDays(row.date,90))[0].recorded,0);
  assert.equal(assess(f,{typeRating:'Other'})[2].recorded,0);
  const proof=entry({evidence:'Verified',source:'Checked',pf:'Yes',approaches:3,sole:'Yes',faaAccepted:'Yes'});
  assert.equal(assess(proof)[0].supported,3);assert.equal(assess(proof)[2].supported,3);
  assert.equal(assess(proof,{tailwheel:true})[2].supported,0);
  assert.equal(assess({...proof,dayTO:0,dayLD:0,nightTO:3,nightLD:3,nightFull:3})[3].supported,0);
});
test('calendar-month deadlines, SEP final year, IPC lapse and missing IR',()=>{
  const doc={issue:'2024-02-20',docId:'test',status:'Verified'};
  const quals=[{type:'SEP',expiry:'2025-12-31',status:'Recorded'},{...doc,type:'Flight review'},{...doc,type:'FAA IR'}];
  const c=currency([entry({})],quals,'2025-04-11');
  assert.equal(c.reviewEnd,'2026-02-28');assert.equal(c.start,'2025-01-01');
  assert.equal(currency([],[{...quals[0],expiry:'2026-08-15'}],'2025-09-10').start,'2025-08-16');
  assert.equal(c.working.total,60);assert.equal(c.credit.flights,0);assert.match(c.instrument.status,/IPC required/);
  assert.match(currency([],[],'2025-04-11').instrument.status,/Unknown/);
});
test('private historical regression (transfer file supplied separately)',{skip:!process.env.PILOT_LEDGER_TRANSFER},async()=>{
  const b=JSON.parse(await readFile(process.env.PILOT_LEDGER_TRANSFER,'utf8'));
  const flights=b.flights.map(f=>({...normalize(f),status:'Confirmed'})),s=stats(flights);
  assert.equal(s.flights,9);assert.equal(s.total,405);assert.equal(s.pic,405);assert.equal(s.night,65);assert.equal(s.picXC,115);assert.equal(s.full,1);
  assert.ok(flights.every(f=>f.spread===5&&f.evidence==='Estimated'));
  const {results}=currency(flights,b.qualifications,b.baseline.auditDate);
  assert.deepEqual(results.map(r=>r.recorded),[5,1,5,1]);assert.equal(results[3].deficit,2);
  assert.deepEqual(results[0].boundaries,['2027-02-13','2027-02-24']);assert.ok(results.every(r=>!r.supported));
});
test('rerunnable migration, isolated pilots, immutable audit, stale saves, duplicate import rollback and private vault',async t=>{
  const db=new PGlite();t.after(()=>db.close());
  await db.exec(schema);await db.exec(schema);
  const app=express();
  mountLedger(app,{auth:(req,res,next)=>req.get('pilot')?next():res.sendStatus(401),
    crew:(req,res,next)=>req.get('pilot')==='Dispatch'?res.sendStatus(403):next(),
    owner:req=>({key:req.get('pilot'),name:req.get('pilot')}),pool:()=>db,catalogue:async()=>[]});
  const http=await new Promise(ok=>{const s=app.listen(0,'127.0.0.1',()=>ok(s));});t.after(()=>http.close());
  async function call(path='',data=null,pilot='Crew One',status=200){
    const r=await fetch('http://127.0.0.1:'+http.address().port+'/api/pilot-ledger'+path,{method:data?'POST':'GET',headers:{pilot,'X-NGA-Ledger':'1','Content-Type':'application/json'},body:data?JSON.stringify(data):undefined});
    assert.equal(r.status,status,path+' '+r.status);return r.headers.get('content-type').includes('json')?r.json():r.text();
  }
  await call('',null,'',401);await call('',null,'Dispatch',403);
  const batch=await call('/import',{revision:0,flights:[{...row,number:1}]});
  await call('/import',{revision:1,flights:[{...row,registration:'OTHER',number:2},{...row,number:1}]},undefined,409);
  assert.equal((await call()).flights.length,1);
  assert.equal((await call('',null,'Crew Two')).flights.length,0);
  await call('/rollback',{revision:0,id:batch.id},'Crew Two',404);
  assert.equal((await call()).flights.length,1);
  await call('/rollback',{revision:1,id:batch.id});assert.equal((await call()).flights.length,0);
  const {id}=await call('/documents',{revision:2,name:'evidence.pdf',mime:'application/pdf',metadata:{category:'Other'},base64:Buffer.from('%PDF-1.7').toString('base64')});
  assert.equal(await call('/documents/'+id),'%PDF-1.7');
  await call('/documents/'+id,null,'Crew Two',404);
  await call('/flight',{revision:0,record:{...row,pilot:'Crew Two',docId:id}},'Crew Two',404);
  await call('/flight',{revision:3,record:{...row,pilot:'Other'}},undefined,422);
  const original=await call('/flight',{revision:3,record:row,confirm:true});
  await call('/flight',{revision:3,record:row},undefined,409);
  await call('/flight',{revision:4,record:{...original,remarks:'Updated',reason:'Source clarified'},confirm:true});
  const revisions=(await call('/audit')).filter(a=>a.entity===original.id);
  assert.equal(revisions.length,2);assert.equal(revisions[0].snapshot.record.remarks,'');assert.equal(revisions[1].snapshot.record.remarks,'Updated');
  assert.equal((await call('/audit',null,'Crew Two')).length,0);

  // Hosted restore: the browser computes its preview without sending the
  // archive. Never use a pilot identifier from the file as the destination.
  const archive=await call('/archive');
  const target=await call('',null,'Crew Two');
  const confirm=await checksum(new TextEncoder().encode(JSON.stringify(archive.manifest)));
  const packet={archive,confirm,revision:0,owner:target.owner,personalAccount:true};
  const restore='/recovery/restore';
  await call(restore,packet,'',401);
  await call(restore,packet,'Dispatch',403);
  await call(restore,packet,'Crew Three',403);
  await call(restore,{...packet,personalAccount:false},'Crew Two',403);
  await call(restore,{...packet,confirm:'bad'},'Crew Two',422);
  const existing=await call();
  await call(restore,{...packet,owner:existing.owner,revision:existing.revision},'Crew One',409);
  assert.equal((await call('',null,'Crew Two')).flights.length,0);
  assert.ok((await call(restore,packet,'Crew Two')).restored);
  const recovered=await call('',null,'Crew Two');
  assert.equal(recovered.account,'Crew Two');
  assert.deepEqual(recovered.flights,existing.flights);
  assert.equal(await call('/documents/'+id,null,'Crew Two'),'%PDF-1.7');
  assert.ok((await call(restore,{...packet,revision:recovered.revision},'Crew Two')).duplicate);
  assert.equal((await call('',null,'Crew Three')).flights.length,0);
  assert.deepEqual((await call()).flights,existing.flights);
});

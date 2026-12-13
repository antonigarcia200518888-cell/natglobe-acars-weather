import test from 'node:test';
import assert from 'node:assert/strict';
import {randomUUID} from 'node:crypto';
import {readFile} from 'node:fs/promises';
import {isolated} from '../scripts/ledger-local-store.mjs';
import {createArchive,openArchive,verifySnapshot} from '../public/ledger-archive.js';
import {stats,currency,pageTotals} from '../public/logbook-core.js';

test('full paper transfer, source images, retained flight IDs and independent restore',{skip:!process.env.PILOT_LEDGER_PACKAGE},async()=>{
 const {readPackage,migrate}=await import('../scripts/ledger-package.mjs');
 const pkg=await readPackage(process.env.PILOT_LEDGER_PACKAGE);
 const data=JSON.parse(await readFile(process.env.PILOT_LEDGER_TRANSFER,'utf8'));
 const source=await isolated(null,async call=>{
   await call('/settings',{revision:0,name:data.baseline.pilot,remind:[30],notes:{n1:'Review'}});
   await call('/import',{...data,revision:1});
   const initial=await call();
   assert.deepEqual(await migrate(call,pkg),{added:72,retained:9});
   assert.deepEqual(await migrate(call,pkg),{added:0,retained:81});
   const state=await call();
   assert.equal(state.flights.length,81);
   assert.ok(initial.flights.every(f=>state.flights.some(r=>r.id===f.id&&r.number===f.number)));
   assert.equal(state.documents.length,4);
   const audit=await call('/audit');
   for(const [i,row] of pkg.rows.entries()){
     const f=state.flights[i];
     assert.equal(f.number,i+1);assert.equal(f.row,row.spread_row);assert.equal(f.spread,row.spread);
     assert.equal(f.utc.out?.slice(0,16)??null,row.off_block_utc?.slice(0,16)??null);
     assert.equal(f.utc.in?.slice(0,16)??null,row.on_block_utc?.slice(0,16)??null);
     assert.equal(f.picName,row.pic_name||'');assert.equal(f.air,row.airborne_minutes);
     assert.equal(f.taxiOut,row.taxi_out_minutes);assert.equal(f.taxiIn,row.taxi_in_minutes);
     if(i<72)assert.equal(state.documents.find(d=>d.id===f.docId).name,row.source);
     assert.deepEqual(audit.filter(a=>a.entity===f.id).at(-1).snapshot.original,row);
   }
   for(const t of data.baseline.targets)assert.equal(stats(state.flights)[t.key],t.target,t.key);
   for(const t of data.baseline.spreads){
     const s=pageTotals(state.flights,t.spread)[0];
     assert.deepEqual([s.total,s.pic,s.dual],[t.total,t.pic,t.dual]);
   }
   return call('/archive');
 },{atomic:true});
 await roundtrip(source);
});
const row={pilot:'LOCAL PILOT',registration:'EXAMPLE',picName:'Self',model:'Single',category:'Aeroplane',engine:'SE',role:'PIC',
 date:'2024-01-03',out:'2024-01-03T19:00',in:'2024-01-03T20:00',depZone:'UTC',arrZone:'UTC',from:'TEST',to:'TEST',number:1,
 dayTO:1,nightLD:1,nightTO:0,dayLD:0,total:60,pic:60,dual:0,night:30,hood:5};
async function roundtrip(source){
 const pw=randomUUID();
 const bytes=await createArchive(source,pw);
 await assert.rejects(openArchive(bytes,randomUUID()),/Wrong/);
 const copy=bytes.slice();copy[copy.length-1]^=1;
 await assert.rejects(openArchive(copy,pw),/damaged/);
 const archive=await openArchive(bytes,pw);
 await isolated(null,async call=>{
   const info=await call('/recovery/preview',{revision:0,archive});
   assert.equal((await call()).flights.length,0);
   const request={revision:0,archive,confirm:info.fingerprint};
   await call('/recovery/restore',{...request,confirm:'bad'},422);
   await call('/recovery/restore',request);
   const state=await call(),again=await call('/recovery/restore',{...request,revision:state.revision});
   assert.ok(again.duplicate);
   const restored=await verifySnapshot(await call('/archive'));
   for(const [name,rows] of Object.entries(source.tables)){
     if(name==='revision'){
       const withoutId=({seq,...r})=>r;
       assert.deepEqual(restored.tables.revision.slice(0,-1).map(withoutId),rows.map(withoutId));
     }else assert.deepEqual(restored.tables[name],rows);
   }
   assert.deepEqual(state.settings,source.profile.settings);
   assert.deepEqual(state.baseline,source.profile.baseline);
   const list=source.tables.flight.filter(r=>r.status!=='Void').map(r=>r.payload).sort((a,b)=>a.number-b.number);
   const quals=source.tables.qualification.filter(r=>!r.archived).map(r=>r.payload);
   assert.deepEqual(stats(state.flights),stats(list));
   assert.deepEqual(currency(state.flights,state.qualifications,'2026-12-13'),currency(list,quals,'2026-12-13'));
 });
}

test('encrypted recovery, links, revisions, attestation, offline retries and conflicts',async()=>{
 const source=await isolated(null,async(call,token)=>{
   const start=await call();
   const packet={record:row,owner:start.owner,requestId:randomUUID(),confirm:false,revision:0};
   await call('/flight',{...packet,owner:'Other'},403);
   const draft=await call('/flight',packet);
   assert.equal((await call('/flight',packet)).id,draft.id);
   await call('/flight',{...packet,requestId:randomUUID()},409);
   const f=await call('/flight',{revision:1,record:draft,confirm:true});
   const before=pageTotals([f],3)[2].total;
   const corrected=await call('/flight',{revision:2,record:{...f,reason:'Correct PIC credit and duration',total:65},confirm:true});
   assert.equal(pageTotals([corrected],3)[2].total,before+5);
   const doc={name:'test.pdf',mime:'application/pdf',metadata:{category:'Test'},base64:Buffer.from('%PDF-1.7').toString('base64')};
   const {id}=await call('/documents',{revision:3,...doc});
   await call('/link',{revision:4,kind:'flight',target:f.id,docId:id});
   await call('/link',{revision:5,kind:'spread',target:'1',docId:id});
   await call('/qualification',{revision:6,record:{title:'Test',type:'Endorsement',status:'Recorded',docId:id}});
   const req={revision:7,kind:'flight',target:f.id};
   await call('/attest',{...req,code:'bad'},403);
   await call('/attest',{...req,code:token});
   const snap=await call('/archive');
   assert.ok(!JSON.stringify(snap).includes(token));
   const tampered=structuredClone(snap);tampered.tables.document[0].content='';
   await assert.rejects(verifySnapshot(tampered),/incomplete/);
   await call('/recovery/preview',{revision:8,archive:snap},409);
   return snap;
 });
 await roundtrip(source);
});
test('isolated full transfer recovery',{skip:!process.env.PILOT_LEDGER_TRANSFER},async()=>{
 const data=JSON.parse(await readFile(process.env.PILOT_LEDGER_TRANSFER,'utf8'));
 const source=await isolated(null,async call=>{
   await call('/settings',{revision:0,name:data.baseline.pilot,remind:[30],notes:{n1:'Review'}});
   await call('/import',{...data,revision:1});
   return call('/archive');
 });
 await roundtrip(source);
});

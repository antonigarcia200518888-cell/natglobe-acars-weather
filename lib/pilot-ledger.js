import express from 'express';
import {readFileSync} from 'node:fs';
import {randomUUID,createHash} from 'node:crypto';
import {validDocument} from './flight-management.js';
import {validDate,normalize,conflict,airports,qualTypes,durationKeys,countKeys,today} from '../public/logbook-core.js';
import {placesFor,solar} from './logbook-solar.js';
import {snapshot,recover,hash} from './ledger-recovery.js';

export const schema=readFileSync(new URL('./pilot-ledger.sql',import.meta.url),'utf8');
const fail=(message,status=422)=>{throw Object.assign(Error(message),{status});};
const json=JSON.stringify;
const uid=/^[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}$/i;
const title=v=>String(v||'').trim().slice(0,200);
const canonical=s=>title(s).toLowerCase().replace(/\s+/g,' ');
const ensureDate=v=>{if(v&&!validDate(v))fail('Invalid qualification or document date.');return v||null;};
const normalizeSafe=(row,confirmed)=>{try{return normalize(row,confirmed);}catch(e){fail(e.message);}};
async function transaction(pool,fn){
  if(pool.transaction)return pool.transaction(fn); // local, single-connection PGlite
  const conn=await pool.connect();
  try{
    await conn.query('BEGIN');
    const result=await fn(conn);
    await conn.query('COMMIT');
    return result;
  }catch(err){await conn.query('ROLLBACK');throw err;}
  finally{conn.release();}
}
export function mountLedger(app,{auth,crew,owner,ready,pool,catalogue,configured=()=>true,local=false,verifyCode=()=>false}){
  const route=express.Router();
  app.use('/api/pilot-ledger',auth,crew,route);
  let init;
  // Share one migration with the first request. A failed startup check must
  // neither take down the rest of Pilot Ops nor block a later retry.
  async function prepareStorage(){
    await ready;
    if(!configured()||!pool())return false;
    init??=transaction(pool(),async db=>{
      for(const sql of schema.split(';').filter(s=>s.trim()))await db.query(sql);
    }).catch(e=>{init=null;throw e;});
    await init;
    return true;
  }
  if(!local)prepareStorage().then(available=>{
    if(available)console.log('Pilot ledger: PostgreSQL ready.');
    else console.warn('Pilot ledger: private storage unavailable.');
  }).catch(e=>console.error('Pilot ledger startup:',e.code||e.name));
  route.use(async(req,res,next)=>{
    res.set({'Cache-Control':'private, no-store','X-Content-Type-Options':'nosniff'});
    if(!['GET','HEAD'].includes(req.method)&&(req.get('X-NGA-Ledger')!=='1'||['same-site','cross-site'].includes(req.get('Sec-Fetch-Site'))))return res.sendStatus(403);
    try{
      if(!await prepareStorage())return res.status(503).json({error:'Personal storage unavailable. Configure persistent PostgreSQL and private pilot credentials. Crew records remain available.'});
      next();
    }catch(e){console.error('Pilot ledger migration',e.code||e.name);res.status(503).json({error:'Personal storage not ready.'});}
  });
  // Only authenticated flight crew reach the archive parser. Bound memory on
  // the hosted service; unrelated requests keep the normal 5 MiB limit.
  route.use('/recovery',express.json({limit:local?'60mb':'8mb'}));
  route.use(express.json({limit:'5mb'}));
  const handle=fn=>async(req,res)=>{
    const {key,name}=owner(req);
    try{
      const data=await transaction(pool(),async db=>{
        const query=async(sql,...args)=>(await db.query(sql,[key,...args])).rows;
        await query('INSERT INTO pl_pilot(owner_key,name) VALUES($1,$2) ON CONFLICT DO NOTHING',name);
        const [profile]=await query('SELECT name,revision,settings,baseline FROM pl_pilot WHERE owner_key=$1 FOR UPDATE');
        const read=async()=> (await query("SELECT payload FROM pl_flight WHERE owner_key=$1 AND status<>'Void' ORDER BY number NULLS LAST, flown")).map(r=>r.payload);
        const audit=(id,action,record)=>query('INSERT INTO pl_revision(owner_key,entity,actor,action,snapshot) VALUES($1,$2,$3,$4,$5)',id,name,action,json(record));
        const getDoc=async id=>{if(!id)return null;if(!uid.test(id)||!(await query('SELECT id FROM pl_document WHERE owner_key=$1 AND id=$2',id)).length)fail('Document not found in your vault.',404);return id;};
        const writing=req.method==='POST'&&!['/estimate','/recovery/preview'].includes(req.path);
        const requestId=req.body?.requestId;
        if(requestId){
          if(!uid.test(requestId)||req.path!=='/flight'||req.body.confirm!==false||req.body.owner!==hash(key))fail('Invalid offline draft or pilot.',403);
          const [receipt]=await query('SELECT digest,result FROM pl_receipt WHERE owner_key=$1 AND request_id=$2',requestId);
          if(receipt){
            if(receipt.digest!==hash(req.body.record))fail('Draft changed after transmission. Review required.',409);
            return receipt.result;
          }
        }
        if(writing&&Number(req.body?.revision)!==profile.revision)fail('Record changed in another window. Refresh and review before saving.',409);
        const result=await fn({query,read,profile,audit,getDoc,req,key,local});
        if(requestId)await query('INSERT INTO pl_receipt VALUES($1,$2,$3,$4)',requestId,hash(req.body.record),json(result));
        if(writing&&!result?.duplicate)await query('UPDATE pl_pilot SET revision=revision+1 WHERE owner_key=$1');
        return result;
      });
      if(data?.binary){
        res.set({'Content-Type':data.mime,'Content-Security-Policy':"default-src 'none'; sandbox",'Content-Disposition':(req.query.download?'attachment':'inline')+"; filename*=UTF-8''"+encodeURIComponent(data.name)});
        res.send(data.binary);
      }else res.json(data||{ok:true});
    }catch(e){
      if(!e.status)console.error('Pilot ledger',e.code||e.name);
      res.status(e.status||(['23505','23503'].includes(e.code)?409:503)).json({error:e.status?e.message:e.code==='23505'?'Duplicate source, document or paper row.':'Storage error. Check your records before retrying.'});
    }
  };
  route.get('/archive',handle(snapshot));
  if(local)route.post('/recovery/preview',handle(recover));
  route.post('/recovery/restore',handle(recover));
  route.get('/',handle(async({query,read,profile,key,req})=>({...profile,local,owner:hash(key),account:owner(req).name,flights:await read(),
    links:await query('SELECT kind,target,document_id FROM pl_link WHERE owner_key=$1'),
    attestations:await query('SELECT id,entity,kind,actor,recorded,digest,statement FROM pl_attestation WHERE owner_key=$1'),
    qualifications:(await query('SELECT payload FROM pl_qualification WHERE owner_key=$1 AND NOT archived ORDER BY issued DESC NULLS LAST')).map(r=>r.payload),
    documents:await query('SELECT id,name,mime,metadata,digest,previous,created FROM pl_document WHERE owner_key=$1 ORDER BY created DESC'),
    batches:await query('SELECT id,label,created,rolled_back FROM pl_batch WHERE owner_key=$1 ORDER BY created DESC'),
    revisions:await query('SELECT seq,entity,actor,action,recorded FROM pl_revision WHERE owner_key=$1 ORDER BY seq DESC LIMIT 200')
  })));
  route.get('/audit',handle(({query})=>query('SELECT seq,entity,actor,action,recorded,snapshot FROM pl_revision WHERE owner_key=$1 ORDER BY seq')));
  route.get('/documents/:id',handle(async({query,req})=>{
    if(!uid.test(req.params.id))fail('Document not found.',404);
    const [row]=await query('SELECT content,name,mime FROM pl_document WHERE owner_key=$1 AND id=$2',req.params.id);
    if(!row)fail('Document not found.',404);
    return {binary:Buffer.from(row.content),name:row.name,mime:row.mime};
  }));
  route.post('/documents',handle(async({query,audit,getDoc,req})=>{
    const {name,mime,base64,previous,metadata={}}=req.body;
    const bytes=Buffer.from(String(base64),'base64');
    if(!validDocument(bytes,mime)||!title(name)||!title(metadata.category)||json(metadata).length>3000)fail('Select a PDF, PNG or JPEG up to 2 MiB and a category.');
    ensureDate(metadata.issue);ensureDate(metadata.expiry);
    const id=randomUUID(),digest=createHash('sha256').update(bytes).digest('hex');
    await query('INSERT INTO pl_document(owner_key,id,name,mime,content,digest,metadata,previous) VALUES($1,$2,$3,$4,$5,$6,$7,$8)',id,title(name),mime,bytes,digest,json(metadata),await getDoc(previous));
    await audit(id,'Document added',{name,metadata,digest,previous});
    return {id};
  }));
  route.post('/settings',handle(async({profile,req,query,audit,read})=>{
    const {name,remind,notes}=req.body;
    if(!title(name)||!Array.isArray(remind)||remind.some(d=>![90,60,30,14,7].includes(d))||json(notes||{}).length>30000)fail('Check profile and reminder preferences.');
    if(canonical(name)!==canonical(profile.name)&&(profile.baseline||(await read()).length))fail('Pilot identity is locked after first entry.');
    const settings={...profile.settings,remind,notes};
    await query('UPDATE pl_pilot SET name=$2,settings=$3 WHERE owner_key=$1',title(name),json(settings));
    await audit(null,'Profile updated',{name,settings});
  }));
  async function qualification({query,getDoc,audit},raw,batch=null){
    if(!qualTypes.includes(raw.type)||!title(raw.title)||!['Pending','Recorded','Verified','Superseded'].includes(raw.status)||json(raw).length>6000)fail('Check qualification title, type and status.');
    const id=batch?randomUUID():raw.id||randomUUID();
    const old=raw.id&&!batch&&(await query('SELECT payload FROM pl_qualification WHERE owner_key=$1 AND id=$2 AND NOT archived',id))[0];
    if(raw.id&&!batch&&!old)fail('Qualification not found.',404);
    const doc=await getDoc(raw.docId),issue=ensureDate(raw.issue),expiry=ensureDate(raw.expiry);
    if(issue&&expiry&&issue>expiry)fail('Expiry precedes issue.');
    if(raw.status==='Verified'&&(!doc||!issue||!title(raw.authority)))fail('Verification needs a linked document, date and issuer.');
    const q={id,type:raw.type,title:title(raw.title),issue,expiry,docId:doc,status:raw.status,authority:title(raw.authority),notes:String(raw.notes||'')};
    if(batch&&(await query("SELECT 1 FROM pl_qualification WHERE owner_key=$1 AND NOT archived AND kind=$2 AND issued IS NOT DISTINCT FROM $3::date AND payload->>'title'=$4",q.type,issue,q.title)).length)return;
    await query(`INSERT INTO pl_qualification(owner_key,id,kind,issued,expiry,document_id,payload,batch) VALUES($1,$2,$3,$4,$5,$6,$7,$8)
      ON CONFLICT(owner_key,id) DO UPDATE SET kind=excluded.kind,issued=excluded.issued,expiry=excluded.expiry,document_id=excluded.document_id,payload=excluded.payload,batch=NULL`,id,q.type,issue,expiry,doc,json(q),batch);
    await audit(id,old?'Qualification revised':'Qualification added',q);
  }
  route.post('/qualification',handle(ctx=>qualification(ctx,ctx.req.body.record)));
  const catalog=async()=>new Map((await catalogue()).map(a=>[a.icao,a]));
  async function attachTrack(f){
    if(!f.flightId||!pool().connect)return [];
    const result=await pool().query("SELECT id,parsed FROM pilot_flight_imports WHERE flight_id=$1 AND kind='track' ORDER BY created_at DESC LIMIT 2",[f.flightId]);
    if(result.rows.length!==1)return [];
    const {id,parsed}=result.rows[0];
    f.trackId=id;
    return parsed.points||[];
  }
  route.post('/estimate',handle(async({req})=>{
    const f=normalizeSafe(req.body.record,false);
    Object.assign(f,placesFor(f,await catalog()));
    return {solar:solar(f,await attachTrack(f)),places:f.places,farthest:f.farthest};
  }));
  async function save(ctx,raw,rows,airportsDb,batch=null,original=null){
    const {query,profile,getDoc,audit,req}=ctx;
    const old=!batch&&raw.id?rows.find(r=>r.id===raw.id):null;
    if(raw.id&&!batch&&!old)fail('Flight not found.',404);
    const status=batch||req.body.confirm?'Confirmed':'Draft';
    if(req.body.requestId&&old&&old.status!=='Draft')fail('This is no longer a draft.',409);
    const f=normalizeSafe(raw,status==='Confirmed');
    if(batch&&!f.number)fail('Imports require an original paper position.');
    if(batch&&raw.status&&raw.status!=='Confirmed')fail('Draft or void entry cannot be batch confirmed.');
    if(batch&&original?.pilot&&canonical(original.pilot)!==canonical(profile.name)&&(!f.reason||!f.docId))fail('Another pilot is named. Separate evidence and a reason are required to log this row.');
    if(!f.pilot||canonical(f.pilot)!==canonical(profile.name))fail('Pilot does not match your profile. Review the original record.');
    if(old?.status==='Confirmed'&&!f.reason)fail('Document the reason for this revision.');
    if(old?.night!=null&&old.night!==f.night&&!f.nightReason)fail('Document the night-time correction.');
    if((f.flightId||f.legacyId)&&!old&&!batch&&status!=='Draft')fail('Save the linked EFB entry as a draft before confirmation.');
    if(old?.flightId&&old.flightId!==f.flightId)fail('Cannot change the linked EFB flight.');
    if(f.flightId&&rows.some(r=>r.flightId===f.flightId&&r.id!==old?.id))fail('Flight already linked.',409);
    f.id=old?.id||randomUUID();f.status=status;f.batch=batch||old?.batch||null;
    f.number??=Math.max(profile.baseline?81:0,...rows.map(r=>r.number||0))+1;
    f.spread=Math.ceil(f.number/18);f.row=(f.number-1)%18+1;
    for(const row of rows){const why=conflict(f,row);if(why)fail(why+' · #'+row.number,409);}
    Object.assign(f,placesFor(f,airportsDb));
    f.solar=f.kind==='Flight'?solar(f,await attachTrack(f)):null;
    const doc=await getDoc(f.docId);
    await query(`INSERT INTO pl_flight(owner_key,id,number,registration,flown,started,ended,total_minutes,flight_ref,status,payload,document_id,batch)
      VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13) ON CONFLICT(owner_key,id) DO UPDATE SET
      number=excluded.number,registration=excluded.registration,flown=excluded.flown,started=excluded.started,ended=excluded.ended,
      total_minutes=excluded.total_minutes,flight_ref=excluded.flight_ref,status=excluded.status,payload=excluded.payload,document_id=excluded.document_id`,
      f.id,f.number,f.registration,f.date,f.utc.out||f.utc.off,f.utc.in||f.utc.on,f.total,f.flightId||null,status,json(f),doc,f.batch);
    if(old){
      await query('DELETE FROM pl_leg WHERE owner_key=$1 AND flight=$2',f.id);
      await query('DELETE FROM pl_measure WHERE owner_key=$1 AND flight=$2',f.id);
    }
    const route=airports(f);
    for(let i=1;i<route.length;i++)await query('INSERT INTO pl_leg VALUES($1,$2,$3,$4,$5)',f.id,i,route[i-1],route[i]);
    await query('INSERT INTO pl_measure SELECT $1,$2,k,v::int FROM jsonb_each_text($3::jsonb) AS x(k,v)',f.id,json(Object.fromEntries([...durationKeys,...countKeys].filter(k=>f[k]!=null).map(k=>[k,f[k]]))));
    await audit(f.id,old?'Flight revised':batch?'Imported':status,{record:f,original:original||raw});
    rows.push(f);
    return f;
  }
  route.post('/flight',handle(async ctx=>save(ctx,ctx.req.body.record,await ctx.read(),await catalog(),null,
    local?ctx.req.body.transcription:null)));
  route.post('/void',handle(async({query,read,audit,req})=>{
    const {id,reason}=req.body;
    const row=(await read()).find(r=>r.id===id);
    if(!row||!title(reason))fail('Choose a flight and supply a reason.');
    await query("UPDATE pl_flight SET status='Void' WHERE owner_key=$1 AND id=$2",id);
    await audit(id,'Voided',{reason,record:row});
  }));
  route.post('/import',handle(async ctx=>{
    const {profile,req,query,read,audit}=ctx;
    const {flights,qualifications=[],baseline,label,originals=[]}=req.body;
    if(/logbook[_ -]transfer.*\.xlsx/i.test(label))fail('Provisional workbook is not an authoritative import. Supply the corrected transcription.');
    if(!Array.isArray(flights)||!Array.isArray(qualifications)||flights.length>500||qualifications.length>150||!flights.length&&!qualifications.length)fail('Choose up to 500 records or 150 qualifications.');
    const id=randomUUID(),rows=await read(),db=await catalog();
    if(baseline&&!profile.baseline){
      if(canonical(baseline.pilot)!==canonical(profile.name)||!validDate(baseline.auditDate)||!['targets','spreads','discrepancies','expectedDocuments'].every(k=>Array.isArray(baseline[k]))||json(baseline).length>60000)fail('Check audit baseline and pilot name.');
      if(baseline.targets.some(t=>!t||typeof t.label!=='string'||!Number.isInteger(t.target))||baseline.spreads.some(s=>!Number.isInteger(s?.spread)||s.spread<1||s.spread>1000))fail('Invalid reconciliation fields.');
      await query('UPDATE pl_pilot SET baseline=$2 WHERE owner_key=$1',json(baseline));
      profile.baseline=baseline;
    }
    await query('INSERT INTO pl_batch(owner_key,id,label) VALUES($1,$2,$3)',id,title(label)||'Pilot import');
    for(let i=0;i<flights.length;i++)await save(ctx,flights[i],rows,db,id,originals[i]);
    for(const q of qualifications)await qualification(ctx,q,id);
    await audit(id,'Batch confirmed',{label,baseline,count:flights.length});
    return {id};
  }));
  async function evidenceTarget(query,kind,target){
    if(kind==='spread'&&/^[1-9]\d{0,3}$/.test(target))return {spread:Number(target)};
    if(!['flight','qualification'].includes(kind)||!uid.test(target))fail('Invalid evidence target.');
    const [row]=await query(kind==='flight'?
      "SELECT payload FROM pl_flight WHERE owner_key=$1 AND id=$2 AND status<>'Void'":
      'SELECT payload FROM pl_qualification WHERE owner_key=$1 AND id=$2 AND NOT archived',target);
    if(!row)fail('Record not found.',404);
    return row.payload;
  }
  route.post('/link',handle(async({query,req,audit,getDoc})=>{
    const {target,kind,docId}=req.body;
    await evidenceTarget(query,kind,target);
    if(!await getDoc(docId))fail('Choose a document.');
    await query('INSERT INTO pl_link VALUES($1,$2,$3,$4)',kind,target,docId);
    await audit(kind==='spread'?null:target,'Evidence linked',{target,kind,docId});
  }));
  route.post('/attest',handle(async({query,req,audit})=>{
    const {target,kind,code}=req.body;
    if(kind==='spread'||!code||!verifyCode(req,code))fail('Verify your own pilot access code.',403);
    const record=await evidenceTarget(query,kind,target);
    if(record.status==='Draft')fail('Confirm the entry before attesting.');
    const id=randomUUID(),digest=hash(record),actor=owner(req).name;
    const statement='I reviewed this specific record as its pilot. Not an instructor or examiner signature.';
    await query('INSERT INTO pl_attestation(owner_key,id,entity,kind,actor,digest,statement) VALUES($1,$2,$3,$4,$5,$6,$7)',id,target,kind,actor,digest,statement);
    await audit(target,'Pilot attestation',{id,digest,statement,record});
  }));
  route.post('/rollback',handle(async({query,audit,req})=>{
    const {id}=req.body;
    if(!uid.test(id)||!(await query('SELECT 1 FROM pl_batch WHERE owner_key=$1 AND id=$2 AND rolled_back IS NULL',id)).length)fail('No active batch.',404);
    if((await query(`SELECT 1 FROM pl_flight f JOIN pl_revision r ON f.owner_key=r.owner_key AND r.entity=f.id
       WHERE f.owner_key=$1 AND f.batch=$2 AND r.action='Flight revised'`,id)).length)fail('Batch contains revised entries. Review and void them individually.',409);
    await query("UPDATE pl_flight SET status='Void' WHERE owner_key=$1 AND batch=$2",id);
    await query('UPDATE pl_qualification SET archived=true WHERE owner_key=$1 AND batch=$2',id);
    await query('UPDATE pl_batch SET rolled_back=now() WHERE owner_key=$1 AND id=$2',id);
    await audit(id,'Batch rolled back',{id});
  }));
  route.use((err,req,res,next)=>res.status(err.status===413?413:400).json({error:'Invalid ledger request or upload too large.'}));
}

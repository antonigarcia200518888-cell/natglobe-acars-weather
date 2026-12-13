// Logical, single-owner backup. The archive never supplies SQL identifiers or owner keys.
import {createHash} from 'node:crypto';
import {verifySnapshot} from '../public/ledger-archive.js';
import {validDocument} from './flight-management.js';
import {normalize,qualTypes} from '../public/logbook-core.js';

export const hash=v=>createHash('sha256').update(JSON.stringify(v)).digest('hex');
const columns={
  batch:'id,label,created,rolled_back',
  document:'id,name,mime,content,digest,metadata,previous,created',
  qualification:'id,kind,issued,expiry,document_id,payload,batch,archived',
  flight:'id,number,registration,flown,started,ended,total_minutes,flight_ref,status,payload,document_id,batch',
  leg:'flight,seq,departure,arrival',
  measure:'flight,kind,amount',
  link:'kind,target,document_id',
  attestation:'id,entity,kind,actor,recorded,digest,statement',
  revision:'entity,actor,action,recorded,snapshot'
};
function reject(message,status=422){throw Object.assign(Error(message),{status});}

export async function snapshot({profile,query}){
  const tables={},manifest={profile:hash(profile)};
  for(const [table,fields] of Object.entries(columns)){
    const select=table==='document'?fields.replace('content',"replace(encode(content,'base64'),chr(10),'') AS content"):fields;
    // jsonb avoids JS Date conversion for local calendar dates.
    const rows=await query(`SELECT to_jsonb(t) AS data FROM (SELECT ${select}${table==='revision'?',seq':''}
      FROM pl_${table} WHERE owner_key=$1 ORDER BY ${({revision:'seq',link:'kind,target,document_id',leg:'flight,seq',measure:'flight,kind'})[table]||'id'}) t`);
    tables[table]=rows.map(r=>r.data);
    manifest[table]={count:rows.length,sha256:hash(tables[table])};
  }
  return {format:'NGA-ledger/2',created:new Date().toISOString(),profile,manifest,tables};
}

function validate(data){
  const {tables:t,profile}=data;
  if(typeof profile.name!=='string'||!profile.name.trim()||profile.name.length>200||
    !Number.isSafeInteger(profile.revision)||profile.revision<0||profile.revision>2147483645||
    !profile.settings||typeof profile.settings!=='object'||Array.isArray(profile.settings)||
    !Array.isArray(profile.settings.remind??[]))reject('Invalid archive profile.');
  if(profile.baseline&&(!['targets','spreads','discrepancies','expectedDocuments'].every(k=>Array.isArray(profile.baseline[k]))||
    profile.baseline.spreads.some(s=>!Number.isInteger(s.spread)||s.spread<1||s.spread>10000)))reject('Invalid audit baseline.');
  for(const d of t.document)if(!d.metadata||typeof d.name!=='string'||!validDocument(Buffer.from(d.content,'base64'),d.mime))reject('Invalid document bytes.');
  for(const row of t.flight){
    const f=row.payload;
    let clean;
    try{clean=normalize(f,row.status==='Confirmed');}catch{reject('Invalid archived flight.');}
    if(!['Draft','Confirmed','Void'].includes(row.status)||row.status!=='Void'&&f.status!==row.status||
      f.id!==row.id||f.date!==row.flown||f.number!==row.number||f.number!==clean.number||
      f.spread!==clean.spread||f.row!==clean.row||f.total!==row.total_minutes||f.registration!==row.registration||row.document_id!==(f.docId||null)||
      f.pilot.trim().toLowerCase()!==profile.name.trim().toLowerCase()||!f.utc)reject('Inconsistent archived flight.');
  }
  for(const q of t.qualification)if(q.payload.id!==q.id||q.document_id!==(q.payload.docId||null)||
    !qualTypes.includes(q.kind)||q.kind!==q.payload.type)reject('Inconsistent qualification.');
}

export async function recover({query,profile,req,audit,local,key}){
  // The target always comes from the authenticated session. Reject previews
  // left open across a sign-out, account switch or competing edit.
  if(!local&&(req.body?.owner!==hash(key)||req.body?.personalAccount!==true))
    reject('Confirm your own private pilot account before restoring.',403);
  const data=req.body.archive;
  try{await verifySnapshot(data);}catch{reject('Archive verification failed.');}
  const fingerprint=hash(data.manifest);
  const [prior]=await query('SELECT digest FROM pl_recovery WHERE owner_key=$1');
  if(prior?.digest===fingerprint)return {duplicate:true};
  const occupied=[...Object.keys(columns),'receipt'].map(table=>
    `SELECT 1 FROM pl_${table} WHERE owner_key=$1`).join(' UNION ALL ');
  if(prior||profile.revision||profile.baseline||(await query(occupied+' LIMIT 1')).length)
    reject('Only a fresh, empty logbook can receive a restore. No records changed.',409);
  try{validate(data);}catch(err){if(err.status)throw err;reject('Invalid archived record.');}
  const info={pilot:data.profile.name,created:data.created,manifest:data.manifest,fingerprint};
  if(req.path==='/recovery/preview')return info;
  if(req.body.confirm!==fingerprint)reject('Review this recovery first.');
  await query('UPDATE pl_pilot SET name=$2,revision=$3,settings=$4,baseline=$5 WHERE owner_key=$1',
    data.profile.name,data.profile.revision,JSON.stringify(data.profile.settings),JSON.stringify(data.profile.baseline));
  for(const [table,fields] of Object.entries(columns)){
    const rows=data.tables[table];
    if(!rows.length)continue;
    // PostgreSQL reassigns internal sequence numbers, retaining original order.
    // FK checks run at the end of each bulk insert, including version parents.
    const input=table==='document'?rows.map(r=>({...r,content:'\\x'+Buffer.from(r.content,'base64').toString('hex')})):rows;
    await query(`INSERT INTO pl_${table}(owner_key,${fields})
      SELECT $1,${fields} FROM jsonb_populate_recordset(NULL::pl_${table},$2::jsonb)`,JSON.stringify(input));
  }
  await query('INSERT INTO pl_recovery(owner_key,digest) VALUES($1,$2)',fingerprint);
  await audit(null,'Recovered archive',{...info,originalSequence:data.tables.revision.map(r=>r.seq)});
  return {restored:true};
}

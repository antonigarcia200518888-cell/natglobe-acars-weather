// Shared by browser, migration utility and clean-room restore tests. No network.
const encoder=new TextEncoder(),decoder=new TextDecoder('utf-8',{fatal:true});
const magic=encoder.encode('NGA-LB02');
export const archiveLimit=60*1024*1024;
function checkSize(n){if(n>archiveLimit)throw Error('Archive exceeds 60 MiB. No partial backup was created.');}
export function binary(base64){
  return Uint8Array.from(atob(base64),c=>c.charCodeAt(0));
}
export async function checksum(bytes){
  return Array.from(new Uint8Array(await crypto.subtle.digest('SHA-256',bytes)),b=>b.toString(16).padStart(2,'0')).join('');
}
export async function verifySnapshot(data){
  if(data?.format!=='NGA-ledger/2'||!data.profile?.name||!data.manifest||!Number.isFinite(Date.parse(data.created)))throw Error('Not a version 2 logbook archive.');
  for(const name of ['batch','document','qualification','flight','leg','measure','revision','link','attestation']){
    const rows=data.tables?.[name];
    if(!Array.isArray(rows)||data.manifest[name]?.count!==rows.length||
      await checksum(encoder.encode(JSON.stringify(rows)))!==data.manifest[name].sha256)throw Error('Damaged or incomplete table: '+name);
  }
  if(await checksum(encoder.encode(JSON.stringify(data.profile)))!==data.manifest.profile)throw Error('Profile checksum mismatch.');
  for(const doc of data.tables.document)if(await checksum(binary(doc.content))!==doc.digest)throw Error('Evidence checksum mismatch.');
  return data;
}
export async function derive(passphrase,salt){
  if(!crypto?.subtle||passphrase.length<14)throw Error('Use HTTPS or localhost and a separate passphrase of 14 or more characters.');
  const raw=await crypto.subtle.importKey('raw',encoder.encode(passphrase),'PBKDF2',false,['deriveKey']);
  return crypto.subtle.deriveKey({name:'PBKDF2',hash:'SHA-256',iterations:600000,salt},raw,{name:'AES-GCM',length:256},false,['encrypt','decrypt']);
}
export async function seal(data,key,salt){
  const payload=encoder.encode(JSON.stringify(data));
  checkSize(payload.length+52);
  const iv=crypto.getRandomValues(new Uint8Array(12));
  const result=new Uint8Array(payload.length+52);
  result.set(magic);result.set(salt,8);result.set(iv,24);
  result.set(new Uint8Array(await crypto.subtle.encrypt({name:'AES-GCM',iv,additionalData:result.slice(0,36)},key,payload)),36);
  return result;
}
export async function createArchive(data,password){
  const salt=crypto.getRandomValues(new Uint8Array(16));
  return seal(await verifySnapshot(data),await derive(password,salt),salt);
}
export async function unseal(bytes,password){
  checkSize(bytes.length);
  if(bytes.length<52||!magic.every((b,i)=>bytes[i]===b))throw Error('Not a NatGlobe v2 archive.');
  const salt=bytes.slice(8,24),key=await derive(password,salt);
  let plain;
  try{
    plain=await crypto.subtle.decrypt({name:'AES-GCM',iv:bytes.slice(24,36),additionalData:bytes.slice(0,36)},key,bytes.slice(36));
  }catch{throw Error('Wrong passphrase or damaged archive. Nothing changed.');}
  return {data:JSON.parse(decoder.decode(plain)),key,salt};
}
export async function openArchive(bytes,password){
  return verifySnapshot((await unseal(bytes,password)).data);
}

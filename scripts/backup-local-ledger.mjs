import {randomBytes} from 'node:crypto';
import {writeFile,readFile} from 'node:fs/promises';
import {relative,isAbsolute} from 'node:path';
import {isolated} from './ledger-local-store.mjs';
import {createArchive,openArchive} from '../public/ledger-archive.js';
import {stats,hh} from '../public/logbook-core.js';

const [destination,keyFile]=process.argv.slice(2);
const dir=process.env.NGA_LEDGER_DIR;
for(const target of [dir,destination,keyFile]){
  if(!target||!isAbsolute(target)||!relative(process.cwd(),target).startsWith('..'))throw Error('Use absolute paths outside this repository.');
}
const source=await isolated(dir,call=>call('/archive'));
if(!source.tables.flight.length)throw Error('Empty source.');
const pass=randomBytes(32).toString('base64url');
const bytes=await createArchive(source,pass);
const safe={flag:'wx',mode:0o600};
await writeFile(keyFile,pass,safe);
await writeFile(destination,bytes,safe);
const archive=await openArchive(await readFile(destination),await readFile(keyFile,'utf8'));
await isolated(null,async call=>{
  const {fingerprint}=await call('/recovery/preview',{archive,revision:0});
  await call('/recovery/restore',{archive,revision:0,confirm:fingerprint});
  const state=await call();
  const result=await call('/recovery/restore',{archive,revision:state.revision,confirm:fingerprint});
  const check=await call('/archive');
  for(const key of Object.keys(source.tables)){
    if(key!=='revision'&&check.manifest[key].sha256!==source.manifest[key].sha256)throw Error('Recovery failed: '+key);
  }
  if(!result.duplicate||check.tables.revision.length!==source.tables.revision.length+1)throw Error('Restore check failed.');
  console.log({flights:state.flights.length,total:hh(stats(state.flights).total),originals:state.documents.length,
    qualifications:state.qualifications.length,originalRevisions:source.tables.revision.length,repeatBlocked:result.duplicate});
});

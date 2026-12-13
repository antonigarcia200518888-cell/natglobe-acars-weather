import {readFile} from 'node:fs/promises';
import {isolated} from './ledger-local-store.mjs';
import {stats,hh,currency} from '../public/logbook-core.js';

const {NGA_LEDGER_DIR:dir,PILOT_LEDGER_TRANSFER:source}=process.env;
if(!dir||!source||!source.endsWith('.json'))throw Error('Provide a separate local ledger directory and reviewed transfer JSON.');
const data=JSON.parse(await readFile(source,'utf8'));
await isolated(dir,async call=>{
  let state=await call();
  const name=data.baseline.pilot;
  if(!state.revision){
    await call('/settings',{revision:0,name,remind:[90,60,30,14,7],notes:{}});
    state=await call();
  }
  if(state.name!==name)throw Error('Different pilot.');
  const flights=[],originals=[];
  data.flights.forEach((row,i)=>{
    if(!state.flights.some(r=>r.number===row.number)){
      flights.push(row);
      originals.push(data.originals?.[i]||row);
    }
  });
  if(flights.length)await call('/import',{revision:state.revision,flights,originals,baseline:data.baseline,
    qualifications:data.qualifications,label:'Reviewed historical transcription · working estimates'});
  const result=await call(),s=stats(result.flights);
  console.log({imported:flights.length,skipped:data.flights.length-flights.length,confirmed:s.flights,
    time:hh(s.total),pic:hh(s.pic),dual:hh(s.dual),qualifications:result.qualifications.length,
    recorded:currency(result.flights,result.qualifications,data.baseline.auditDate).results.map(r=>r.recorded)});
});

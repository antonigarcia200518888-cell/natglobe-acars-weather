// The only persisted payload is authenticated ciphertext. Never store the key.
import {seal,unseal,derive,binary} from './ledger-archive.js';
import {normalize,conflict} from './logbook-core.js';

async function store(next,expected){
  const db=await new Promise((ok,no)=>{
    const r=indexedDB.open('nga-logbook-encrypted',1);
    r.onupgradeneeded=()=>r.result.createObjectStore('vault');
    r.onerror=()=>no(r.error);r.onsuccess=()=>ok(r.result);
  });
  try{
    return await new Promise((ok,no)=>{
      const tx=db.transaction('vault',next?'readwrite':'readonly');
      const table=tx.objectStore('vault'),r=table.get('cache');
      let value;
      tx.oncomplete=()=>ok(value);
      tx.onabort=()=>no(tx.error||Error('Another tab changed this copy. Reopen before editing.'));
      r.onsuccess=()=>{
        value=r.result;
        if(!next)return;
        if(value?.version!==expected)return tx.abort();
        value={bytes:next,version:crypto.randomUUID()};
        table.put(value,'cache');
      };
    });
  }finally{db.close();}
}
export async function provision(state,archive,password){
  if(archive.profile.revision!==state.revision)throw Error('Refresh the ledger before downloading.');
  const existing=await store();
  const salt=crypto.getRandomValues(new Uint8Array(16));
  const key=await derive(password,salt);
  if(existing){
    const {data}=await unseal(existing.bytes,password);
    if(data.state.owner!==state.owner||data.queue.length)throw Error('Different pilot or pending drafts. Open the existing offline copy first.');
  }
  const docs=Object.fromEntries(archive.tables.document.map(d=>[d.id,d.content]));
  const bytes=await seal({state,docs,audit:archive.tables.revision,queue:[],created:archive.created},key,salt);
  await store(bytes,existing?.version);
}

export async function unlockCopy(password){
  const stored=await store();
  if(!stored)throw Error('No downloaded logbook. Connect, open Import & export and download an offline copy first.');
  const {data,key,salt}=await unseal(stored.bytes,password);
  let current=data,version=stored.version,writing=false;
  async function commit(next){
    const encrypted=await seal(next,key,salt);
    version=(await store(encrypted,version)).version;
    current=next;
  }
  function display(){
    const flights=current.state.flights.slice();
    for(const item of current.queue){
      const f={...item.record,id:item.record.id||item.requestId,status:'Draft',queued:true};
      const index=flights.findIndex(r=>r.id===f.id);
      if(index===-1)flights.push(f);else flights[index]=f;
    }
    return {...current.state,flights};
  }
  async function exclusive(action){
    if(writing)throw Error('Saving is in progress. Try again in a moment.');
    writing=true;
    try{return await action();}finally{writing=false;}
  }
  return {
    display,get created(){return current.created;},get count(){return current.queue.length;},
    document:id=>binary(current.docs[id]),audit:()=>current.audit,
    save:raw=>exclusive(async()=>{
      const rows=display().flights;
      const previous=current.queue.find(item=>(item.record.id||item.requestId)===raw.id);
      if(previous?.attempted)throw Error('This draft may already have reached the server. Retry sync before editing.');
      if(raw.id&&rows.find(f=>f.id===raw.id)?.status!=='Draft')throw Error('Only drafts can be edited offline.');
      const record=normalize(raw,false);
      if(raw.id&&!previous)record.id=raw.id;
      if(previous?.record.id)record.id=previous.record.id;
      const requestId=previous?.requestId||crypto.randomUUID();
      if(record.pilot!==current.state.name)throw Error('Use the downloaded pilot profile.');
      for(const row of rows)if(row.id!==raw.id&&conflict(record,row))throw Error('Potential duplicate: check flight #'+row.number);
      const queue=current.queue.filter(item=>item!==previous);
      await commit({...current,queue:[...queue,{record,requestId}]});
    }),

    sync:send=>exclusive(async()=>{
      while(current.queue.length){
        const [item,...rest]=current.queue;
        if(!item.attempted)await commit({...current,queue:[{...item,attempted:true},...rest]});
        const {owner,revision,flights}=current.state;
        let saved;
        try{
          saved=await send('/flight',{owner,revision,record:item.record,requestId:item.requestId,confirm:false});
        }catch(error){
          // A definite rejection is editable. Ambiguous failures keep the same
          // replay token until the server can confirm whether it committed.
          if([409,422].includes(error.status))await commit({...current,queue:[{...item,attempted:false},...rest]});
          throw error;
        }
        if(!saved.id||saved.status!=='Draft')throw Error('Missing server acknowledgement.');
        await commit({...current,queue:rest,state:{...current.state,revision:revision+1,
          flights:[...flights.filter(f=>f.id!==saved.id),saved]}});
      }
    }),
    async rebase(latest){
      if(writing||current.queue.some(q=>q.attempted)||latest.owner!==current.state.owner)throw Error('Resolve pending transmissions with the original pilot first.');
      for(const {record} of current.queue){
        const original=current.state.flights.find(f=>f.id===record.id);
        const remote=latest.flights.find(f=>f.id===record.id);
        if(record.id&&JSON.stringify(original)!==JSON.stringify(remote))throw Error('The saved draft was also edited elsewhere. Export the queued draft for manual comparison.');
        if(latest.flights.some(row=>conflict(record,row)))throw Error('A flight conflicts with this draft. Review both records before retrying.');
      }
      await exclusive(()=>commit({...current,state:latest}));
    },
    pending:()=>current.queue.map(q=>q.record)
  };
}

// Local migration only. No production connection, static server, or remote airport lookup.
import {mkdir} from 'node:fs/promises';
import {resolve,relative,isAbsolute} from 'node:path';
import {randomUUID} from 'node:crypto';
import {PGlite} from '@electric-sql/pglite';
import express from 'express';
import {mountLedger} from '../lib/pilot-ledger.js';
import {airports} from '../data/airports.js';


export async function isolated(dir,operation,{atomic=false}={}){
  if(dir){
    const rel=relative(process.cwd(),resolve(dir));
    if(!rel.startsWith('..')&&!isAbsolute(rel))throw Error('Keep private data outside the repository.');
    await mkdir(dir,{recursive:true,mode:0o700});
  }
  const db=new PGlite(dir||'memory://'),token=randomUUID(),app=express();
  const auth=(req,res,next)=>req.get('Authorization')===token?next():res.sendStatus(401);
  let connection=db;
  mountLedger(app,{auth,crew:auth,owner:()=>({name:'LOCAL PILOT',key:'COMMANDER|LOCAL PILOT'}),
    local:true,pool:()=>connection,catalogue:async()=>airports,verifyCode:(_,value)=>value===token});
  const server=await new Promise(ok=>{const s=app.listen(0,'127.0.0.1',()=>ok(s));});
  try{
    async function call(path='',data,expected=200){
      const response=await fetch('http://127.0.0.1:'+server.address().port+'/api/pilot-ledger'+path,{
        method:data?'POST':'GET',headers:{Authorization:token,'X-NGA-Ledger':'1','Content-Type':'application/json'},body:JSON.stringify(data)
      });
      const value=await response.json();
      if(response.status!==expected)throw Error(path+': '+response.status+' '+(value.error||'Unexpected response'));
      return value;
    }
    if(atomic)return await db.transaction(async tx=>{
      connection={transaction:fn=>fn(tx)};
      return operation(call,token);
    });
    return await operation(call,token);
  }finally{server.close();await db.close();}
}

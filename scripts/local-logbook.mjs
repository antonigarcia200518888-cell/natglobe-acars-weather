// Standalone development entry point for the existing EFB, not a second application.
// The OS account controls access to the database. Do not use on a shared machine.
import {randomBytes} from 'node:crypto';
import {homedir} from 'node:os';
import path from 'node:path';
import {mkdir} from 'node:fs/promises';
const dir=process.env.NGA_LEDGER_DIR||path.join(process.env.LOCALAPPDATA||path.join(homedir(),'.local','share'),'NatGlobe','pilot-ledger-v1');
await mkdir(dir,{recursive:true,mode:0o700});
const code=randomBytes(8).toString('hex').toUpperCase();
for(const k of Object.keys(process.env))if(/^PILOT_(SECONDARY|DISPATCH|VIEWER)_CODE$/.test(k))delete process.env[k];
Object.assign(process.env,{PORT:'3149',DATABASE_URL:'',NODE_ENV:'development',NGA_LOCAL_LEDGER:'1',
  PILOT_ACCESS_CODE:code,PILOT_SESSION_SECRET:randomBytes(32).toString('hex'),PILOT_COMMANDER_NAME:'LOCAL PILOT',
  PUBLIC_SITE_URL:'http://127.0.0.1:3149',NGA_LEDGER_DIR:dir});
console.log('Local Pilot Ops: http://127.0.0.1:3149/booking-ops#logbook');
console.log('Temporary access code for this run:',code);
console.log('Only the personal ledger persists here:',dir);
await import('../server.js');

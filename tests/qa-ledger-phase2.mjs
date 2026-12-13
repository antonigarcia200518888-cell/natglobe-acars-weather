// Opt-in local regression. Uses an isolated in-memory database; never configure production credentials.
import {createRequire} from 'node:module';
import {spawn} from 'node:child_process';
import {randomUUID} from 'node:crypto';
import {once} from 'node:events';
import {PDFDocument} from 'pdf-lib';
import assert from 'node:assert/strict';
import fs from 'node:fs/promises';
import path from 'node:path';
const {chromium}=createRequire(import.meta.url)(process.env.PILOT_QA_PLAYWRIGHT);
const dir=process.env.PILOT_QA_SCREENSHOTS,file=process.env.PILOT_LEDGER_TRANSFER;
import {isolated} from '../scripts/ledger-local-store.mjs';
import {createArchive} from '../public/ledger-archive.js';
const archive=await isolated(process.env.NGA_LEDGER_DIR,call=>call('/archive'));
const password=randomUUID();
const bytes=await createArchive(archive,password);
const base='http://127.0.0.1:3149',code=randomUUID();
const server=spawn(process.execPath,['server.js'],{env:{...process.env,PORT:'3149',NODE_ENV:'development',DATABASE_URL:'',NGA_LEDGER_DIR:'',NGA_LOCAL_LEDGER:'1',PILOT_ACCESS_CODE:code,PILOT_SESSION_SECRET:randomUUID(),PUBLIC_SITE_URL:base},stdio:['ignore','pipe','inherit']});
let browser;
try{
  await once(server.stdout,'data');
  browser=await chromium.launch({channel:'chrome',headless:true});
  const context=await browser.newContext({viewport:{width:1194,height:834},serviceWorkers:'allow'});
  const p=await context.newPage(),errors=[];
  p.setDefaultTimeout(15000);
  p.on('pageerror',err=>errors.push(err.message));
  p.on('dialog',d=>d.accept());
  p.on('response',async r=>{if(r.url().includes('pilot-ledger')&&r.status()>=400)console.log(r.status(),'API response');});
  await context.route('**/*',r=>r.request().url().startsWith(base)?r.continue():r.abort());
  await p.goto(base+'/booking-ops#logbook',{waitUntil:'domcontentloaded'});
  await p.locator('.nga-splash').waitFor();
  await p.locator('#code').fill(code);
  const switchTabs=()=>p.evaluate(()=>{
    for(const hidden of [true,false]){
      Object.defineProperty(document,'hidden',{value:hidden,configurable:true});
      document.dispatchEvent(new Event('visibilitychange'));
    }
    delete document.hidden;
    return !!document.querySelector('.nga-startup,.pilot-session-lock[open]');
  });
  assert.equal(await switchTabs(),false);
  await p.locator('#loginForm button').click();
  await p.waitForURL(/entry=map.*#logbook$/);
  const q=s=>p.locator('#pilotLedger '+s);
  const click=k=>q('[data-cmd="'+k+'"]').first().click();
  const view=v=>q('select[name=lbNavigate]').selectOption(v);
  const shot=async n=>{
    await p.locator('.efb-content').evaluate(el=>el.scrollTop=0);
    await p.screenshot({path:path.join(dir,n+'.png'),animations:'disabled'});
    assert.ok(await p.evaluate(()=>document.documentElement.scrollWidth<=innerWidth+1&&document.getElementById('pilotLedger').getBoundingClientRect().right<=innerWidth+1));
  };
  await p.waitForFunction(()=>document.body.dataset.appWorkspace==='logbook'&&!window.NGAPilotLock.locked);
  assert.equal(await switchTabs(),false);

  if(process.argv.includes('--reports')){
    await click('go:stats');
    await q('[data-cmd="go:stats"]').waitFor();
    assert.match(await q('.lb-card h3').first().innerText(),/No confirmed flights/);
    await shot('empty-stats');
  }
  await view('transfer');
  await q('#lb-recover [type=file]').setInputFiles({name:'Recovery.nga',buffer:Buffer.from(bytes),mimeType:'application/octet-stream'});
  await q('#lb-recover [type=password]').fill(password);
  await q('#lb-recover button').click();
  await click('restore');
  await q('.lb-hero').filter({hasText:'68:00'}).waitFor();
  if(process.argv.includes('--reports')){
    await click('go:stats');
    assert.match(await q('.lb-headline').innerText(),/68:00/);
    for(const [width,height,theme] of [[1194,834,'night'],[834,1194,'day'],[1024,768,'day'],[390,844,'night']]){
      await p.setViewportSize({width,height});
      await p.evaluate(t=>document.documentElement.dataset.efbTheme=t,theme);
      await shot('stats-'+width);
      await click('go:currency');
      assert.equal(await q('.lb-passengers .lb-card').count(),2);
      assert.equal(await q('[name=faaClass]').count(),0);
      await shot('recency-'+width);
      await click('go:stats');
    }
    await p.setViewportSize({width:1194,height:834});
    await click('measure:landings');
    await q('.lb-columns button:not(:disabled)').last().click();
    await p.locator('.lb-dialog [data-cmd^="edit:"]').first().click();
    await click('back');
    assert.equal(await q('[data-cmd="measure:landings"][aria-pressed=true]').count(),1);
    for(const v of ['routes','events','figures','activity'])await click('report:'+v);
    await q('[name=lbPeriod]').selectOption('Last 90 days');
    await click('go:currency');
    await q('[name=includeFAA]').click();
    await q('#lb-currency summary').click();
    await q('[name=faaClass]').waitFor();
    assert.equal(await q('.lb-passengers .lb-card').count(),4);
    await click('go:overview');await click('go:currency');
    assert.equal(await q('[name=includeFAA]').isChecked(),true);
    await q('[name=includeFAA]').click();
    assert.equal(await q('.lb-passengers .lb-card').count(),2);
    assert.deepEqual(errors,[]);
    console.log('Report views, chart drill-down, return navigation, EASA and FAA checks passed');
  }else{
  await shot('overview');
  await click('go:book');
  const ids=new Set();
  for(let n=1;n<=5;n++){
    await q('[name=lbPage]').selectOption(String(n));
    const a=await q('.lb-sheet:first-child [data-cmd^="edit:"]').evaluateAll(rows=>rows.map(r=>r.dataset.cmd));
    assert.equal(a.length,n===5?9:18);
    a.forEach(id=>ids.add(id));
    if(n===4){
      await q('[data-cmd^="doc:"]').first().click();
      await p.waitForFunction(()=>document.querySelector('.lb-dialog img')?.naturalWidth>0);
      await shot('original');
      await p.locator('.lb-dialog button').first().click();
      await click('full');await click('fit');await shot('spread-4-ipad');await click('full');await click('resetZoom');
    }
  }
  assert.equal(ids.size,81);
  await q('[aria-label="Review flight 78"]').first().click();
  assert.match(await q('[name=on]').inputValue(),/20:35/);
  await view('audit');await shot('audit');
  await view('currency');await q('[name=date]').fill('2026-12-13');await q('#lb-currency button').click();await shot('currency');
  await view('stats');await shot('statistics');
  await p.setViewportSize({width:1500,height:1000});await view('history');
  assert.equal(await q('.lb-list button').count(),81);await shot('history-desktop');
  await view('transfer');
  await p.evaluate(()=>{window.print=()=>{};});
  await click('export:All spreads');
  await p.emulateMedia({media:'print'});
  assert.equal(await p.locator('#lb-print article:visible').count(),5);
  const pdf=await p.pdf({preferCSSPageSize:true,printBackground:true,path:path.join(dir,'Logbook-81.pdf')});
  assert.equal((await PDFDocument.load(pdf)).getPageCount(),5);
  await p.emulateMedia({media:'screen'});
  await p.evaluate(()=>window.dispatchEvent(new Event('afterprint')));
  for(const [width,height] of [[834,1194],[390,844]]){
    await p.setViewportSize({width,height});
    await view('overview');await shot('overview-'+width);
    await view('book');await click('side:left');await click('fit');await shot('book-'+width);
  }
  await p.setViewportSize({width:1194,height:834});
  console.log('All 81 clickable rows and original preview checked');

  await view('transfer');
  await p.waitForFunction(()=>navigator.serviceWorker.controller);
  await q('#lb-secure [name=passphrase]').fill(password);
  await q('#lb-secure [name=repeat]').fill(password);
  await q('#lb-secure [value=device]').click();
  await q('[role=status]').filter({hasText:'device copy saved'}).waitFor();
  await context.setOffline(true);
  await p.goto(base+'/pilot-fieldbook.html');
  const unlock=async()=>{
    await q('[name=passphrase]').fill(password);
    await q('#lb-unseal button').click();
    await q('.lb-hero').filter({hasText:'68:00'}).waitFor();
  };
  await unlock();await view('history');assert.equal(await q('.lb-list button').count(),81);
  await view('documents');await click(await q('[data-cmd^="doc:"]').first().getAttribute('data-cmd'));
  await p.waitForFunction(()=>document.querySelector('.lb-dialog img')?.naturalWidth>0);
  await p.locator('.lb-dialog button').first().click();
  await view('add');await q('input[name=registration]').fill('QA-DRAFT');
  await q('[value=draft]').click();
  await q('#lb-state').filter({hasText:'1 unsent'}).waitFor();
  await p.reload();await unlock();
  await q('.lb-list button').filter({hasText:'QA-DRAFT'}).first().click();
  await q('input[name=model]').fill('Offline update');
  await q('[value=draft]').click();await q('#lb-state').filter({hasText:'1 unsent'}).waitFor();
  await shot('offline');
  await context.setOffline(false);
  await q('#lb-state').filter({hasText:'0 unsent'}).waitFor();
  const after=await (await context.request.get(base+'/api/pilot-ledger')).json();
  assert.equal(after.flights.length,82);
  assert.equal(after.flights.filter(f=>f.status==='Draft'&&f.model==='Offline update').length,1);
  assert.deepEqual(errors,[]);
  console.log('Offline copy, photo, draft edit after reload and automatic sync checked');
  }
}finally{await browser?.close();server.kill();}

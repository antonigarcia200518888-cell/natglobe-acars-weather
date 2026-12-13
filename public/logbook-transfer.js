import {flat,hh,durationKeys} from './logbook-core.js';
import {zipSync,unzipSync,strToU8,strFromU8} from '/vendor/ledger-zip.js';
export const esc=x=>String(x??'').replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'})[c]);
export function download(name,data,type){
  const a=document.createElement('a');
  a.href=URL.createObjectURL(new Blob([data],{type}));a.download=name;
  document.body.append(a);a.click();a.remove();setTimeout(()=>URL.revokeObjectURL(a.href),60000);
}
export function csv(text){
  const rows=[];let row=[],s='',quoted=false;
  for(let i=0;i<text.length;i++){
    const c=text[i];
    if(c==='"'&&quoted&&text[i+1]==='"'){s+='"';i++;}
    else if(c==='"')quoted=!quoted;
    else if(!quoted&&c===','){row.push(s);s='';}
    else if(!quoted&&(c==='\n'||c==='\r')){row.push(s);rows.push(row);s='';row=[];if(c==='\r'&&text[i+1]==='\n')i++;}
    else s+=c;
  }
  if(quoted)throw Error('Unclosed quote in CSV.');
  if(row.length||s)rows.push([...row,s]);
  return rows;
}
const col=n=>n<26?String.fromCharCode(65+n):col(Math.floor(n/26)-1)+col(n%26);
const ns='http://schemas.openxmlformats.org/';
const xml='<?xml version="1.0" encoding="UTF-8" standalone="yes"?>';
function excel(rows){
  const book=ns+'spreadsheetml/2006/main',rel=ns+'officeDocument/2006/relationships';
  const types='application/vnd.openxmlformats-officedocument.spreadsheetml.';
  const link=(type,path)=>'<Relationships xmlns="'+ns+'package/2006/relationships"><Relationship Id="rId1" Type="'+rel+'/'+type+'" Target="'+path+'"/></Relationships>';
  const entries={
    '[Content_Types].xml':'<Types xmlns="'+ns+'package/2006/content-types"><Default Extension="rels" ContentType="application/vnd.openxmlformats-package.relationships+xml"/><Default Extension="xml" ContentType="application/xml"/><Override PartName="/xl/workbook.xml" ContentType="'+types+'sheet.main+xml"/><Override PartName="/xl/worksheets/sheet1.xml" ContentType="'+types+'worksheet+xml"/></Types>',
    '_rels/.rels':link('officeDocument','xl/workbook.xml'),
    'xl/workbook.xml':'<workbook xmlns="'+book+'" xmlns:r="'+rel+'"><sheets><sheet name="Flights" sheetId="1" r:id="rId1"/></sheets></workbook>',
    'xl/_rels/workbook.xml.rels':link('worksheet','worksheets/sheet1.xml'),
    'xl/worksheets/sheet1.xml':'<worksheet xmlns="'+book+'"><sheetViews><sheetView workbookViewId="0"><pane ySplit="1" topLeftCell="A2" state="frozen"/></sheetView></sheetViews><cols><col min="1" max="'+rows[0].length+'" width="25" customWidth="1"/></cols><sheetData>'+
      rows.map((r,i)=>'<row r="'+(i+1)+'">'+r.map((v,j)=>'<c r="'+col(j)+(i+1)+'" '+(typeof v==='number'?'t="n"><v>'+v+'</v>':'t="inlineStr"><is><t>'+esc(v)+'</t></is>')+'</c>').join('')+'</row>').join('')+'</sheetData></worksheet>'
  };
  return zipSync(Object.fromEntries(Object.entries(entries).map(([k,v])=>[k,strToU8(xml+v)])));
}
export function sheet(rows,format,created){
  const keys=[...Object.keys(flat),'flightId','status','created','decimalHours'];
  const matrix=[keys,...rows.map(f=>keys.map(k=>k==='created'?created:k==='decimalHours'?f.total==null?'':+(f.total/60).toFixed(2):durationKeys.includes(k)&&f[k]!=null?hh(f[k]):f[k]??''))];
  if(format==='xlsx')download('Pilot-'+created+'.xlsx',excel(matrix),'application/vnd.openxmlformats-officedocument.spreadsheetml.sheet');
  else download('Pilot-'+created+'.csv','\uFEFF'+matrix.map(r=>r.map(v=>'"'+String(v).replace(/^(?=\s*[=+@-])/,"'").replaceAll('"','""')+'"').join(',')).join('\r\n'),'text/csv');
}
function readExcel(bytes){
  let limit=12000000;
  const files=unzipSync(bytes,{filter:f=>{
    if(!/^xl\/(sharedStrings|worksheets\/sheet1)\.xml$/.test(f.name))return false;
    if((limit-=f.originalSize)<0||f.originalSize>Math.max(f.size*200,50000))throw Error('Workbook too large.');
    return true;
  }});
  const read=(name,tag)=>{
    if(!files[name])return [];
    const source=strFromU8(files[name]);
    if(/<!DOCTYPE|<!ENTITY/i.test(source))throw Error('Unsupported workbook XML.');
    const doc=new DOMParser().parseFromString(source,'application/xml');
    if(doc.querySelector('parsererror'))throw Error('Unreadable workbook.');
    return [...doc.getElementsByTagNameNS('*',tag)];
  };
  const shared=read('xl/sharedStrings.xml','si').map(el=>el.textContent);
  return read('xl/worksheets/sheet1.xml','row').map(row=>{
    const values=[];
    for(const c of row.children){
      const key=c.getAttribute('r')?.match(/^[A-Z]+/)?.[0];
      const i=key?[...key].reduce((n,ch)=>n*26+ch.charCodeAt(0)-64,0)-1:values.length;
      if(i>200)throw Error('More than 200 columns.');
      const t=c.getAttribute('t'),v=c.querySelector('v')?.textContent;
      values[i]=t==='s'?shared[+v]:t==='inlineStr'?c.textContent:v;
    }
    return values;
  });
}
export async function readTransfer(file){
  if(!file||file.size>5000000)throw Error('Select a file up to 5 MB.');
  if(/\.json$/i.test(file.name)){
    const o=JSON.parse(await file.text());
    return Array.isArray(o)?{flights:o}:o;
  }
  const [header,...body]=(/\.xlsx$/i.test(file.name)?readExcel(new Uint8Array(await file.arrayBuffer())):csv(await file.text())).filter(r=>r.some(Boolean));
  if(!header||!body.length)throw Error('No data rows. Use the first worksheet or comma-separated UTF-8.');
  const columns=Array.from(header,(v,i)=>String(v||'Column '+(i+1)).trim());
  if(new Set(columns).size!==columns.length)throw Error('Name each source column uniquely.');
  return {flights:body.map(r=>Object.fromEntries(columns.map((k,i)=>[k,r[i]??''])))};
}
export function mapTransfer(rows,mapping){
  return rows.map(raw=>{
    const f={};
    for(const [key,dest] of Object.entries(mapping)){
      if(!dest)continue;
      let v=raw[key];
      if(v&&/^\d{5}(\.\d+)?$/.test(v)&&['date','out','off','on','in'].includes(dest))v=new Date(Math.round((Number(v)-25569)*1440)*60000).toISOString().slice(0,dest==='date'?10:16);
      if(v&&/^\d{2}\/\d{2}\/\d{4}$/.test(v)&&dest==='date')v=v.split('/').reverse().join('-');
      f[dest]=v;
    }
    for(const key of ['out','off','on','in']){
      if(/^0?\.\d+$/.test(f[key]))f[key]=new Date(Math.round(Number(f[key])*1440)*60000).toISOString().slice(11,16);
      if(/^\d\d:\d\d$/.test(f[key]))f[key]=f.date+'T'+f[key];
    }
    return f;
  });
}
export async function vaultArchive(docs,api,audit){
  const entries={'manifest.json':strToU8(JSON.stringify({documents:docs,audit},null,2))};
  for(const d of docs){
    const r=await fetch(api+'/documents/'+d.id,{cache:'no-store'});
    if(!r.ok)throw Error('Vault export interrupted.');
    entries[d.id+'-'+d.name.replace(/[^a-zA-Z0-9._-]/g,'_')]=new Uint8Array(await r.arrayBuffer());
  }
  download('Private-vault.zip',zipSync(entries,{level:0}),'application/zip');
}

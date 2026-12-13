import {pageTotals,hh} from './logbook-core.js';
import {esc} from './logbook-transfer.js';
const left=[
  ['1 · Date',['DD/MM/YYYY','date',80]],['2 · Departure',['Place','from',46],['UTC','out',45]],['3 · Arrival',['Place','to',46],['UTC','in',45]],
  ['4 · Aircraft',['Make / model / variant','model',122],['Reg.','registration',64]],
  ['5 · Single pilot',['SE','se',53,true],['ME','me',53,true]],['5 · MP',['Time','mp',53,true]],['6 · Total',['Flight','total',53,true]],
  ['7 · PIC',['Name','picName',97]],['8 · T/O',['D','dayTO',30],['N','nightTO',30]],['8 · LDG',['D','dayLD',30],['N','nightLD',30]]
];
const right=[
  ['9 · Conditions',['Night','night',56,true],['IFR','ifr',56,true]],
  ['10 · Pilot function',['PIC','pic',56,true],['Co-pilot','sic',56,true],['Dual','dual',56,true],['FI','instructor',56,true]],
  ['11 · Training device',['Date','simDate',77],['Type','device',85],['Session','sim',56,true]],
  ['12 · Remarks & endorsements',['Instrument · actual / simulated','remarks',260]]
];
const display=d=>d?.split('-').reverse().join('/');
const width=c=>c[3]?2:1;
function cells(col,v,mark=''){
  const str=v==null?'':esc(v);
  if(!col[3])return '<td '+mark+' title="'+str+'">'+str+'</td>';
  return (v==null?['','']:hh(v).split(':')).map((n,i)=>'<td '+mark+' class="'+(i?'lb-min':'lb-hour')+'">'+n+'</td>').join('');
}
function table(schema,n,slots,totals){
  const cols=schema.flatMap(g=>g.slice(1));
  function line(f,j){
    const no=(n-1)*18+j+1;
    let data={};
    if(f){
      const notes=[f.remarks,f.endorsement,f.actual>0?'Actual '+hh(f.actual):'',f.hood>0&&!/hood\s+\d+:\d+/i.test(f.remarks)?'Hood '+hh(f.hood):'',f.evidence!=='Verified'?f.evidence:''].filter(Boolean).join(' · ');
      data=f.kind==='Simulator'?{simDate:display(f.date),device:f.model,sim:f.total,remarks:notes}:
        {...f,remarks:notes,date:display(f.date),picName:f.picName||'—',
          out:f.utc.out?.slice(11,16)||(f.writtenOut?f.writtenOut+'*':''),
          in:f.utc.in?.slice(11,16)||(f.writtenIn?f.writtenIn+'*':''),[f.engine.toLowerCase()]:f.total};
    }
    const key=f?'edit:'+f.id:'new:'+no;
    return '<tr data-cmd="'+key+'" data-mark="'+(f?f.evidence==='Estimated'||f.warnings?.length?'estimate':f.evidence==='Reviewed'?'review':f.evidence==='Provisional'?'unresolved':'done':'missing')+'" role="button" tabindex="0" aria-label="'+(f?'Review':'Enter')+' flight '+no+'"><th>'+no+'</th>'+
      cols.map(c=>cells(c,data[c[1]],['out','in'].includes(c[1])?'data-clock':'')).join('')+'</tr>';
  }
  const span=schema===left?7:0;
  const foot=totals.map((s,i)=>{
    const label=['TOTAL THIS PAGE','TOTAL FROM PREVIOUS PAGES','TOTAL TIME'][i];
    return '<tr><th colspan="'+(1+span)+'">'+(span?label:i+1)+'</th>'+cols.slice(span).map(c=>cells(c,c[1]==='remarks'?label:c[1]==='picName'?'':s[c[1]])).join('')+'</tr>';
  }).join('');
  return '<table class="lb-sheet" style="--sheet-width:'+(cols.reduce((n,c)=>n+c[2],0)+38)+'px"><colgroup><col style="width:4%">'+
    cols.map(c=>Array(width(c)).fill('<col style="width:'+(c[2]/width(c)/9.3)+'%">').join('')).join('')+'</colgroup><thead><tr><th rowspan="3">#</th>'+
    schema.map(([title,...cs])=>'<th colspan="'+cs.reduce((n,c)=>n+width(c),0)+'">'+title+'</th>').join('')+'</tr><tr>'+
    cols.map(c=>'<th '+(c[3]?'colspan="2"':'rowspan="2"')+'>'+c[0]+'</th>').join('')+'</tr><tr>'+
    cols.filter(c=>c[3]).map(()=>'<th>H</th><th>M</th>').join('')+'</tr></thead><tbody>'+Array.from({length:18},(_,j)=>line(slots[j+1],j)).join('')+'</tbody><tfoot>'+foot+'</tfoot></table>';
}
export function spread(list,n,name,side='both'){
  const rows=list.filter(f=>f.status==='Confirmed'&&f.kind!=='Drone');
  const slots=Object.fromEntries(rows.filter(f=>f.spread===n).map(f=>[f.row,f]));
  const totals=pageTotals(rows,n);
  return '<article class="lb-spread"><header><b>'+esc(name)+'</b><span>Personal flying record &nbsp; / &nbsp; '+String(n).padStart(2,'0')+'</span></header><div class="lb-pages">'+
    (side==='right'?'':table(left,n,slots,totals))+(side==='left'?'':table(right,n,slots,totals))+
    '</div><footer><span>UTC · H : M · * Written clock only, block time unresolved · Blank = unknown or unused</span><span>I certify these entries are correct. &nbsp; Pilot __________________ &nbsp; Date __________</span><span>Instructor / reference __________________</span></footer></article>';
}
export function printHTML(title,content,created){
  const section=document.createElement('section');section.id='lb-print';
  section.innerHTML='<header>'+esc(title)+' · Created '+esc(created)+' UTC · Working record, not proof of privileges</header>'+content;
  document.querySelector('#lb-print')?.remove();document.body.append(section);
  window.addEventListener('afterprint',()=>section.remove(),{once:true});
  window.print();
}

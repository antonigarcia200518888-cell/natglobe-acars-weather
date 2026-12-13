import {manned,month,stats} from './logbook-core.js';

// The pilot can page back by six calendar months. An empty month, a zero
// count and an incomplete record are different states, even on a small chart.
export function activityWindow(rows,measure='total',offset=0){
  const flights=manned(rows);
  if(!flights.length)return {points:[],offset:0,older:false};
  const buckets=new Map();
  for(const flight of flights){
    const key=month(flight.date);
    if(!buckets.has(key))buckets.set(key,[]);
    buckets.get(key).push(flight);
  }
  const keys=[...buckets.keys()].sort(),latest=keys.at(-1),first=keys[0];
  const distance=(Number(latest.slice(0,4))-Number(first.slice(0,4)))*12+
    Number(latest.slice(5,7))-Number(first.slice(5,7));
  const start=Math.min(Math.max(0,offset),Math.floor(distance/6)*6);
  const end=month(latest,-start);
  const points=Array.from({length:6},(_,i)=>{
    const date=month(end,i-5);
    const list=measure==='running'?flights.filter(f=>f.date<=month(date,0,true)):buckets.get(date)||[];
    const summary=stats(list),key=measure==='running'?'total':measure;
    return {date,list,value:list.length?summary[key]??null:null,partial:summary.partial.includes(key)};
  });
  const peak=Math.max(1,...points.map(p=>p.value??0));
  return {offset:start,older:distance>=start+6,points,peak};
}

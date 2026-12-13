import SunCalc from 'suncalc';
import {distanceNm} from './aviation-import.js';
import {airports} from '../public/logbook-core.js';

export function placesFor(f,catalog){
  const stops=airports(f).map(code=>{
    const apt=catalog.get(code);
    if(!apt||!Number.isFinite(apt.lat)||!Number.isFinite(apt.lon))return null;
    const {lat,lon,country}=apt;
    return {code,lat,lon,country};
  });
  const distances=stops[0]?stops.slice(1).filter(Boolean).map(p=>distanceNm(stops[0],p)):[];
  return {places:stops,farthest:distances.length?Math.max(...distances):null};
}
export function solar(f,track=[]){
  const a=f.places?.[0],b=f.places?.at(-1),start=Date.parse(f.utc.out),end=Date.parse(f.utc.in);
  if(!a||!b||!(end>start)||end-start>72*3600000)return null;
  const points=track.filter(p=>p.time).map(p=>({...p,t:Date.parse(p.time)}));
  const times=(t,p)=>{
    const sun=SunCalc.getTimes(new Date(t),p.lat,p.lon);
    return Object.fromEntries(['dawn','sunrise','sunset','dusk'].map(k=>[k,isFinite(sun[k])?sun[k].toISOString():null]));
  };
  let night=0,window=0,samples=0,i=0;
  const changes=[];
  let last=null;
  const count=Math.round((end-start)/60000);
  for(let m=0;m<count;m++){
    const t=start+60000*m+30000;
    while(points[i+1]?.t<t)i++;
    const p=points[i],q=points[i+1];
    const gps=p&&q&&p.t<=t&&q.t>p.t&&q.t-p.t<=120000&&p.segment===q.segment;
    if(gps)samples++;
    const l=gps?p:a,r=gps?q:b,u=gps?(t-p.t)/(q.t-p.t):(t-start)/(end-start);
    const lat=l.lat+(r.lat-l.lat)*u,lon=((l.lon+((r.lon-l.lon+540)%360-180)*u+540)%360)-180;
    const altitude=ms=>SunCalc.getPosition(new Date(ms),lat,lon).altitude*180/Math.PI;
    const h=altitude(t),dark=h<=-6;
    if(dark)night++;
    if(h<=-.833&&altitude(t-3600000)<=-.833&&altitude(t+3600000)<=-.833)window++;
    if(last!==dark)changes.push({time:new Date(t-30000).toISOString(),dark});
    last=dark;
  }
  return {night,day:count-night,window,changes,samples,count,departure:times(start,a),arrival:times(end,b)};
}

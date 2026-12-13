import test from 'node:test';
import assert from 'node:assert/strict';
import {activityWindow} from '../public/logbook-insights.js';

const flight=(date,total,extra={})=>({kind:'Flight',status:'Confirmed',date,total,...extra});
const rows=[
  flight('2025-03-16',40),flight('2026-01-03',30,{dayLD:0,nightLD:0}),
  flight('2026-03-01',61,{dayLD:2}),flight('2026-03-02',20,{dayLD:1,nightLD:1}),
  flight('2026-04-04',100,{status:'Draft'}),flight('2026-05-01',10,{kind:'Simulator'}),
  flight('2026-05-20',100,{kind:'Drone'}),flight('2026-08-01',120,{status:'Void'})
];
test('activity uses confirmed flights and keeps monthly gaps, zeros and partial sums distinct',()=>{
  const result=activityWindow(rows,'landings');
  assert.deepEqual(result.points.map(p=>p.value),[null,null,null,0,null,4]);
  assert.equal(result.points[3].partial,false);
  assert.equal(result.points[5].partial,true);
  assert.equal(result.points[5].list.length,2);
  assert.deepEqual(activityWindow(rows,'total').points.map(p=>p.value),[null,null,null,30,null,81]);
  assert.equal(activityWindow(rows,'flights').points.at(-1).value,2);
  assert.deepEqual(activityWindow([]).points,[]);
});
test('cumulative hours carry across years and the six-month pager neither skips nor duplicates a month',()=>{
  const series=activityWindow(rows,'running');
  assert.deepEqual(series.points.map(p=>p.value),[40,40,40,70,70,151]);
  assert.equal(series.older,true);
  const previous=activityWindow(rows,'total',6);
  assert.equal(previous.points.at(-1).date,'2025-09-01');
  const first=activityWindow(rows,'total',24);
  assert.equal(first.offset,12);
  assert.equal(first.older,false);
  assert.equal(first.points.at(-1).value,40);
});

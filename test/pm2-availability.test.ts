import { EventEmitter } from 'node:events';
import { expect, it } from 'vitest';
import { Pm2Availability, warningProcesses, type ProcessSnapshot } from '../src/adapters/pm2-availability.js';
import { Pm2Watcher } from '../src/adapters/pm2-bus.js';
import type { EndState } from '../src/bursts.js';
import { HealthRegistry } from '../src/health.js';
import { IncidentManager } from '../src/incidents.js';
import { makeDispatcher, silentLog } from './helpers.js';

function fixture() {
  const ctx=makeDispatcher(), health=new HealthRegistry([]), targets=warningProcesses(['default/demo'],'self');
  let now=Date.now(), sample: ProcessSnapshot|undefined;
  const m=new Pm2Availability(targets, async()=>sample,
    new IncidentManager(ctx.state,ctx.dispatcher,'live',silentLog,()=>new Date(now)),health,silentLog,()=>now);
  return {...ctx,health,async tick(s:EndState|'missing'|'gap',epoch=1,ms=30_000){
    now+=ms;sample=s==='gap'?undefined:{epoch,states:s==='missing'?new Map():new Map([['["default","demo"]',s]])};
    await m.tick();
  }};
}
it('ausencia completa y parada son la misma caída; se recupera una sola vez por el mismo episodio',async()=>{
  const f=fixture();await f.tick('running');await f.tick('missing');await f.tick('down');await f.tick('down');
  expect(f.sent).toEqual([]);await f.tick('missing');await f.tick('down');
  expect(f.sent.map(t=>t.rule_id)).toEqual(['pm2.missing.warning']);
  await f.tick('running');await f.tick('partial');await f.tick('running');expect(f.sent).toHaveLength(1);
  await f.tick('running');expect(f.sent[1]).toMatchObject({episode_id:f.sent[0].episode_id,rule_id:'pm2.missing.warning',sequence:2});
});
it('timeout, reconexión del bus, muestras antiguas y estados indeterminados no fabrican caída ni recuperación',async()=>{
  const f=fixture();await f.tick('missing');await f.tick('missing');await f.tick('missing');await f.tick('gap');
  expect(f.health.degraded()).toContain('pm2-availability');
  await f.tick('missing',2);await f.tick('missing',2);await f.tick('missing',2);await f.tick('unknown',2);
  await f.tick('missing',2);await f.tick('missing',2);await f.tick('missing',2);await f.tick('down',3);
  await f.tick('down',3,120_000);await f.tick('down',3);await f.tick('down',3);expect(f.sent).toHaveLength(0);
  await f.tick('down',3);await f.tick('running',3);await f.tick('gap');await f.tick('running',4);
  expect(f.sent).toHaveLength(1);await f.tick('running',4);expect(f.sent).toHaveLength(2);
});
it('un listado vacío válido no equivale a un listado incompleto o a la pérdida del bus',async()=>{
  const ctx=makeDispatcher(), sock=new EventEmitter(), bus=new EventEmitter();
  let rows:{name?:string;pm2_env?:{namespace?:string;status?:string}}[]=[];
  const w=new Pm2Watcher(ctx.dispatcher,{selfName:'self',stormCount:3,stormWindowMs:600000},silentLog,Date.now,undefined,
    ()=>({connect:cb=>cb(),launchBus:cb=>cb(undefined,bus,sock),list:cb=>cb(null,rows)}));
  expect(await w.verifiedSnapshot()).toBeUndefined();w.start();
  try{
    expect((await w.verifiedSnapshot())?.states.size).toBe(0);
    rows=[{pm2_env:{status:'online'}}];expect(await w.verifiedSnapshot()).toBeUndefined();
    rows=[];sock.emit('close');expect(await w.verifiedSnapshot()).toBeUndefined();
  }finally{w.stop();}
});
it('error, sobrelímite y tormenta de un temporal no pasan a crítico; nombres parecidos no heredan la excepción',async()=>{
  const ctx=makeDispatcher(), expectedWarning=warningProcesses(['default/demo'],'self');
  const w=new Pm2Watcher(ctx.dispatcher,{selfName:'self',stormCount:3,stormWindowMs:600000,expectedWarning},silentLog);
  const proc={name:'demo',namespace:'default',pm_id:2};
  await w.handleEvent({event:'restart overlimit',process:proc});
  await w.handleEvent({event:'exit',process:{...proc,status:'errored'}});
  for(const at of [1,2,3,4]) await w.handleEvent({event:'restart',at,process:proc});
  expect(ctx.sent).toHaveLength(0);await ctx.flush();expect(ctx.sent.map(t=>t.rule_id)).toEqual(['pm2.restart.activity']);
  for(const p of [{...proc,namespace:'other'},{...proc,name:'demo-extra'}])await w.handleEvent({event:'restart overlimit',process:p});
  await w.handleEvent({event:'restart',process:{name:'notification-gateway'}});
  expect(ctx.sent.slice(1).map(t=>t.rule_id)).toEqual(['pm2.errored.critical','pm2.errored.critical','pm2.gateway-restart.critical']);
});
it('no permite comodines ni desclasificar procesos reservados',()=>{
  expect(warningProcesses(['default/demo','default/demo'],'self').size).toBe(1);
  for(const input of ['default/*','default/notification-gateway','default/self','demo'])
    expect(()=>warningProcesses([input],'self')).toThrow();
});

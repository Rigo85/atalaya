import { mkdtempSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { createRequire } from 'node:module';
import { EventEmitter } from 'node:events';
import { execFileSync } from 'node:child_process';
import { afterEach, expect, it, vi } from 'vitest';
import { GatewayClient } from '../src/gateway.js';
import { Dispatcher } from '../src/dispatcher.js';
import { TransitionJournal } from '../src/transition-journal.js';
import { transition, type Transition } from '../src/transitions.js';
import { defaultWindows } from '../src/bursts.js';
import { Pm2Watcher } from '../src/adapters/pm2-bus.js';
import { decodeDockerEvent } from '../src/adapters/docker-events.js';
import { receipt, silentLog, tempState } from './helpers.js';

const {DatabaseSync}=createRequire(import.meta.url)('node:sqlite') as typeof import('node:sqlite');
const path=()=>join(mkdtempSync(join(tmpdir(),'burst-test-')),'state.sqlite');
function setup(file=path()){
  const journal=new TransitionJournal(file),sent:Transition[]=[];
  const gw=new GatewayClient({url:'http://fixture',apiKey:'fixture'},silentLog,async(_url,init)=>{
    const t=JSON.parse(String(init?.body));sent.push(t);return receipt(t);
  },undefined,journal);
  return {journal,gw,sent,file,dispatcher:new Dispatcher(gw,tempState(),silentLog)};
}
afterEach(()=>vi.restoreAllMocks());

it('ventana fija y frontera exacta, tres familias independientes y estado desconocido si falla el listado',async()=>{
  const h=setup(),base=Date.now(),m=(i:number)=>({resource:'id'+i,label:'label'+i});
  for(let i=0;i<16;i++)h.gw.recordBurst('pm2.restart',m(i),base+i*1200);
  h.gw.recordBurst('pm2.restart',m(1),base+29999);
  h.gw.recordBurst('pm2.restart',m(17),base+30000);
  h.gw.recordBurst('docker.restart',m(0),base+1);
  h.gw.recordBurst('qbit.download-complete',{...m(0),eventId:String(Math.floor(base/1000))},base+2);
  expect(h.journal.bursts.due(base+29999)).toHaveLength(0);
  await h.gw.flushBursts(async f=>{if(f==='docker.restart')throw Error();return new Map([['id2','down'],['id0','partial'],['id1','running']]);},
    undefined,()=>base+30001);
  expect(h.sent.map(t=>t.rule_id)).toEqual(['pm2.restart.activity','docker.restart.warning']);
  expect(h.sent[0]?.message).toContain('17 señales de reinicio en 16 servicios');
  expect(h.sent[0]?.message).toContain('sin ejecutar (1): label2');expect(h.sent[0]?.message).toContain('réplicas parciales (1): label0');
  expect(h.sent[0]?.message).toContain('label1 ×2');expect(h.sent[1]?.message).toContain('sin verificar (1)');
  await h.gw.flushBursts(undefined,undefined,()=>base+120002);
  expect(h.sent.slice(2).map(t=>t.rule_id)).toEqual(['pm2.restart.activity','qbit.download-complete.activity']);
});

it('deduplica el completado repetido incluso tras reiniciar, pero admite una nueva finalización del mismo recurso',async()=>{
  const h=setup(), base=Date.now(),fam='qbit.download-complete';
  const member={resource:'hash',label:'nombre de descarga',eventId:String(Math.floor(base/1000))};
  expect(h.gw.recordBurst(fam,member,base)).toBe(true);
  const restarted=setup(h.file);
  expect(restarted.gw.recordBurst(fam,member,base+130000)).toBe(false);
  expect(restarted.gw.recordBurst(fam,{...member,eventId:String(Math.floor(base/1000)+100)},base+130000)).toBe(true);
  await restarted.gw.flushBursts(undefined,undefined,()=>base+250001);
  expect(restarted.sent).toHaveLength(2);
  expect(restarted.sent[0]?.episode_id).not.toBe(restarted.sent[1]?.episode_id);
});

it('mantiene cada miembro, sella lote y bandeja atómicamente; recupera solo resúmenes aún vigentes',()=>{
  const f=path(), j=new TransitionJournal(f), t=Date.now(), data={resource:'x',label:'x'};
  j.bursts.add('pm2.restart',data,t,defaultWindows);
  const [group]=j.bursts.due(t+30000);
  expect(()=>j.bursts.seal(group!,new Map(),t+31000,item=>{j.stage(item);throw Error('fallo');})).toThrow('fallo');
  expect(j.pending(t+31000)).toEqual([]);expect(j.bursts.due(t+31000)).toHaveLength(1);
  const frozen=j.bursts.seal(group!,new Map(),t+31000,item=>j.stage(item));
  j.stage(transition('other.activity','activity','viejo',new Date(t)));
  const again=new TransitionJournal(f);
  expect(again.bursts.due(t+31000)).toEqual([]);expect(again.pending(t+31000)).toEqual([frozen]);
  expect(again.pending(t+3_630_000)).toEqual([]);
  again.bursts.add('docker.restart',data,t,defaultWindows);
  expect(again.bursts.due(t+3_630_000)).toEqual([]);
  const db=new DatabaseSync(f);
  expect(db.prepare("SELECT state FROM burst_groups WHERE family='docker.restart'").get()?.state).toBe('expired');
  expect(db.prepare('SELECT count(*) n FROM burst_members').get()?.n).toBe(2);
  db.close();
});

it('tras una pausa conserva miembros pero solo anuncia completados con menos de una hora real',()=>{
  const h=setup(),at=Math.floor(Date.now()/1000)*1000, f='qbit.download-complete';
  const m=(label:string,age:number)=>({resource:label,label,eventId:String((at-age)/1000)});
  expect(h.gw.recordBurst(f,m('pasado',3600000),at)).toBe(false);
  expect(h.gw.recordBurst(f,m('futuro',-1000),at)).toBe(false);
  h.gw.recordBurst(f,m('reciente',20000),at);
  h.gw.recordBurst(f,m('al-limite',3590000),at);
  const [group]=h.journal.bursts.due(at+1000);
  expect(group).toBeDefined();
  const restarted=new TransitionJournal(h.file), t=restarted.bursts.seal(group!,new Map(),at+12000,x=>restarted.stage(x))!;
  expect(t.message).toContain('reciente');expect(t.message).not.toContain('al-limite');
  expect(Date.parse(t.valid_until)).toBe(at-20000+3600000);
  expect(restarted.pending(Date.parse(t.valid_until))).toEqual([]);
  const db=new DatabaseSync(h.file);expect(db.prepare('SELECT count(*) n FROM burst_members').get()?.n).toBe(2);db.close();
});

it('no reintenta un lote sellado legado sin fecha original y conserva su detalle',()=>{
  const h=setup(),at=Math.floor(Date.now()/1000)*1000;
  h.gw.recordBurst('qbit.download-complete',{resource:'x',label:'muestra',eventId:String(at/1000)},at);
  const [group]=h.journal.bursts.due(at+120000);
  const t=h.journal.bursts.seal(group!,new Map(),at+120000,x=>h.journal.stage(x))!;
  const d=new DatabaseSync(h.file);d.prepare('UPDATE burst_members SET event_key=?').run('a'.repeat(64));
  expect(new TransitionJournal(h.file).pending(at+121000)).toEqual([]);
  expect(d.prepare('SELECT withdrawn,terminal FROM alerts WHERE episode=?').get(t.episode_id)).toMatchObject({withdrawn:1,terminal:1});
  expect(d.prepare('SELECT count(*) n FROM burst_members').get()?.n).toBe(1);d.close();
});

it('20 completadas, error, SMART, reproducción y recuperación: solo las completadas esperan',async()=>{
  const h=setup(),base=Date.now();
  for(let i=0;i<20;i++){
    const member={resource:'h'+i,label:'descarga '+i,eventId:String(Math.floor(base/1000))};
    expect(await h.dispatcher.emit({level:'event',tag:'qbit.download-complete',member})).toBe('recorded');
    expect(await h.dispatcher.emit({level:'event',tag:'qbit.download-complete',member})).toBe('deduplicated');
  }
  await h.dispatcher.emit({level:'warning',tag:'qbit.error',message:'falló otra'});
  await h.dispatcher.emit({level:'critical',tag:'smart.disk',message:'SMART'});
  await h.dispatcher.emit({level:'event',tag:'jellyfin.playback-start',message:'reproducción'});
  await h.dispatcher.emit({level:'recovery',tag:'recovery.smart',envelope:transition('smart.disk.critical','recovered','recuperado',new Date(),h.sent[1]!.episode_id)});
  expect(h.sent.map(t=>t.rule_id)).toEqual(['qbit.error.warning','smart.disk.critical','jellyfin.playback-start.activity','smart.disk.critical']);
  await h.gw.flushBursts(undefined,undefined,()=>base+121000);
  expect(h.sent).toHaveLength(5);expect(h.sent.at(-1)?.message).toContain('20 descargas finalizadas');
  const db=new DatabaseSync(h.file);expect(db.prepare('SELECT count(*) n FROM burst_members').get()?.n).toBe(20);db.close();
});

it('un replay PM2 y tres réplicas distintas no crean una falsa tormenta; Gateway crítico no espera',async()=>{
  const h=setup(), w=new Pm2Watcher(h.dispatcher,{stormCount:3,stormWindowMs:600000,selfName:'self'},silentLog);
  for(const pm_id of [1,1,1,2,3])await w.handleEvent({event:'restart',at:10,process:{name:'api',pm_id}});
  expect(h.sent).toEqual([]);
  for(let i=0;i<3;i++)await w.handleEvent({event:'restart',at:15,process:{name:'notification-gateway',pm_id:10}});
  expect(h.sent.map(t=>t.rule_id)).toEqual(['pm2.gateway-restart.critical']);
  await h.gw.flushBursts(undefined,undefined,()=>Date.now()+30001);
  expect(h.sent[1]?.message).toContain('3 señales de reinicio en 1 servicio');
});

it('descarta una lista de PM2 si la conexión cambió durante la consulta; conserva el namespace y réplicas',async()=>{
  const h=setup(), bus=new EventEmitter(), sock=new EventEmitter();
  const rows=['online','stopped'].map(status=>({name:'api',pm2_env:{status,namespace:'prod'}}));
  rows.push({name:'api',pm2_env:{status:'stopped',namespace:'dev'}});
  let flap=false;
  const w=new Pm2Watcher(h.dispatcher,{stormCount:3,stormWindowMs:10000,selfName:'self'},silentLog,Date.now,undefined,
    ()=>({connect:cb=>cb(),launchBus:cb=>cb(undefined,bus,sock),list:cb=>{
      if(flap){sock.emit('close');sock.emit('connect');}cb(null,rows);
    }}));
  w.start();
  try{
    expect(await w.currentStates()).toEqual(new Map([['["prod","api"]','partial'],['["dev","api"]','down']]));
    flap=true;expect((await w.currentStates()).size).toBe(0);
    sock.emit('close');expect((await w.currentStates()).size).toBe(0);
  }finally{w.stop();}
});

it('conserva el timeNano original: dos eventos consecutivos Docker no comparten ID redondeado',()=>{
  const first=decodeDockerEvent('{"timeNano":1777111222333444555}');
  const second=decodeDockerEvent('{"timeNano":1777111222333444556}');
  expect(first.timeNano).toBe('1777111222333444555');expect(second.timeNano).not.toBe(first.timeNano);
});

it('un HTTP pendiente no bloquea otro cierre ni la admisión inmediata de un crítico',async()=>{
  const file=path(),j=new TransitionJournal(file),sent:string[]=[],base=Date.now();
  let release!:()=>void;
  const block=new Promise<void>(ok=>{release=ok;});
  const g=new GatewayClient({url:'http://fixture',apiKey:'fixture'},silentLog,async(_u,init)=>{
    const item=JSON.parse(String(init?.body));sent.push(item.rule_id);
    if(item.rule_id==='pm2.restart.activity')await block;
    return receipt(item);
  },undefined,j);
  const m={resource:'demo',label:'demo'};
  g.recordBurst('pm2.restart',m,base);g.recordBurst('docker.restart',m,base+1000);
  const first=g.flushBursts(undefined,undefined,()=>base+30000);
  try{
    await g.flushBursts(undefined,undefined,()=>base+31000);
    await g.send(transition('host.memory.critical','opened','fixture'));
    expect(sent).toEqual(['pm2.restart.activity','docker.restart.warning','host.memory.critical']);
  }finally{release();await first;}
});

it('la consulta local es paginada y no crea ni modifica la base de grupos',async()=>{
  const state=path(),h=setup(state+'.v2.sqlite'),base=Date.now();
  for(let i=0;i<101;i++)h.gw.recordBurst('pm2.restart',{resource:'api',label:'api'},base);
  await h.gw.flushBursts(undefined,undefined,()=>base+30001);
  const cli=(...args:string[])=>execFileSync(process.execPath,['scripts/bursts.mjs',...args],{
    env:{STATE_PATH:state,DOTENV_CONFIG_PATH:'/dev/null'},encoding:'utf8'}).trim();
  const group=JSON.parse(cli('list'));
  expect(group).toMatchObject({state:'sealed',admission:'accepted',members:101});
  expect(cli('show',group.id).split('\n')).toHaveLength(100);
  expect(JSON.parse(cli('show',group.id,'100'))).toMatchObject({resource:'api',label:'api',status:'unknown'});
  expect(cli('list')).toBe(JSON.stringify(group));
});

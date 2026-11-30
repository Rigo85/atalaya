import { mkdtempSync, rmSync } from 'node:fs';
import { join } from 'node:path';
import { tmpdir } from 'node:os';
import { createRequire } from 'node:module';
import { afterEach, beforeEach, expect,it,vi } from 'vitest';
import { GatewayClient } from '../src/gateway.js';
import { TransitionJournal } from '../src/transition-journal.js';
import { transition } from '../src/transitions.js';
import { receipt,silentLog } from './helpers.js';
const {DatabaseSync}=createRequire(import.meta.url)('node:sqlite') as typeof import('node:sqlite');
const cfg={url:'http://gateway.invalid',apiKey:'fixture'},day=86_400_000;
let dir:string,path:string,db:InstanceType<typeof DatabaseSync>,j:TransitionJournal;
beforeEach(()=>{dir=mkdtempSync(join(tmpdir(),'receipts-test-'));path=join(dir,'state.v2.sqlite');j=new TransitionJournal(path);db=new DatabaseSync(path);});
afterEach(()=>{db.close();rmSync(dir,{recursive:true,force:true});});
const row=()=>db.prepare('SELECT * FROM receipt_watch').get()!;

it('sigue un crítico tras reinicio y vencimiento sin POST, exige pruebas y acepta éxito en el segundo intento', async()=>{
  const t=transition('fixture.critical','opened','original');
  const body=await receipt(t).json();
  await new GatewayClient(cfg,silentLog,async()=>Response.json(body,{status:201}),undefined,j).send(t);
  const admission=db.prepare('SELECT result FROM alerts').get();
  const now=Date.now()+day;
  const send=vi.fn(async(_url,init)=>{
    expect(_url).toBe(cfg.url+'/api/v2/receipts/'+body.receipt_id);expect(init.method).toBe('GET');
    expect(init.body).toBeUndefined();expect(init.redirect).toBe('error');return Response.json(body);
  });
  const next=new GatewayClient(cfg,silentLog,send,undefined,new TransitionJournal(path));
  Object.assign(body.routes[0],{state:'provider_accepted',reason:'telegram_accepted',provider_message_id:8,
    provider_accepted_at:new Date(now).toISOString(),attempts:1});
  Object.assign(body.routes[1],{state:'uncertain',reason:'sms_awaiting_status',attempts:2});
  await next.refreshReceipts(()=>now);expect(row()).toMatchObject({status:'uncertain',last_good:now,confirmed_at:null});
  const later=Number(row().next_check);
  Object.assign(body.routes[1],{state:'provider_accepted',reason:'goip_done',goip_confirmed:false,provider_message_id:null,
    provider_accepted_at:new Date(later).toISOString()});
  await next.refreshReceipts(()=>later);expect(row()).toMatchObject({status:'uncertain',last_good:now,last_error:'invalid_receipt'});
  body.routes[1].goip_confirmed=true;
  const final=Number(row().next_check);
  await next.refreshReceipts(()=>final);
  expect(row()).toMatchObject({status:'confirmed',confirmed_at:final,next_check:null,last_error:null});
  expect(JSON.parse(String(row().routes))[1]).toMatchObject({attempts:2,target:'fixture',acceptedAt:new Date(later).toISOString()});
  expect(db.prepare('SELECT result FROM alerts').get()).toEqual(admission);
  await next.send(t);await next.refreshReceipts(()=>final+day);expect(send).toHaveBeenCalledTimes(3);
});

it.each(['401','404','429','503','lost','foreign','target','duplicate','episode'])('conserva evidencia ante %s y no usa POST de respaldo',async(fault)=>{
  const t=transition('fixture.activity','activity','mensaje');
  const body=await receipt(t).json();
  await new GatewayClient(cfg,silentLog,async()=>Response.json(body,{status:201}),undefined,j).send(t);
  const before=row(),now=Date.now()+60_000;
  const get=vi.fn(async()=>{
    if(fault==='lost') throw Error('offline');
    if(/^\d+$/.test(fault))return new Response(null,{status:Number(fault),headers:{'retry-after':'300'}});
    if(fault==='foreign')body.receipt_id='00000000-0000-0000-0000-000000000007';
    if(fault==='episode')body.episode_id='wrong';
    if(fault==='target')body.routes[0].target_ref='different';
    if(fault==='duplicate')body.routes.push(body.routes[0]);
    return Response.json(body);
  });
  const gw=new GatewayClient(cfg,silentLog,get,undefined,j);
  await gw.refreshReceipts(()=>now);await gw.refreshReceipts(()=>now+1000);
  expect(get).toHaveBeenCalledTimes(1);expect(row()).toMatchObject({routes:before.routes,last_good:before.last_good,failures:1,
    last_error:fault==='lost'?'unreachable':/^\d+$/.test(fault)?'http_'+fault:'invalid_receipt'});
  expect(Number(row().next_check)).toBeGreaterThanOrEqual(now+(/^\d+$/.test(fault)?300_000:60_000));
});

it('migra recibos v3 sin reabrir admisiones y rehabilita la consulta aun tras un 404',async()=>{
  const t=transition('fixture.warning','opened','viejo'),body=await receipt(t).json();
  j.stage(t); const saved=JSON.stringify({outcome:'accepted',receipt:{id:body.receipt_id,routes:body.routes.map(({channel,state,reason}:any)=>({channel,state,reason}))}});
  db.exec('DROP TABLE docker_panel_changes; DROP TABLE receipt_watch; DROP TABLE burst_seen; DROP TABLE burst_compacted; DROP INDEX burst_members_group; PRAGMA user_version=3');
  db.prepare('UPDATE alerts SET result=?,terminal=1').run(saved);
  const migrated=new TransitionJournal(path);
  let online=false;const f=vi.fn(async()=>online?Response.json(body):new Response(null,{status:404}));
  const gw=new GatewayClient(cfg,silentLog,f,undefined,migrated);
  const now=Date.now();await gw.refreshReceipts(()=>now);expect(row().status).toBe('unverified');
  online=true;await gw.refreshReceipts(()=>now+day);expect(row().status).toBe('following');
  expect(migrated.pending(now+day)).toEqual([]);expect(db.prepare('SELECT result FROM alerts').get()?.result).toBe(saved);
});

it('compacta solo detalle antiguo confirmado; conserva conteos, historial, hashes y rollback atómico',()=>{
  const end=Date.now()-45*day,windows={restartMs:1000,downloadMs:2000};
  const add=(n:number)=>{
    const at=end+n*5000;
    expect(j.bursts.add('pm2.restart',{resource:'r',label:'detail',eventId:'event-'+n},at,windows)).toBe(true);
    const g=j.bursts.due(at+1000)[0]!;
    const item=j.bursts.seal(g,new Map([['r','running']]),at+1000,t=>j.stage(t))!;
    return item;
  };
  const statuses=['provider_accepted','simulated','failed','uncertain','pending','deferred','not_applicable'];
  const items=statuses.map((state,n)=>{
    const item=add(n);
    const clock=vi.spyOn(Date,'now').mockReturnValue(end+86400);
    try{j.finish(item,{outcome:'accepted',receipt:{id:'12345678-1234-4123-8123-123456789abc',routes:[
      {channel:'sms',target:null,part:1,state:'not_applicable',reason:'noncritical',attempts:0,acceptedAt:null},
      {channel:'telegram',target:'ops',part:1,state,reason:state,attempts:1,acceptedAt:state==='provider_accepted'?new Date(end).toISOString():null}]}});}
    finally{clock.mockRestore();}
    return item;
  });
  const history=db.prepare('SELECT * FROM alerts ORDER BY rowid').all(),before=db.prepare('SELECT * FROM receipt_watch').all();
  expect(j.bursts.compactConfirmed(end+30*day)).toBe(0);
  db.exec("CREATE TRIGGER fail_compact BEFORE DELETE ON burst_members BEGIN SELECT RAISE(ABORT,'fixture'); END");
  expect(()=>j.bursts.compactConfirmed(end+31*day)).toThrow('fixture');expect(db.prepare('SELECT * FROM burst_compacted').all()).toEqual([]);
  db.exec('DROP TRIGGER fail_compact');
  expect(j.bursts.compactConfirmed(end+31*day)).toBe(1);expect(j.bursts.compactConfirmed(end+35*day)).toBe(0);
  expect(db.prepare('SELECT * FROM burst_compacted').get()).toMatchObject({group_id:items[0].episode_id,members:1,resources:1,end_counts:'{"running":1}'});
  expect(db.prepare('SELECT count(*) n FROM burst_members').get()?.n).toBe(6);
  expect(db.prepare('SELECT * FROM alerts ORDER BY rowid').all()).toEqual(history);expect(db.prepare('SELECT * FROM receipt_watch').all()).toEqual(before);
  expect(j.bursts.add('pm2.restart',{resource:'r',label:'replay',eventId:'event-0'},Date.now(),windows)).toBe(false);
});

it.each(['down','partial','unknown'] as const)('conserva el detalle confirmado si un servicio quedó %s',endState=>{
  const now=Date.now()-40*day, windows={restartMs:1000,downloadMs:1000};
  j.bursts.add('docker.restart',{resource:'svc',label:'svc'},now,windows);
  const group=j.bursts.due(now+1000)[0]!;
  const t=j.bursts.seal(group,new Map([['svc',endState]]),now+1001,t=>j.stage(t))!;
  j.finish(t,{outcome:'accepted',receipt:{id:'12345678-1234-4123-8123-123456789abc',routes:[
    {channel:'sms',state:'not_applicable',reason:'noncritical',target:null,part:1,attempts:0,acceptedAt:null},
    {channel:'telegram',state:'provider_accepted',reason:'telegram_accepted',target:'ops',part:1,attempts:1,acceptedAt:new Date().toISOString()}]}});
  expect(j.bursts.compactConfirmed(Date.now()+31*day)).toBe(0);
  expect(db.prepare('SELECT status FROM burst_end_states').get()?.status).toBe(endState);
});

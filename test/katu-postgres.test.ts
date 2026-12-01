import { afterEach, expect, it, vi } from 'vitest';
import { HealthRegistry } from '../src/health.js';
import { DigestScheduler } from '../src/digest.js';
import { IncidentManager } from '../src/incidents.js';
import { KatuPgMonitor, katuReminder, probeKatu, PG_INTERVAL, PG_SAMPLE, type PgResult } from '../src/adapters/katu-postgres.js';
import { fakeGateway, makeDispatcher, silentLog } from './helpers.js';

function harness(mode: 'dry-run'|'live'|'off'='live') {
  const h=makeDispatcher(), health=new HealthRegistry([]), items: PgResult[]=[];
  let now=Date.now();
  const manager=new IncidentManager(h.state,h.dispatcher,mode,silentLog,()=>new Date(now));
  const read=vi.fn(async()=>items.shift()!);
  const make=()=>new KatuPgMonitor(read,mode,manager,h.state,health,silentLog,()=>now);
  let m=make();
  return {...h,health,read,now:()=>new Date(now),skip:()=>{now+=PG_INTERVAL*4;},
    reopen:()=>{m=make();}, async tick(r:PgResult){items.push(r);now+=PG_INTERVAL;await m.tick();}};
}
afterEach(()=>vi.restoreAllMocks());

it('dos fallos de transporte abren un solo aviso y dos SELECT correctos recuperan el mismo episodio',async()=>{
  const h=harness();
  await h.tick('ok'); await h.tick('connection');expect(h.sent).toHaveLength(0);
  await h.tick('connection');await h.tick('timeout');
  expect(h.sent).toHaveLength(1);expect(h.sent[0]).toMatchObject({rule_id:'katu.postgres.warning',transition:'opened'});
  expect(katuReminder(h.state,h.now())).toContain('tiempo de espera');
  await h.tick('ok');await h.tick('unknown');await h.tick('ok');expect(h.sent).toHaveLength(1);
  await h.tick('ok');expect(h.sent[1]).toMatchObject({episode_id:h.sent[0].episode_id,sequence:2,rule_id:'katu.postgres.warning'});
  expect(katuReminder(h.state,h.now())).toBeUndefined();h.skip();expect(katuReminder(h.state,h.now())).toContain('sin muestra reciente');
});

it.each(['access','config','database'] as const)('diagnóstico %s inmediato, sin afirmar caída ni cerrar tras un hueco',async r=>{
  const h=harness();await h.tick(r);expect(h.sent).toHaveLength(1);expect(h.sent[0].message).not.toMatch(/ca[ií]d/i);
  await h.tick('ok');h.skip();await h.tick('ok');h.reopen();await h.tick('ok');expect(h.sent).toHaveLength(1);
  await h.tick('ok');expect(h.sent).toHaveLength(2);
});

it('no junta fallos técnicos separados por un hueco de cobertura',async()=>{
  const h=harness();await h.tick('unavailable');h.skip();await h.tick('unavailable');expect(h.sent).toHaveLength(0);
  await h.tick('unavailable');expect(h.sent).toHaveLength(1);
});

it('off no consulta; dry-run conserva evidencia, sin envíos',async()=>{
  const off=harness('off');await off.tick('access');expect(off.read).not.toHaveBeenCalled();expect(off.health.has('katu-postgres')).toBe(false);
  const dry=harness('dry-run');await dry.tick('access');expect(dry.sent).toHaveLength(0);
  expect(dry.health.degraded()).toContain('katu-postgres');expect(dry.state.getServiceBaseline(PG_SAMPLE)).toContain('"access"');
});

it('no accede a hosts ajenos, no cae en credenciales implícitas ni conserva texto de excepciones',async()=>{
  expect(await probeKatu({host:'192.0.2.111',port:5432,passwordFile:'/absent'})).toBe('config');
  expect(await probeKatu({host:'127.0.0.1',port:5432,passwordFile:''})).toBe('config');
  const h=makeDispatcher(), health=new HealthRegistry([]), manager=new IncidentManager(h.state,h.dispatcher,'live',silentLog);
  const m=new KatuPgMonitor(async()=>{throw Error('private-test-only');},'live',manager,h.state,health,silentLog);
  await m.tick();await m.tick();expect(JSON.stringify([h.state.data,h.sent,health.snapshot()])).not.toContain('private-test-only');
});

it('el digest muestra el motivo vigente; estado corrupto no genera fecha inventada ni caída del digest',async()=>{
  const h=harness();await h.tick('access');
  const d=new DigestScheduler(fakeGateway().client,h.state,0,silentLog,h.now,h.health);
  expect(d.compose()).toContain('rechazó el acceso del monitor');
  h.state.setServiceBaseline(PG_SAMPLE,JSON.stringify({kind:'ok',checked:Number.MAX_SAFE_INTEGER,lastValid:Number.MAX_SAFE_INTEGER}));
  expect(d.compose()).toContain('sin primera muestra');
});

it('no solapa dos consultas y descarta una respuesta recibida tras detener la sonda',async()=>{
  const h=makeDispatcher(), health=new HealthRegistry([]);let release!:(r:PgResult)=>void;
  const reader=vi.fn(()=>new Promise<PgResult>(resolve=>{release=resolve;}));
  const m=new KatuPgMonitor(reader,'live',new IncidentManager(h.state,h.dispatcher,'live',silentLog),h.state,health,silentLog);
  const pending=m.tick();await m.tick();expect(reader).toHaveBeenCalledTimes(1);
  m.stop();release('access');await pending;
  expect(h.state.getServiceBaseline(PG_SAMPLE)).toBeUndefined();expect(h.sent).toHaveLength(0);
});

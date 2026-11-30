// Ensayo manual en una DB nueva, de nombre fijo y exclusivamente en loopback.
import assert from 'node:assert/strict';
import { mkdtempSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { pathToFileURL } from 'node:url';
import { DatabaseSync } from 'node:sqlite';
import { GatewayClient } from '../dist/gateway.js';
import { transition } from '../dist/transitions.js';
import { TransitionJournal } from '../dist/transition-journal.js';
import { Dispatcher } from '../dist/dispatcher.js';
import { IncidentManager } from '../dist/incidents.js';
import { DigestScheduler } from '../dist/digest.js';
import { StateStore } from '../dist/state.js';
import { JellyfinMonitor } from '../dist/adapters/jellyfin-monitor.js';
import { HealthRegistry } from '../dist/health.js';
import { KatuPgMonitor } from '../dist/adapters/katu-postgres.js';
import { Pm2Availability, warningProcesses } from '../dist/adapters/pm2-availability.js';

const [gatewayDist, port] = process.argv.slice(2);
assert.ok(gatewayDist && /^\d+$/.test(port) && Number(port) <= 65535);
const mod = name => import(pathToFileURL(resolve(gatewayDist, name + '.js')).href);
const { createPool, migrate } = await mod('db');
const { buildApp } = await mod('app');
const { SimDispatch } = await mod('sim-dispatch');
const { generateToken, hashToken } = await mod('auth');
const db = createPool('postgres://postgres:local-fixture-only@127.0.0.1:' + port + '/ngw_atalaya_simulation');
const app = buildApp(db, new Map(), 'silent', { outputMode: 'simulate' });
try {
  assert.deepEqual((await db.query("SELECT current_database() AS name,to_regclass('schema_migrations') AS schema")).rows,
    [{ name: 'ngw_atalaya_simulation', schema: null }]);
  await migrate(db);
  const apiKey = generateToken();
  const { rows: [{ id }] } = await db.query("INSERT INTO api_keys(name,key_hash,channels_allowed) VALUES ('fixture',$1,'{telegram,sms}') RETURNING id", [hashToken(apiKey)]);
  for (const rule of ['host.memory.critical', 'atalaya.digest.activity', 'fixture.critical', 'jellyfin.access.warning', 'katu.postgres.warning']) {
    await db.query('INSERT INTO v2_rules VALUES ($1,$2,$3,true)', [id, rule, rule.split('.').at(-1)]);
    await db.query("INSERT INTO v2_rule_targets VALUES ($1,$2,'telegram','chat')", [id, rule]);
    if (rule === 'host.memory.critical') await db.query("INSERT INTO v2_rule_targets VALUES ($1,$2,'sms','oncall')", [id, rule]);
  }
  const url = await app.listen({ host: '127.0.0.1', port: 0 });
  const paths = [], codes = [], keys = [], local = mkdtempSync(join(tmpdir(), 'cutover-'));
  const path = join(local, 'state.json'), log = { info() {}, warn() {}, error() {} };
  const cfg = { url, apiKey };
  const transport = async (url, init) => {
    if(init.method==='GET'){
      assert.ok(keys.some(id=>new URL(url).pathname==='/api/v2/receipts/'+id));
      assert.equal(init.body,undefined);return fetch(url,init);
    }
    assert.equal(new URL(url).pathname, '/api/v2/transitions');
    paths.push(init.body);
    const res = await fetch(url, init);
    const response = await res.clone().json();
    codes.push(res.status); keys.push(response.receipt_id);
    if (paths.length === 1) { await res.arrayBuffer(); throw new Error('respuesta perdida después del commit'); }
    return res;
  };
  function producer() {
    const state = new StateStore(path);
    const gateway = new GatewayClient(cfg, log, transport, async () => {}, new TransitionJournal(path + '.v2.sqlite'));
    return { state, gateway, incidents: new IncidentManager(state, new Dispatcher(gateway, state, log), 'live', log) };
  }
  const worker = new SimDispatch(db, 'simulate', log, () => ({ kind: 'accepted' }));
  let p = producer();
  await p.incidents.observe({ key: 'local.memory', severity: 'critical', message: 'Umbral de ensayo' });
  assert.deepEqual(codes, [201, 200]); assert.equal(keys[0], keys[1]); assert.equal(paths[0], paths[1]);
  assert.equal(p.state.getIncident('local.memory').notified, true);
  for (const ch of ['sms', 'telegram']) assert.equal(await worker.runOnce(ch), true);
  const snapshot = async key => (await (await fetch(url + '/api/v2/receipts/' + key,
    { headers: { authorization: 'Bearer ' + apiKey } })).json());
  assert.ok((await snapshot(keys[0])).routes.every(r => r.state === 'simulated' && r.attempts === 1));
  p = producer();
  for (let i=0; i<2; i++) await p.incidents.observe({ key: 'local.memory', severity: 'ok', message: 'Umbral normal' });
  assert.equal(p.state.getIncident('local.memory'), undefined);
  const recovery = await snapshot(keys[2]);
  assert.equal(recovery.sequence, 2); assert.equal(recovery.episode_id, JSON.parse(paths[0]).episode_id);
  assert.ok(recovery.routes.every(r => r.state === 'pending'));
  let denied = true;
  const health = new HealthRegistry([]);
  const jf = () => new JellyfinMonitor({ url:'http://fixture.invalid',apiKey:'fixture',intervalMs:30_000 },'live',
    new Dispatcher(p.gateway,p.state,log),p.incidents,p.state,health,log,async url => String(url).endsWith('/Public')
      ? Response.json({ Id:'fixture',Version:'fixture' }) : denied ? new Response(null,{status:401}) : Response.json([]));
  let monitor = jf();
  await monitor.tick(); await monitor.tick();
  assert.equal(keys.length,4);
  const opened = await snapshot(keys[3]);
  assert.equal(opened.rule_id,'jellyfin.access.warning'); assert.match(opened.message,/401/);
  for (let i=0; i<6 && await worker.runOnce('telegram'); i++) { /* solo simulador */ }
  const checkChannel = async id => {
    const { routes } = await snapshot(id);
    assert.equal(routes.find(r=>r.channel==='telegram').state,'simulated');
    assert.equal(routes.find(r=>r.channel==='sms').reason,'noncritical');
    assert.equal(routes.find(r=>r.channel==='sms').attempts,0);
  };
  await checkChannel(keys[3]);
  await new DigestScheduler(p.gateway,p.state,0,log,undefined,health).tick();
  const digest = await snapshot(keys[4]);
  assert.equal(digest.rule_id, 'atalaya.digest.activity');
  assert.match(digest.message,/401/);
  assert.equal(digest.routes.find(r => r.channel === 'sms').reason, 'noncritical');
  monitor.stop(); p = producer(); monitor=jf(); denied=false;
  await monitor.tick(); assert.equal(keys.length,5); await monitor.tick(); assert.equal(keys.length,6);
  const recovered = await snapshot(keys[5]);
  assert.equal(recovered.episode_id,opened.episode_id); assert.equal(recovered.sequence,2);
  for (let i=0; i<6 && await worker.runOnce('telegram'); i++) { /* solo simulador */ }
  await checkChannel(keys[5]);
  const partial = await p.gateway.send(transition('fixture.critical', 'opened', 'Prueba parcial'));
  assert.equal(partial.reason, 'destination_not_configured'); assert.equal(partial.receipt.routes.length, 2);
  assert.equal((await p.gateway.send(transition('unconfigured.warning','opened','Prueba sin permiso'))).status,403);
  const rows = (await db.query('SELECT (SELECT count(*)::int FROM v2_transitions) AS transitions,(SELECT count(*)::int FROM v2_routes) AS routes,(SELECT count(*)::int FROM deliveries) AS legacy')).rows;
  assert.deepEqual(rows, [{ transitions: 6, routes: 12, legacy: 0 }]);
  const families=['pm2.restart','docker.restart','qbit.download-complete'];
  const burstRules=['pm2.restart.activity','docker.restart.warning','qbit.download-complete.activity'];
  for (const rule of burstRules) {
    await db.query('INSERT INTO v2_rules VALUES ($1,$2,$3,true)',[id,rule,rule.split('.').at(-1)]);
    await db.query("INSERT INTO v2_rule_targets VALUES ($1,$2,'telegram','chat')",[id,rule]);
  }
  const base=Date.now()-125_000, n=[16,3,20];
  for (const [index,family] of families.entries()) for (let i=0;i<n[index];i++) {
    const m={resource:'fixture-'+i,label:'fixture-'+i,eventId:family==='qbit.download-complete'?String(Math.floor(base/1000)+i):String(i)};
    assert.equal(p.gateway.recordBurst(family,m,base+i*1000),true);
    if (family==='qbit.download-complete') assert.equal(p.gateway.recordBurst(family,m,base+30_000+i),false);
  }
  await p.gateway.flushBursts(async()=>new Map([['fixture-0','down']]));
  for(let i=0;i<4 && await worker.runOnce('telegram');i++){ /* solo simulador */ }
  for(const [i,rule] of burstRules.entries()){
    const {rows}=await db.query('SELECT id,message FROM v2_transitions WHERE rule_id=$1',[rule]);
    assert.equal(rows.length,1);const [r]=rows;
    assert.ok(r.message.includes(String(n[i])));await checkChannel(r.id);
  }
  assert.equal((await db.query('SELECT count(*)::int n FROM v2_transitions')).rows[0].n,9);
  assert.equal((await db.query('SELECT count(*)::int n FROM v2_routes')).rows[0].n,18);
  assert.equal((await db.query('SELECT count(*)::int n FROM deliveries')).rows[0].n,0);
  const outcomes=['access','access','ok','ok'];
  const katu=new KatuPgMonitor(async()=>outcomes.shift(),'live',p.incidents,p.state,health,log);
  const start=keys.length;
  await katu.tick();await katu.tick();assert.equal(keys.length,start+1);
  for(let i=0;i<4 && await worker.runOnce('telegram');i++){}
  await checkChannel(keys[start]);
  await katu.tick();assert.equal(keys.length,start+1);await katu.tick();assert.equal(keys.length,start+2);
  for(let i=0;i<4 && await worker.runOnce('telegram');i++){}
  await checkChannel(keys[start+1]);
  const a=await snapshot(keys[start]), b=await snapshot(keys[start+1]);
  assert.equal(a.rule_id,'katu.postgres.warning');assert.equal(a.episode_id,b.episode_id);assert.equal(b.sequence,2);
  assert.deepEqual((await db.query('SELECT (SELECT count(*)::int FROM v2_transitions) AS transitions,(SELECT count(*)::int FROM v2_routes) AS routes,(SELECT count(*)::int FROM deliveries) AS legacy')).rows,[{transitions:11,routes:22,legacy:0}]);
  const missingRule='pm2.missing.warning';
  await db.query('INSERT INTO v2_rules VALUES ($1,$2,$3,true)',[id,missingRule,'warning']);
  await db.query("INSERT INTO v2_rule_targets VALUES ($1,$2,'telegram','chat')",[id,missingRule]);
  const watched=warningProcesses(['default/demo'],'self'), states=new Map();
  let clock=Date.now();
  const pm=new Pm2Availability(watched,async()=>({epoch:1,states}),p.incidents,health,log,()=>clock);
  const before=keys.length;
  for(let i=0;i<5;i++){clock+=30_000;await pm.tick();}
  assert.equal(keys.length,before+1);
  assert.ok(await worker.runOnce('telegram'));await checkChannel(keys[before]);
  states.set([...watched][0],'running');clock+=30_000;await pm.tick();clock+=30_000;await pm.tick();
  assert.equal(keys.length,before+2);
  assert.ok(await worker.runOnce('telegram'));await checkChannel(keys[before+1]);
  const openedPm=await snapshot(keys[before]), closedPm=await snapshot(keys[before+1]);
  assert.equal(openedPm.rule_id,missingRule);assert.equal(closedPm.episode_id,openedPm.episode_id);assert.equal(closedPm.sequence,2);
  assert.equal((await db.query('SELECT count(*)::int n FROM deliveries')).rows[0].n,0);
  const count=paths.length;
  await p.gateway.refreshReceipts(()=>Date.now()+60_000);
  const localDb=new DatabaseSync(path+'.v2.sqlite',{readOnly:true});
  try {
    const observed=localDb.prepare('SELECT status,routes FROM receipt_watch WHERE id=?').get(closedPm.receipt_id);
    assert.equal(observed.status,'simulated');
    assert.ok(JSON.parse(observed.routes).some(r=>r.channel==='telegram' && r.attempts===1));
    assert.equal(localDb.prepare('SELECT count(*) n FROM receipt_watch WHERE confirmed_at IS NOT NULL').get().n,0);
    assert.equal(paths.length,count);
  } finally {localDb.close();}
  console.log('OK: control crítico, Jellyfin, lotes, Katu y ausencia/recuperación PM2; Telegram simulado y cero intentos SMS para PM2 temporal; cero v1.');
} finally { await app.close(); await db.end(); }

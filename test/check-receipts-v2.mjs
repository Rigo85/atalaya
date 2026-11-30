// Laboratorio de loopback vacío. Los transportes inyectados no conocen números, URLs de proveedor ni tokens reales.
import assert from 'node:assert/strict';
import { mkdtempSync,rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join,resolve } from 'node:path';
import { pathToFileURL } from 'node:url';
import { DatabaseSync } from 'node:sqlite';
import { GatewayClient } from '../dist/gateway.js';
import { TransitionJournal } from '../dist/transition-journal.js';
import { transition } from '../dist/transitions.js';
const [dist,port]=process.argv.slice(2);
assert.ok(dist && /^\d+$/.test(port) && +port>0 && +port<=65535);
const mod=name=>import(pathToFileURL(resolve(dist,name+'.js')));
const {createPool,migrate}=await mod('db'),{buildApp}=await mod('app'),{RouteDispatch}=await mod('sim-dispatch');
const {generateToken,hashToken}=await mod('auth'),{bindDispatchDatabase}=await mod('live-dispatch');
const db=createPool('postgres://postgres:local-fixture-only@127.0.0.1:'+port+'/ngw_receipts_lab');
const app=buildApp(db,new Map(),'silent',{outputMode:'live'}),dir=mkdtempSync(join(tmpdir(),'receipts-lab-')),path=join(dir,'state.sqlite');
const log={warn(){},error(){}};
try {
  assert.deepEqual((await db.query("SELECT current_database() AS db,to_regclass('schema_migrations') AS schema")).rows,[{db:'ngw_receipts_lab',schema:null}]);
  await migrate(db);await bindDispatchDatabase(db,'live');
  const apiKey=generateToken();
  const {rows:[origin]}=await db.query("INSERT INTO api_keys(name,key_hash,channels_allowed) VALUES('fixture',$1,'{sms,telegram}') RETURNING id",[hashToken(apiKey)]);
  await db.query("INSERT INTO v2_rules VALUES($1,'fixture.critical','critical',true)",[origin.id]);
  await db.query("INSERT INTO v2_rule_targets VALUES($1,'fixture.critical','sms','ops'),($1,'fixture.critical','telegram','ops')",[origin.id]);
  await db.query('UPDATE v2_sim_channels SET live_enabled=true');
  const url=await app.listen({host:'127.0.0.1',port:0}),calls=[];
  const producer=()=>new GatewayClient({url,apiKey},log,async(u,init)=>{
    assert.equal(new URL(u).origin,url);calls.push(init.method);return fetch(u,init);
  },undefined,new TransitionJournal(path));
  let sms=0,telegram=0;
  const worker=new RouteDispatch(db,'live',log,undefined,async()=>({kind:'accepted',messageId:++telegram}),
    async()=>{throw Error('unexpected probe');},{async send(_,save){if(++sms===1)return {kind:'temporary'};await save('fixture2');return {kind:'accepted'};},
      async reconcile(){throw Error('unexpected reconciliation');}});
  const t=transition('fixture.critical','opened','fixture'),p=producer();
  assert.equal((await p.send(t)).outcome,'accepted');
  await worker.runOnce('telegram');await worker.runOnce('sms');
  const next=producer(),now=Date.now()+60_000;
  await next.refreshReceipts(()=>now);
  const local=new DatabaseSync(path,{readOnly:true});
  try {
    assert.equal(local.prepare('SELECT status FROM receipt_watch').get().status,'partial');
    await db.query("UPDATE v2_routes SET next_attempt_at=now() WHERE channel='sms' AND state='pending'");
    await db.query("UPDATE v2_sim_channels SET not_before=now() WHERE channel='sms'");
    await worker.runOnce('sms');
    await next.refreshReceipts(()=>now+60_000);
    const saved=local.prepare('SELECT status,routes,confirmed_at,next_check FROM receipt_watch').get();
    assert.equal(saved.status,'confirmed');assert.ok(saved.confirmed_at);assert.equal(saved.next_check,null);
    assert.deepEqual(JSON.parse(saved.routes).map(r=>[r.channel,r.state,r.attempts]),
      [['sms','provider_accepted',2],['telegram','provider_accepted',1]]);
    assert.deepEqual(calls,['POST','GET','GET']);assert.equal((await db.query('SELECT 1 FROM deliveries')).rowCount,0);
    console.log('OK: 1 POST, 2 GET tras reinicio; SMS segundo intento, Telegram primero; cero entregas v1 y cero proveedores físicos');
  } finally{local.close();}
} finally {await app.close();await db.end();rmSync(dir,{recursive:true,force:true});}

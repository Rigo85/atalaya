// Local-only fixture. Do not load the app entry point, monitors, Gateway or providers.
import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { StateStore } from '../dist/state.js';
import { DockerCatalog } from '../dist/docker-catalog.js';
import { TransitionJournal } from '../dist/transition-journal.js';

const root = mkdtempSync(join(tmpdir(), 'atalaya-backup-e2e-'));
const script = fileURLToPath(new URL('../scripts/atalaya-state-backup.py', import.meta.url));
const cli = (...args) => execFileSync('python3', ['-B',script,...args],{encoding:'utf8'}).trim();
try {
  const path = join(root,'state.json'), sqlite = path+'.v2.sqlite', state = new StateStore(path);
  state.setServiceBaseline('fixture','checkpoint');
  const catalog = new DockerCatalog(sqlite);
  catalog.set('container:fixture','expected','critical',0);
  catalog.set('container:other','retired','warning',0);
  const change={id:'container:other',revision:1,kind:'expected',actor:'fixture',requestId:'53000000-0000-4000-8000-000000000001'};
  const receipt=catalog.panelChange(change);catalog.close();
  const journal = new TransitionJournal(sqlite), now = Date.now(), windows = {restartMs:1000,downloadMs:2000};
  journal.bursts.add('pm2.restart',{resource:'demo',label:'demo',eventId:'1'},now-1500,windows);
  const [group] = journal.bursts.due(now);
  const saved = journal.bursts.seal(group,new Map([['demo','running']]),now,t=>journal.stage(t));
  const ack={...saved,episode_id:'receipt-fixture'};
  journal.stage(ack);
  const route={channel:'telegram',target:'demo',part:1,attempts:1,state:'uncertain',reason:'submission_unconfirmed',acceptedAt:null};
  journal.finish(ack,{outcome:'rejected',retryable:false,receipt:{id:'12345678-1234-4123-8123-123456789abc',routes:[route]}});
  journal.bursts.add('qbit.download-complete',{resource:'x',label:'x',eventId:String(Math.floor(now/1000))},now,windows);
  const out = join(root,'hourly'), archive = join(out,cli('backup',path,out).split(' ')[1]);
  assert.match(cli('verify',archive),/verified full schema 5/);
  const restored = join(root,'restored');
  assert.match(cli('restore',archive,restored),/restored full schema 5/);
  const rp = join(restored,'state.json');
  assert.deepEqual(readFileSync(rp),readFileSync(path));
  assert.equal(new StateStore(rp).getServiceBaseline('fixture'),'checkpoint');
  const rc = new DockerCatalog(rp+'.v2.sqlite');
  assert.equal(rc.policy('container:fixture').severity,'critical');
  assert.deepEqual(rc.panelChange(change),receipt);assert.equal(rc.panelView(change.id).history[0].actor,change.actor);rc.close();
  const rj = new TransitionJournal(rp+'.v2.sqlite');
  assert.deepEqual(rj.pending(now),[saved]);
  assert.deepEqual(rj.receipts.due(now+86400000).map(t=>[t.item.episode_id,t.routes]),[[ack.episode_id,[route]]]);
  assert.equal(rj.bursts.add('qbit.download-complete',{resource:'x',label:'x',eventId:String(Math.floor(now/1000))},now,windows),false);
  assert.equal(rj.bursts.due(now+2000).length,1);
  console.log('OK: restore full schema 5; catalog audit and replay, JSON, Docker policy, pending transition, uncertain receipt, open group; no providers');
} finally { rmSync(root,{recursive:true,force:true}); }

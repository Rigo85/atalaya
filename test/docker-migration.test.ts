import { createRequire } from 'node:module';
import { mkdtempSync, writeFileSync, readFileSync } from 'node:fs';
import { join } from 'node:path';
import { tmpdir } from 'node:os';
import { expect, it } from 'vitest';
import { DockerCatalog } from '../src/docker-catalog.js';
import { TransitionJournal } from '../src/transition-journal.js';
import { transition } from '../src/transitions.js';
const { DatabaseSync } = createRequire(import.meta.url)('node:sqlite') as typeof import('node:sqlite');

it('importa el JSON sin modificarlo, ni confirmar una importación dañada', () => {
  const path = join(mkdtempSync(join(tmpdir(), 'legacy-')), 'state.json'), catalog = new DockerCatalog();
  writeFileSync(path, '{"expectedContainers":"inválido"}');
  expect(() => catalog.importLegacyFile(path)).toThrow('heredado inválido');
  const original = '{"expectedContainers":["old","old",""],"unrelated":true}';
  writeFileSync(path, original); catalog.importLegacyFile(path); catalog.importLegacyFile(path);
  expect(readFileSync(path, 'utf8')).toBe(original);
  expect(catalog.legacy().map(e => e.name)).toEqual(['', 'old']);
  expect(catalog.list()).toEqual([]);
});

it('migra desde v1 de forma idempotente conservando payload, recibo y señales del archivo local', () => {
  const path = join(mkdtempSync(join(tmpdir(), 'catalog-migrate-')), 'state.sqlite');
  const db = new DatabaseSync(path), t = transition('fixture.warning', 'opened', 'fixture');
  db.exec(`CREATE TABLE alerts(episode TEXT,seq INTEGER,payload TEXT,run TEXT,due INTEGER,expires INTEGER,
    result TEXT,terminal INTEGER,PRIMARY KEY(episode,seq));
    CREATE TABLE signals(fingerprint TEXT PRIMARY KEY,episode TEXT,until_ms INTEGER); PRAGMA user_version=1`);
  db.prepare('INSERT INTO alerts VALUES(?,?,?,?,?,?,?,?)').run(t.episode_id, t.sequence, JSON.stringify(t), 'previous', 0, Date.parse(t.valid_until),
    JSON.stringify({ outcome: 'accepted', receipt: { id: 'fixture', routes: [] } }), 1);
  db.prepare('INSERT INTO signals VALUES(?,?,?)').run('fingerprint', t.episode_id, 0);
  const original = db.prepare('SELECT episode,seq,payload,run,due,expires,result,terminal FROM alerts').get();
  const first = new DockerCatalog(path); first.importLegacy(['old']); first.close();
  new DockerCatalog(path).close();
  expect(db.prepare('PRAGMA user_version').get()?.user_version).toBe(5);
  expect(db.prepare('SELECT episode,seq,payload,run,due,expires,result,terminal FROM alerts').get()).toEqual(original);
  expect(db.prepare('SELECT episode FROM signals').get()?.episode).toBe(t.episode_id);
  expect(new TransitionJournal(path).stage(t)).toMatchObject({ outcome: 'deduplicated', receipt: { id: 'fixture' } });
  db.close();
});

it('un esquema futuro no se abre ni se reescribe', () => {
  const path = join(mkdtempSync(join(tmpdir(), 'catalog-migrate-')), 'state.sqlite');
  const db = new DatabaseSync(path); db.exec('PRAGMA user_version=99');
  expect(() => new DockerCatalog(path)).toThrow('versión'); expect(db.prepare('PRAGMA user_version').get()?.user_version).toBe(99);
  expect(db.prepare("SELECT count(*) n FROM sqlite_master WHERE name='docker_policy'").get()?.n).toBe(0);
  db.close();
});

it('abre v2 poblada sin alterar política, muestra ni avisos; no crea grupos retroactivos',()=>{
  const file=join(mkdtempSync(join(tmpdir(),'bursts-migrate-')),'state.sqlite'),c=new DockerCatalog(file);
  c.set('container:demo','expected','critical',0);c.close();
  const db=new DatabaseSync(file);
  db.exec("DROP TABLE docker_panel_changes; DROP TABLE receipt_watch; DROP TABLE burst_compacted; DROP TABLE burst_seen; DROP TABLE burst_end_states; DROP TABLE burst_members; DROP TABLE burst_groups; PRAGMA user_version=2");
  db.exec("INSERT INTO docker_sample VALUES('container:demo',2,1)");
  db.exec("INSERT INTO alerts VALUES('original',1,'{}','old',0,123,NULL,0,0)");
  const original=()=>['alerts','docker_sample','docker_policy','docker_policy_log'].map(t=>db.prepare('SELECT * FROM '+t).all());
  const before=original();
  new DockerCatalog(file).close();new DockerCatalog(file).close();
  expect(original()).toEqual(before);expect(db.prepare('PRAGMA user_version').get()?.user_version).toBe(5);
  expect(db.prepare('SELECT count(*) n FROM burst_groups').get()?.n).toBe(0);
  expect(db.prepare('PRAGMA integrity_check').get()?.integrity_check).toBe('ok');db.close();
});

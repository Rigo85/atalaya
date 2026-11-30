import { closeSync, openSync } from 'node:fs';
import { createRequire } from 'node:module';
import type { DatabaseSync as Sqlite } from 'node:sqlite';

const { DatabaseSync } = createRequire(import.meta.url)('node:sqlite') as typeof import('node:sqlite');

export function openLocalDb(path = ':memory:'): Sqlite {
  if (path !== ':memory:') closeSync(openSync(path, 'a', 0o600));
  const db = new DatabaseSync(path);
  try {
    db.exec('PRAGMA busy_timeout=3000; BEGIN IMMEDIATE');
    const version = Number(db.prepare('PRAGMA user_version').get()?.user_version);
    if (![0, 1, 2, 3, 4, 5].includes(version)) throw new Error('versión de base local desconocida');
    if (version === 0) {
      db.exec(`CREATE TABLE IF NOT EXISTS alerts (
      episode TEXT NOT NULL, seq INTEGER NOT NULL, payload TEXT NOT NULL, run TEXT NOT NULL,
      due INTEGER NOT NULL, expires INTEGER NOT NULL, result TEXT, terminal INTEGER NOT NULL DEFAULT 0,
      PRIMARY KEY (episode,seq));
      CREATE INDEX IF NOT EXISTS alerts_due ON alerts(run,terminal,due);
      CREATE TABLE signals (fingerprint TEXT PRIMARY KEY, episode TEXT NOT NULL, until_ms INTEGER NOT NULL);
      CREATE INDEX signals_until ON signals(until_ms);
      CREATE TRIGGER IF NOT EXISTS close_supersedes_open AFTER INSERT ON alerts WHEN new.seq=2 BEGIN
        UPDATE alerts SET terminal=1,result='{"outcome":"rejected","reason":"superseded","retryable":false}'
        WHERE episode=new.episode AND seq=1 AND terminal=0;
      END;`);
    }
    if (version < 2) db.exec(`
      ALTER TABLE alerts ADD COLUMN withdrawn INTEGER NOT NULL DEFAULT 0;
      CREATE TABLE docker_policy(id TEXT PRIMARY KEY, kind TEXT NOT NULL, severity TEXT NOT NULL,
        revision INTEGER NOT NULL, mute_until INTEGER);
      CREATE TABLE docker_policy_log(id TEXT NOT NULL, revision INTEGER NOT NULL, kind TEXT NOT NULL,
        severity TEXT NOT NULL, mute_until INTEGER, changed_at INTEGER NOT NULL, PRIMARY KEY(id, revision));
      CREATE TABLE docker_sample(id TEXT PRIMARY KEY, instances INTEGER NOT NULL, running INTEGER NOT NULL);
      CREATE TABLE docker_legacy(name TEXT PRIMARY KEY, resolved_id TEXT);
      CREATE TABLE docker_coverage(singleton INTEGER PRIMARY KEY CHECK(singleton=1), imported INTEGER NOT NULL DEFAULT 0,
        sampled_at INTEGER, unavailable INTEGER NOT NULL DEFAULT 1, unidentified INTEGER NOT NULL DEFAULT 0);
      INSERT INTO docker_coverage(singleton) VALUES(1); PRAGMA user_version=2`);
    if (version < 3) db.exec(`
      CREATE TABLE burst_groups(id TEXT PRIMARY KEY,family TEXT NOT NULL,started INTEGER NOT NULL,
        deadline INTEGER NOT NULL,state TEXT NOT NULL DEFAULT 'open' CHECK(state IN ('open','sealed','expired')));
      CREATE INDEX burst_family_window ON burst_groups(family,state,deadline);
      CREATE INDEX burst_due ON burst_groups(state,deadline);
      CREATE TABLE burst_members(id INTEGER PRIMARY KEY,group_id TEXT NOT NULL REFERENCES burst_groups(id),
        resource TEXT NOT NULL,label TEXT NOT NULL,seen INTEGER NOT NULL,event_key TEXT UNIQUE);
      CREATE INDEX burst_children ON burst_members(group_id,resource);
      CREATE TABLE burst_end_states(group_id TEXT NOT NULL REFERENCES burst_groups(id),resource TEXT NOT NULL,status TEXT NOT NULL,
        PRIMARY KEY(group_id,resource));
      PRAGMA user_version=3`);
    if (version < 4) db.exec(`
      CREATE TABLE receipt_watch(episode TEXT NOT NULL,seq INTEGER NOT NULL,id TEXT NOT NULL,
        routes TEXT NOT NULL,status TEXT NOT NULL,next_check INTEGER,last_good INTEGER,last_check INTEGER,
        failures INTEGER NOT NULL DEFAULT 0,last_error TEXT,confirmed_at INTEGER, PRIMARY KEY(episode,seq),
        FOREIGN KEY(episode,seq) REFERENCES alerts(episode,seq));
      CREATE INDEX receipt_due ON receipt_watch(next_check) WHERE next_check IS NOT NULL;
      CREATE INDEX receipt_confirmed ON receipt_watch(confirmed_at) WHERE status='confirmed';
      CREATE INDEX receipt_by_id ON receipt_watch(id);
      INSERT INTO receipt_watch(episode,seq,id,routes,status,next_check)
        SELECT episode,seq,json_extract(result,'$.receipt.id'),json_extract(result,'$.receipt.routes'),'unverified',0
        FROM alerts WHERE json_valid(result) AND length(json_extract(result,'$.receipt.id'))=36
          AND json_type(result,'$.receipt.routes')='array';
      CREATE TABLE burst_compacted(group_id TEXT PRIMARY KEY REFERENCES burst_groups(id),
        members INTEGER NOT NULL,resources INTEGER NOT NULL,end_counts TEXT NOT NULL,compacted_at INTEGER NOT NULL);
      CREATE TABLE burst_seen(event_key TEXT PRIMARY KEY) WITHOUT ROWID;
      CREATE INDEX burst_members_group ON burst_members(group_id,resource);
      PRAGMA user_version=4`);
    if (version < 5) db.exec(`CREATE TABLE docker_panel_changes(request_id TEXT PRIMARY KEY,
      actor TEXT NOT NULL, id TEXT NOT NULL, base_revision INTEGER NOT NULL, prior_kind TEXT NOT NULL,
      kind TEXT NOT NULL, revision INTEGER NOT NULL, changed_at INTEGER NOT NULL,
      UNIQUE(id,revision), FOREIGN KEY(id,revision) REFERENCES docker_policy_log(id,revision));
      PRAGMA user_version=5`);
    db.exec('COMMIT');
    return db;
  } catch (err) { db.close(); throw err; }
}

import { createHash, randomUUID } from 'node:crypto';
import { openLocalDb } from './local-db.js';
import type { Transition } from './transitions.js';
import type { GatewaySendResult } from './gateway.js';
import { BurstStore } from './bursts.js';
import { ReceiptStore } from './receipt-store.js';

/** No reproduce el backlog de otra ejecución a ciegas: el dueño debe revalidarlo. */
export class TransitionJournal {
  private db: ReturnType<typeof openLocalDb>;
  private run = randomUUID();
  readonly bursts: BurstStore;
  readonly receipts: ReceiptStore;

  constructor(path = ':memory:') {
    this.db = openLocalDb(path);
    this.bursts = new BurstStore(this.db);
    this.receipts = new ReceiptStore(this.db);
  }

  signal(t: Transition, key: string): Transition {
    const fingerprint = createHash('sha256').update(JSON.stringify([t.rule_id,key,t.message])).digest('hex');
    const now = Date.parse(t.occurred_at);
    this.db.exec('BEGIN IMMEDIATE');
    try {
      this.db.prepare('DELETE FROM signals WHERE until_ms<=?').run(now);
      const old = this.db.prepare('SELECT payload FROM signals JOIN alerts USING(episode) WHERE seq=1 AND fingerprint=?')
        .get(fingerprint);
      if (!old) {
        this.stage(t);
        this.db.prepare('INSERT INTO signals VALUES (?,?,?)').run(fingerprint, t.episode_id, now + 30_000);
      }
      this.db.exec('COMMIT');
      return old ? JSON.parse(String(old.payload)) as Transition : t;
    } catch (err) { this.db.exec('ROLLBACK'); throw err; }
  }

  stage(t: Transition): GatewaySendResult | undefined {
    const payload = JSON.stringify(t);
    this.db.prepare('INSERT OR IGNORE INTO alerts(episode,seq,payload,run,due,expires) VALUES(?,?,?,?,0,?)')
      .run(t.episode_id, t.sequence, payload, this.run, Date.parse(t.valid_until));
    const row = this.db.prepare('SELECT payload,terminal,result,due,withdrawn FROM alerts WHERE episode=? AND seq=?')
      .get(t.episode_id, t.sequence)!;
    if (row.payload !== payload) throw new Error('local_idempotency_conflict');
    if (row.withdrawn && !row.terminal) return { outcome: 'rejected', reason: 'policy_withdrawn', retryable: false };
    this.db.prepare('UPDATE alerts SET run=? WHERE episode=? AND seq=?').run(this.run, t.episode_id, t.sequence);
    if (row.result && (row.terminal || Number(row.due) > Date.now())) {
      const result = JSON.parse(String(row.result)) as GatewaySendResult;
      return result.outcome === 'accepted' ? { ...result, outcome: 'deduplicated' } : result;
    }
  }

  finish(t: Transition, result: GatewaySendResult): void {
    const terminal = result.outcome !== 'rejected' || result.retryable === false;
    const now=Date.now();
    this.db.exec('BEGIN IMMEDIATE');
    try {
      this.db.prepare('UPDATE alerts SET terminal=?,result=?,due=? WHERE episode=? AND seq=? AND terminal=0')
        .run(Number(terminal), JSON.stringify(result), now + (result.retryAfterMs ?? 60_000), t.episode_id, t.sequence);
      // Incluso si la recuperación superó al POST en vuelo, su recibo sigue siendo evidencia.
      if(result.receipt)this.receipts.record(t,result.receipt,now);
      this.db.exec('COMMIT');
    } catch(err){this.db.exec('ROLLBACK');throw err;}
  }

  withdraw(episode: string): void {
    this.db.prepare('UPDATE alerts SET withdrawn=1 WHERE episode=? AND terminal=0').run(episode);
  }

  pending(now = Date.now()): Transition[] {
    // A sealed legacy download batch has no recoverable completion timestamp. Keep it for audit only.
    this.db.prepare(`UPDATE alerts SET withdrawn=1,terminal=1,result=? WHERE terminal=0 AND withdrawn=0 AND
      EXISTS(SELECT 1 FROM burst_groups g WHERE g.id=alerts.episode AND g.family='qbit.download-complete'
        AND g.state='sealed' AND NOT EXISTS(SELECT 1 FROM burst_members m WHERE m.group_id=g.id
          AND CASE WHEN json_valid(m.event_key) THEN json_type(m.event_key)='array' ELSE 0 END))`)
      .run(JSON.stringify({ outcome:'rejected', reason:'unverified_completion_time', retryable:false }));
    this.db.prepare("UPDATE alerts SET terminal=1,result=? WHERE terminal=0 AND withdrawn=0 AND expires<=?")
      .run(JSON.stringify({ outcome: 'rejected', reason: 'expired', retryable: false }), now);
    return this.db.prepare(`SELECT payload FROM alerts WHERE terminal=0 AND withdrawn=0 AND
      (run=? OR EXISTS(SELECT 1 FROM burst_groups g WHERE g.id=alerts.episode AND g.state='sealed'))
      AND due<=? ORDER BY due,rowid LIMIT 32`)
      .all(this.run, now).map(row => JSON.parse(String(row.payload)) as Transition);
  }
}

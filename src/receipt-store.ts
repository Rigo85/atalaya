import type { DatabaseSync } from 'node:sqlite';
import type { GatewaySendResult, ReceiptRoute } from './gateway.js';
import type { Transition } from './transitions.js';

type Receipt = NonNullable<GatewaySendResult['receipt']>;
interface Task {item:Transition;id:string;routes:ReceiptRoute[];legacy:boolean;failures:number}
const minute=60_000;
const active=(r:ReceiptRoute)=>['pending','uncertain','deferred'].includes(r.state);
const identity=(r:ReceiptRoute)=>JSON.stringify([r.channel,r.target,r.part]);
function classify(item:Transition,routes:ReceiptRoute[],now:number) {
  const required=routes.filter(r=>!(r.channel==='sms' && !item.rule_id.endsWith('.critical') && r.state==='not_applicable' && r.reason==='noncritical'));
  const confirmed=required.length>0 && required.every(r=>r.state==='provider_accepted');
  const status=confirmed?'confirmed':required.some(r=>r.state==='uncertain')?'uncertain':
    required.every(r=>r.state==='simulated')?'simulated':required.some(r=>r.state==='failed')?'failed':
    required.some(r=>r.state==='provider_accepted')?'partial':required.some(active)?'following':'not_delivered';
  const next=required.some(r=>r.state==='pending')?now+30_000:required.some(r=>r.state==='deferred')?now+5*minute:
    required.some(r=>r.state==='uncertain')?now+(now>Date.parse(item.valid_until)+86400000?6*60:5)*minute:null;
  return {status,next,confirmed:confirmed?now:null};
}

export class ReceiptStore {
  constructor(private db:DatabaseSync) {}

  record(item:Transition, receipt:Receipt, now:number):void {
    const s=classify(item,receipt.routes,now);
    this.db.prepare(`INSERT INTO receipt_watch(episode,seq,id,routes,status,next_check,last_good,last_check,confirmed_at)
      VALUES (?,?,?,?,?,?,?,?,?) ON CONFLICT(episode,seq) DO NOTHING`)
      .run(item.episode_id,item.sequence,receipt.id,JSON.stringify(receipt.routes),s.status,s.next,now,now,s.confirmed);
  }

  due(now:number):Task[] {
    return this.db.prepare(`SELECT w.id,w.routes,w.status,w.failures,a.payload FROM receipt_watch w
      JOIN alerts a ON a.episode=w.episode AND a.seq=w.seq WHERE w.next_check<=?
      ORDER BY w.next_check,w.rowid LIMIT 16`).all(now).map(r=>({
        id:String(r.id),item:JSON.parse(String(r.payload)),routes:JSON.parse(String(r.routes)),
        legacy:r.status==='unverified',failures:Number(r.failures)
      }));
  }

  observe(task:Task,routes:ReceiptRoute[],now:number):boolean {
    if(task.routes.length!==routes.length)return false;
    // v3 sólo guardaba el nombre del canal; validar la multiplicidad antes de adoptar las identidades v4.
    if(task.legacy) {
      for(const c of ['sms','telegram'])if(task.routes.filter(r=>r.channel===c).length!==routes.filter(r=>r.channel===c).length)return false;
    } else {
      const incoming=new Map(routes.map(r=>[identity(r),r]));
      for(const old of task.routes) {
        const found=incoming.get(identity(old));
        // Una ruta vencida calculada por GET puede quedar posteriormente marcada como superada.
        if(!found || (!active(old) && (found.state!==old.state || (old.state!=='not_applicable' && found.reason!==old.reason) ||
          found.acceptedAt!==old.acceptedAt || found.attempts!==old.attempts)))return false;
      }
    }
    const s=classify(task.item,routes,now);
    this.db.prepare(`UPDATE receipt_watch SET routes=?,status=?,next_check=?,last_good=?,last_check=?,failures=0,
      last_error=NULL,confirmed_at=coalesce(confirmed_at,?) WHERE episode=? AND seq=? AND id=?`)
      .run(JSON.stringify(routes),s.status,s.next,now,now,s.confirmed,task.item.episode_id,task.item.sequence,task.id);
    return true;
  }

  error(task:Task,reason:string,now:number,retryAfter=0):void {
    const wait=Math.max(retryAfter,Math.min(6*60*minute,minute*2**Math.min(task.failures,9)));
    this.db.prepare(`UPDATE receipt_watch SET failures=failures+1,last_error=?,last_check=?,next_check=?
      WHERE episode=? AND seq=? AND id=?`).run(reason,now,now+wait,task.item.episode_id,task.item.sequence,task.id);
  }
}

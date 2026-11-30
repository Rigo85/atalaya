import { TransitionJournal } from './transition-journal.js';
import type { Transition } from './transitions.js';
import { defaultWindows, type BurstFamily, type BurstWindows, type Member, type Snapshot, type EndState } from './bursts.js';

export interface GatewayConfig {
  url: string;
  apiKey: string;
  burstWindows?: BurstWindows;
}

export type GatewaySendOutcome = 'accepted' | 'deduplicated' | 'rejected';

export interface GatewaySendResult {
  outcome: GatewaySendOutcome;
  status?: number;
  reason?: string;
  retryable?: boolean;
  retryAfterMs?: number;
  receipt?: { id: string; routes: ReceiptRoute[] };
}

export interface ReceiptRoute {
  channel:string; state:string; reason:string; target:string|null; part:number; attempts:number; acceptedAt:string|null;
}

interface Logger {
  warn: (obj: object, msg: string) => void;
  error: (obj: object, msg: string) => void;
}

export type FetchLike = typeof fetch;
type Sleep = (ms: number, signal?: AbortSignal) => Promise<void>;

const RETRY_DELAYS_MS = [0, 2_000, 8_000];
const MAX_RETRY_AFTER_MS = 5 * 60_000;
const MAX_DEFERRED_RETRY_AFTER_MS = 60 * 60_000;

export class GatewayClient {
  private controller = new AbortController();
  private active = new Map<string, Promise<GatewaySendResult>>();
  private timer?: NodeJS.Timeout;
  private draining = false;
  private receiptTimer?: NodeJS.Timeout;
  private refreshing=false;
  private maintenanceAfter=0;
  private burstTimer?: NodeJS.Timeout;
  private flushing = false;

  constructor(
    private cfg: GatewayConfig,
    private log: Logger,
    private fetchFn: FetchLike = fetch,
    private sleepFn: Sleep = sleep,
    private journal = new TransitionJournal(),
  ) {}

  start(snapshot?: Snapshot,onBatch?: (outcome:GatewaySendOutcome)=>void): void {
    if (!this.timer) this.timer = setInterval(() => void this.drain(), 30_000);
    if (!this.receiptTimer) {
      const tick=()=>void this.refreshReceipts().catch(()=>this.log.error({},'no se pudo conciliar la evidencia de entrega'));
      this.receiptTimer=setInterval(tick,30_000);tick();
    }
    if (!this.burstTimer) {
      const tick=()=>void this.flushBursts(snapshot,onBatch).catch(()=>this.log.error({},'no se pudo cerrar el lote'));
      this.burstTimer=setInterval(tick,1000);tick();
    }
  }

  recordBurst(family:BurstFamily,member:Member,now=Date.now()):boolean {
    return this.journal.bursts.add(family,member,now,this.cfg.burstWindows??defaultWindows);
  }

  async flushBursts(snapshot?: Snapshot,onBatch?: (outcome:GatewaySendOutcome)=>void,clock=Date.now):Promise<void> {
    if (this.flushing || this.controller.signal.aborted) return;
    this.flushing=true;
    const ready:Transition[]=[];
    try {
      const observations=new Map<BurstFamily,ReadonlyMap<string,EndState>>();
      for (const group of this.journal.bursts.due(clock()).slice(0,3)) {
        if (!observations.has(group.family)) {
          let end:ReadonlyMap<string,EndState>=new Map();
          if(snapshot && group.family!=='qbit.download-complete') {
            try { end=await snapshot(group.family); } catch { /* Falta de datos no equivale a una recuperación. */ }
          }
          observations.set(group.family,end);
        }
        if (this.controller.signal.aborted) return;
        const item=this.journal.bursts.seal(group,observations.get(group.family)!,clock(),t=>this.journal.stage(t));
        if(item) ready.push(item);
      }
    } finally {this.flushing=false;}
    // Un Gateway lento no impide cerrar las ventanas siguientes.
    await Promise.all(ready.map(async item=>{
      const result=await this.send(item);
      onBatch?.(result.outcome);
    }));
  }

  withdraw(episode: string): void { this.journal.withdraw(episode); }

  /** Independiente del POST: leer acuses no reabre alertas ni usa transportes de entrega. */
  async refreshReceipts(clock=Date.now):Promise<void> {
    if(this.refreshing || this.controller.signal.aborted) return;
    this.refreshing=true;
    try {
      const batch=this.journal.receipts.due(clock());
      for(let i=0;i<batch.length && !this.controller.signal.aborted;i+=4) {
        const reads=await Promise.allSettled(batch.slice(i,i+4).map(async task=>{
          const error=(why:string,delay?:number)=>this.journal.receipts.error(task,why,clock(),delay);
          if(!uuid.test(task.id)) {error('invalid_id');return;}
          let res:Response;
          try {
            res=await this.fetchFn(this.cfg.url+'/api/v2/receipts/'+task.id,{method:'GET',redirect:'error',
              headers:{authorization:'Bearer '+this.cfg.apiKey},
              signal:AbortSignal.any([this.controller.signal,AbortSignal.timeout(5000)])});
          } catch {if(!this.controller.signal.aborted)error('unreachable');return;}
          if(res.status!==200) {
            void res.body?.cancel().catch(()=>{});
            error('http_'+res.status,parseRetryAfterMs(res.headers.get('retry-after'),86_400_000)??undefined);
            return;
          }
          const body=await responseJson(res);
          const receipt=admission(200,body,task.item).receipt;
          if(!receipt || receipt.id!==task.id || !this.journal.receipts.observe(task,receipt.routes,clock())) error('invalid_receipt');
        }));
        if(reads.some(r=>r.status==='rejected'))throw Error('receipt_storage_error');
      }
      if(!this.controller.signal.aborted && clock()>=this.maintenanceAfter) {
        const count=this.journal.bursts.compactConfirmed(clock());
        this.maintenanceAfter=clock()+(count===16?30_000:3_600_000);
      }
    } finally {this.refreshing=false;}
  }

  private async drain(): Promise<void> {
    if (this.draining) return;
    this.draining = true;
    try {
      for (const item of this.journal.pending()) {
        if (this.controller.signal.aborted) break;
        await this.send(item);
      }
    } catch { this.log.error({}, 'no se pudo procesar la bandeja v2'); }
    finally { this.draining = false; }
  }

  stop(): void {
    clearInterval(this.timer);
    clearInterval(this.receiptTimer);
    clearInterval(this.burstTimer);
    this.controller.abort();
  }

  async send(input: Transition, signalKey?: string): Promise<GatewaySendResult> {
    const opts = signalKey ? this.journal.signal(input, signalKey) : input;
    const cached = this.journal.stage(opts);
    if (cached) return cached;
    const key = opts.episode_id + '/' + opts.sequence;
    const running = this.active.get(key);
    if (running) {
      const result = await running;
      return result.outcome === 'accepted' ? { ...result, outcome: 'deduplicated' } : result;
    }
    const attempt = this.post(opts).then(result => {
      this.journal.finish(opts, result);
      return result;
    }).finally(() => this.active.delete(key));
    this.active.set(key, attempt);
    return attempt;
  }

  private async post(opts: Transition): Promise<GatewaySendResult> {
    const payload = JSON.stringify(opts);
    let nextDelayMs = 0;
    for (let attempt = 0; attempt < RETRY_DELAYS_MS.length; attempt++) {
      if (this.controller.signal.aborted) return { outcome: 'rejected', reason: 'shutdown' };
      if (nextDelayMs) {
        try {
          await this.sleepFn(nextDelayMs, this.controller.signal);
        } catch {
          return { outcome: 'rejected', reason: 'shutdown' };
        }
      }
      if (this.controller.signal.aborted) return { outcome: 'rejected', reason: 'shutdown' };
      try {
        if (attempt > 0) {
          const updated = this.journal.stage(opts);
          if (updated) return updated;
        }
        const res = await this.fetchFn(`${this.cfg.url}/api/v2/transitions`, {
          method: 'POST', redirect: 'error',
          headers: {
            authorization: `Bearer ${this.cfg.apiKey}`,
            'content-type': 'application/json',
          },
          body: payload,
          signal: AbortSignal.any([AbortSignal.timeout(10_000), this.controller.signal]),
        });
        if (res.ok) {
          const body = await responseJson(res);
          const result = admission(res.status, body, opts);
          if (result.outcome === 'rejected') this.log.error({ rule: opts.rule_id, reason: result.reason,
            receipt: result.receipt?.id }, 'admisión v2 incompleta');
          return result;
        }
        if (res.status >= 400 && res.status < 500) {
          const body = await responseJson(res);
          const retryAfterMs = parseRetryAfterMs(res.headers.get('retry-after'), MAX_DEFERRED_RETRY_AFTER_MS);
          const retryable = res.status === 429 || res.status === 408;
          const reason = responseReason(body) ?? 'client_error';
          this.log.error({ status: res.status, reason, retryable, retryAfterMs }, 'gateway rechazó la notificación');
          return { outcome: 'rejected', status: res.status, reason, retryable, retryAfterMs: retryAfterMs ?? undefined };
        }
        if (res.status === 503 && (await responseJson(res))?.reason === 'output_paused') {
          return { outcome: 'rejected', status: 503, reason: 'output_paused', retryable: true,
            retryAfterMs: parseRetryAfterMs(res.headers.get('retry-after')) ?? undefined };
        }
        const retryAfterMs = res.status === 503 ? parseRetryAfterMs(res.headers.get('retry-after')) : null;
        nextDelayMs = retryAfterMs ?? RETRY_DELAYS_MS[attempt + 1] ?? 0;
        if (attempt + 1 < RETRY_DELAYS_MS.length) {
          this.log.warn({ status: res.status, retryAfterMs: nextDelayMs }, 'gateway respondió error, reintentando');
        }
      } catch (err) {
        if (this.controller.signal.aborted) return { outcome: 'rejected', reason: 'shutdown' };
        nextDelayMs = RETRY_DELAYS_MS[attempt + 1] ?? 0;
        if (attempt + 1 < RETRY_DELAYS_MS.length) this.log.warn({ err: String(err) }, 'gateway inalcanzable, reintentando');
      }
    }
    this.log.error({ rule: opts.rule_id }, 'transición conservada tras reintentos');
    return { outcome: 'rejected', reason: 'retries_exhausted', retryable: true,
      retryAfterMs: nextDelayMs || undefined };
  }
}

const uuid=/^[a-f\d]{8}(-[a-f\d]{4}){3}-[a-f\d]{12}$/i;
function admission(status: number, b: Record<string, unknown> | null, t: Transition): GatewaySendResult {
  const invalid: GatewaySendResult = { outcome: 'rejected', status, reason: 'invalid_receipt', retryable: true };
  if ((status !== 201 && status !== 200) || !b || typeof b.receipt_id !== 'string' ||
      !uuid.test(b.receipt_id) ||
      b.rule_id !== t.rule_id || b.episode_id !== t.episode_id || b.sequence !== t.sequence ||
      b.transition !== t.transition || b.message !== t.message || b.occurred_at !== t.occurred_at ||
      b.valid_until !== t.valid_until || b.severity !== t.rule_id.split('.').at(-1) ||
      !Array.isArray(b.routes) || !b.routes.length) return invalid;
  const routes: NonNullable<GatewaySendResult['receipt']>['routes'] = [];
  const identities=new Set<string>();
  for (const r of b.routes) {
    if (!r || !['telegram', 'sms'].includes(r.channel) ||
        !['pending', 'simulated', 'provider_accepted', 'deferred', 'uncertain', 'not_applicable', 'failed'].includes(r.state) ||
        typeof r.reason !== 'string' || !/^[a-z][a-z0-9_]{0,79}$/.test(r.reason) ||
        !Number.isSafeInteger(r.part) || r.part<1 || !Number.isSafeInteger(r.attempts) || r.attempts<0 ||
        (r.target_ref!=null && (typeof r.target_ref!=='string' || !/^[a-z][a-z0-9_-]{0,47}$/.test(r.target_ref)))) return invalid;
    const ident=JSON.stringify([r.channel,r.target_ref??null,r.part]);
    if(identities.has(ident))return invalid;
    identities.add(ident);
    if (['pending', 'simulated', 'provider_accepted','failed','uncertain'].includes(r.state) &&
        (typeof r.target_ref !== 'string' || !r.target_ref)) return invalid;
    const confirmed = r.channel === 'telegram'
      ? r.reason === 'telegram_accepted' && Number.isSafeInteger(r.provider_message_id) && r.provider_message_id > 0
      : r.reason === 'goip_done' && r.goip_confirmed === true && r.provider_message_id == null;
    if (r.state === 'provider_accepted' && (!confirmed ||
        typeof r.provider_accepted_at !== 'string' || !Number.isFinite(Date.parse(r.provider_accepted_at)) ||
        r.attempts < 1 || r.simulated_at != null || r.simulated_message_id != null || r.simulated_payload!=null)) return invalid;
    if (r.channel === 'sms' && b.severity !== 'critical' &&
        (r.state !== 'not_applicable' || r.reason !== 'noncritical' || r.attempts!==0 || r.target_ref!=null)) return invalid;
    routes.push({channel:r.channel,state:r.state,reason:r.reason,target:r.target_ref??null,part:r.part,
      attempts:r.attempts,acceptedAt:r.state==='provider_accepted'?r.provider_accepted_at:null});
  }
  if (!['sms', 'telegram'].every(c => routes.some(r => r.channel === c))) return invalid;
  const receipt = { id: b.receipt_id, routes };
  const blocked = routes.find(r => !(r.state === 'pending' || r.state === 'simulated' || r.state === 'provider_accepted' ||
    (r.channel === 'sms' && b.severity !== 'critical' && r.reason === 'noncritical')));
  return blocked ? { outcome: 'rejected', status, receipt, reason: blocked.reason, retryable: false } :
    { outcome: status === 201 ? 'accepted' : 'deduplicated', status, receipt };
}

async function responseJson(response: Response): Promise<Record<string, unknown> | null> {
  try {
    return JSON.parse(await response.text()) as Record<string, unknown>;
  } catch {
    return null;
  }
}

function responseReason(body: Record<string, unknown> | null): string | null {
  if (typeof body?.reason === 'string') return body.reason;
  if (Array.isArray(body?.reasons) && typeof body.reasons[0] === 'string') return body.reasons[0];
  return null;
}

function parseRetryAfterMs(value: string | null, maxMs = MAX_RETRY_AFTER_MS): number | null {
  if (!value) return null;
  const seconds = Number(value);
  if (Number.isFinite(seconds) && seconds >= 0) return Math.min(seconds * 1000, maxMs);
  const dateMs = Date.parse(value);
  if (Number.isNaN(dateMs)) return null;
  return Math.min(Math.max(0, dateMs - Date.now()), maxMs);
}

function sleep(ms: number, signal?: AbortSignal): Promise<void> {
  if (signal?.aborted) return Promise.reject(signal.reason ?? new Error('aborted'));
  return new Promise((resolve, reject) => {
    const onAbort = () => {
      clearTimeout(timer);
      reject(signal?.reason ?? new Error('aborted'));
    };
    const timer = setTimeout(() => {
      signal?.removeEventListener('abort', onAbort);
      resolve();
    }, ms);
    signal?.addEventListener('abort', onAbort, { once: true });
  });
}

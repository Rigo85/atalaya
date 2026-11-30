import http from 'node:http';
import { createHash } from 'node:crypto';
import type { Dispatcher } from '../dispatcher.js';
import { DockerCatalog, identity, parseSnapshot } from '../docker-catalog.js';
import type { EndState } from '../bursts.js';
import type { IncidentManager } from '../incidents.js';
import type { HealthRegistry } from '../health.js';

export interface DockerEventMsg { Type?: string; Action?: string; timeNano?:number|string; Actor?: { ID?: string; Attributes?: Record<string, string> } }
export function decodeDockerEvent(line:string):DockerEventMsg {
  // Docker emite nanosegundos como entero JSON de 64 bits: Number pierde precisión.
  return JSON.parse(line,(key,value,context?:{source?:string})=>
    key==='timeNano' && typeof value==='number' && /^\d+$/.test(context?.source??'') ? context!.source : value);
}
interface Logger { info(obj: object, msg: string): void; warn(obj: object, msg: string): void; error(obj: object, msg: string): void }
export interface DockerWatcherConfig { sockPath: string; downGraceMs: number; ignore: string[]; pollMs?: number }
const cap = 8 * 1024 * 1024;
const incidentKey = (id: string, epoch: number) => 'docker.missing.' + createHash('sha256').update(id + ':' + epoch).digest('hex');

export class DockerWatcher {
  private absent = new Map<string, { since: number; revision: number }>();
  private died = new Map<string, number>();
  private last: number | undefined;
  private reportedEmptyCatalog = false;
  private running = false;
  private streamOk = false;
  private sampling = false;
  private generation = 0;
  private stream?: http.ClientRequest;
  private poll?: NodeJS.Timeout;
  private handshake?: NodeJS.Timeout;
  private reconnect?: NodeJS.Timeout;
  private soon?: NodeJS.Timeout;
  private readonly interval: number;

  constructor(private dispatcher: Dispatcher, private catalog: DockerCatalog, private incidents: IncidentManager,
    private cfg: DockerWatcherConfig, private log: Logger, private health?: HealthRegistry,
    private now: () => number = Date.now) {
    this.interval = cfg.pollMs ?? 30_000;
  }

  async start(): Promise<void> {
    if (this.running) return;
    this.running = true;
    this.gap('esperando snapshot Docker');
    this.streamEvents();
    this.poll = setInterval(() => void this.refresh(), this.interval);
    await this.refresh();
  }

  stop(): void {
    this.running = false;
    this.streamOk = false;
    clearTimeout(this.handshake); clearTimeout(this.soon); clearTimeout(this.reconnect); clearInterval(this.poll);
    this.soon = this.reconnect = this.poll = undefined;
    this.stream?.destroy();
    this.gap('watcher detenido');
  }

  gap(reason: string): void {
    this.generation++;
    this.last = undefined;
    this.absent.clear();
    this.died.clear();
    this.catalog.gap();
    const expected = this.catalog.list().filter(row => row.kind === 'expected');
    this.incidents.dockerCoverage(new Set(expected.map(row => incidentKey(row.id, row.epoch))), new Set());
    this.health?.disconnected('docker', reason);
  }

  async applySnapshot(raw: unknown): Promise<void> {
    const now = this.now();
    const sample = this.catalog.sample(raw, this.cfg.ignore, now);
    if (this.last === undefined || now < this.last || now - this.last > 2 * this.interval) {
      this.absent.clear();
      this.incidents.dockerCoverage(undefined, new Set());
    }
    this.last = now;
    const rows = this.catalog.list();
    const expected = rows.filter(row => row.kind === 'expected');
    this.incidents.dockerCoverage(new Set(expected.map(r => incidentKey(r.id, r.epoch))),
      new Set(expected.filter(r => r.running && (r.mute_until ?? 0) <= now).map(r => incidentKey(r.id, r.epoch))));
    const unknown = Number(this.catalog.coverage().unidentified);
    const work: Promise<unknown>[] = [];
    if (sample.discoveries) work.push(this.dispatcher.emit({ level: 'info', tag: 'docker.discovery', count: sample.discoveries }));
    if (!expected.length && !this.reportedEmptyCatalog) work.push(this.dispatcher.emit({ level: 'info', tag: 'docker.catalog-empty' }));
    this.reportedEmptyCatalog = !expected.length;
    const observed = new Set<string>();
    for (const row of expected) {
      if (row.kind !== 'expected' || (row.mute_until ?? 0) > now) continue;
      observed.add(row.id);
      const key = incidentKey(row.id, row.epoch);
      if (row.running > 0) {
        this.absent.delete(row.id);
        work.push(this.incidents.observe({ key, severity: 'ok', message: 'DOCKER: ' + row.id + ' en ejecución' }));
      } else if ([...sample.ambiguous].some(prefix => row.id.startsWith(prefix))) {
        // Una instancia anónima independiente no puede ser la réplica de otro proyecto Compose.
        this.absent.delete(row.id);
      } else {
        const first = this.absent.get(row.id);
        if (!first || first.revision !== row.revision) this.absent.set(row.id, { since: now, revision: row.revision });
        else if (now - first.since >= this.cfg.downGraceMs)
          work.push(this.incidents.observe({ key, severity: row.severity, message: 'DOCKER: ' + row.id + ' sin instancias en ejecución tras la gracia' }));
      }
    }
    for (const id of this.absent.keys()) if (!observed.has(id)) this.absent.delete(id);
    for (const [id, at] of this.died) if (now - at > this.cfg.downGraceMs) this.died.delete(id);
    if (unknown || !expected.length || !this.streamOk) this.health?.disconnected('docker', unknown ?
      'snapshot con identidades sin resolver' : !expected.length ? 'sin servicios esperados declarados' : 'stream Docker desconectado');
    else this.health?.connected('docker');
    await Promise.all(work);
  }

  async handleEvent(e: DockerEventMsg): Promise<void> {
    if (e.Type !== 'container') return;
    const a = e.Actor?.Attributes ?? {};
    const action = e.Action ?? '';
    if (!['start', 'stop', 'die', 'oom', 'destroy', 'rename', 'pause', 'unpause', 'create', 'restart'].includes(action) &&
      !action.startsWith('health_status')) return;
    this.schedule();
    const who = identity(a.name, a, e.Actor?.ID);
    if (!who) return;
    const p = this.catalog.policy(who.id);
    if (p?.kind === 'retired' || p?.kind === 'ignored' || (p?.mute_until ?? 0) > this.now()) return;
    if (!p && a.name && this.cfg.ignore.some(v => a.name!.includes(v))) return;
    const failed = action === 'die' && /^\d+$/.test(a.exitCode ?? '') && Number(a.exitCode) !== 0;
    const info = (tag: string) => this.dispatcher.emit({ level: 'info', tag });
    if (!p || p.kind === 'job') {
      if (failed && p?.kind === 'job') await this.dispatcher.emit({
        level: p.severity, tag: 'docker.job-failed',
        message: 'DOCKER: tarea ' + who.id + ' terminó con error', dedupKey: 'job:' + (e.Actor?.ID || who.id)
      });
      else if (failed) await info('docker.unclassified-exit');
      return;
    }
    const member = JSON.stringify([who.id, e.Actor?.ID ?? a.name]);
    if (action === 'die') {
      if (failed) this.died.set(member, this.now());
      else await info('docker.stop');
    } else if (action === 'start' || action === 'restart') {
      const died = this.died.get(member);
      this.died.delete(member);
      if (action==='restart' || (died !== undefined && this.now() - died <= this.cfg.downGraceMs)) await this.dispatcher.emit({
        level: 'warning', tag: 'docker.restart', member:{resource:who.id,label:who.id,
          eventId:e.Actor?.ID && (typeof e.timeNano==='string' || Number.isSafeInteger(e.timeNano))
            ? JSON.stringify([e.Actor.ID,e.timeNano,action]) : undefined}
      });
      else await info('docker.start');
    } else if (action === 'oom' || action === 'health_status: unhealthy') {
      const oom = action === 'oom';
      await this.dispatcher.emit({
        level: oom ? p.severity : 'warning', tag: oom ? 'docker.oom' : 'docker.unhealthy',
        message: 'DOCKER: ' + who.id + (oom ? ' sin memoria (OOM)' : ' reporta unhealthy'), dedupKey: action + ':' + who.id
      });
    }
  }

  private schedule(): void {
    if (!this.running || this.soon) return;
    this.soon = setTimeout(() => { this.soon = undefined; void this.refresh(); }, 500);
  }
  private async refresh(): Promise<void> {
    if (!this.running || this.sampling) return;
    this.sampling = true;
    const gen = this.generation;
    try {
      const raw = await this.readSnapshot();
      if (this.running && gen === this.generation) await this.applySnapshot(raw);
    } catch {
      if (this.running && gen === this.generation) this.gap('snapshot Docker no verificable');
    } finally { this.sampling = false; }
  }
  async currentStates():Promise<Map<string,EndState>> {
    const {instances,ambiguous}=parseSnapshot(await this.readSnapshot());
    const states=new Map<string,EndState>();
    for(const item of instances){
      const next=item.running?'running':'down',before=states.get(item.id);
      states.set(item.id,before && before!==next?'partial':next);
    }
    for(const id of states.keys())if([...ambiguous].some(prefix=>id.startsWith(prefix)))states.set(id,'unknown');
    return states;
  }
  private readSnapshot(): Promise<unknown> {
    return new Promise((resolve, reject) => {
      const req = http.get({ socketPath: this.cfg.sockPath, path: '/containers/json?all=1', signal: AbortSignal.timeout(5000) }, res => {
        if (res.statusCode !== 200) { res.resume(); reject(new Error('snapshot HTTP')); return; }
        const chunks: Buffer[] = [];
        let bytes = 0;
        res.on('data', (chunk: Buffer) => {
          if ((bytes += chunk.length) > cap) { req.destroy(new Error('snapshot demasiado grande')); return; }
          chunks.push(chunk);
        });
        res.once('error', reject);
        res.once('end', () => {
          try { resolve(JSON.parse(Buffer.concat(chunks).toString('utf8'))); } catch (err) { reject(err); }
        });
      });
      req.once('error', reject);
    });
  }
  private streamEvents(): void {
    if (!this.running) return;
    const path = '/events?filters=' + encodeURIComponent(JSON.stringify({ type: ['container'] }));
    const req = http.get({ socketPath: this.cfg.sockPath, path }, res => {
      if (req !== this.stream || !this.running) { res.destroy(); return; }
      clearTimeout(this.handshake);
      if (res.statusCode !== 200) { res.resume(); lost(); return; }
      this.streamOk = true;
      this.schedule();
      let buffer = '';
      res.setEncoding('utf8');
      res.on('data', (chunk: string) => {
        if (!this.running || this.stream !== req) return;
        buffer += chunk;
        if (buffer.length > cap) { lost(); return; }
        let index: number;
        while ((index = buffer.indexOf('\n')) >= 0) {
          const line = buffer.slice(0, index).trim(); buffer = buffer.slice(index + 1);
          if (!line) continue;
          try {
            const event = decodeDockerEvent(line);
            void this.handleEvent(event).catch(() => this.log.error({}, 'evento Docker no procesado'));
            this.health?.event('docker');
          } catch { this.log.warn({}, 'evento Docker inválido'); }
        }
      });
      res.once('end', lost); res.once('error', lost); res.once('close', lost);
    });
    const lost = () => {
      if (!this.running || this.stream !== req) return;
      clearTimeout(this.handshake);
      this.stream = undefined; this.streamOk = false;
      req.destroy();
      this.gap('stream Docker desconectado');
      this.reconnect = setTimeout(() => { this.reconnect = undefined; this.streamEvents(); }, 10_000);
    };
    this.stream = req;
    this.handshake = setTimeout(lost, 5000);
    req.once('error', lost);
  }
}

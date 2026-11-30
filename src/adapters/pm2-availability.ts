import { createHash } from 'node:crypto';
import type { EndState } from '../bursts.js';
import type { HealthRegistry } from '../health.js';
import type { IncidentManager } from '../incidents.js';

export type ProcessSnapshot = { epoch: number; states: ReadonlyMap<string, EndState> };
const interval = 30_000;
const grace = 90_000;

export function warningProcesses(entries: string[], self: string): ReadonlySet<string> {
  const out = new Set<string>();
  for (const entry of entries) {
    if (!/^[A-Za-z0-9_.-]{1,128}\/[A-Za-z0-9_.-]{1,128}$/.test(entry))
      throw Error('PM2_EXPECTED_WARNING requiere identidades namespace/nombre exactas');
    const [ns, name] = entry.split('/');
    if (name === self || name === 'notification-gateway') throw Error('proceso reservado para regla específica');
    out.add(JSON.stringify([ns,name]));
  }
  return out;
}

export class Pm2Availability {
  private timer?: NodeJS.Timeout;
  private busy = false;
  private generation = 0;
  private last?: { epoch: number; at: number };
  private sampleView?: {at:number; available:boolean; states:ReadonlyMap<string,EndState>};
  projection() { return this.sampleView; }
  private absent = new Map<string, number>();
  private targets: { resource: string; incident: string; label: string }[];

  constructor(resources: ReadonlySet<string>, private sample: () => Promise<ProcessSnapshot | undefined>,
    private incidents: IncidentManager, private health: HealthRegistry,
    private log: { error(obj:object,message:string):void }, private now = Date.now, private project=false) {
    this.targets = [...resources].map(resource => ({ resource,
      incident:'pm2.missing.'+createHash('sha256').update(resource).digest('hex'), label:JSON.parse(resource).join('/') }));
    if (this.targets.length || project) health.register('pm2-availability');
  }
  start(): void {
    if (this.timer || (!this.targets.length && !this.project)) return;
    const run = () => void this.tick().catch(() => this.log.error({},'no se pudo registrar el estado PM2'));
    this.timer = setInterval(run,interval); run();
  }
  stop(): void {
    clearInterval(this.timer); this.timer = undefined; this.generation++; this.last = undefined;
  }
  private gap(): void {
    if(this.sampleView) this.sampleView.available=false;
    this.absent.clear(); this.last = undefined;
    for (const t of this.targets) this.incidents.breakHealthyStreak(t.incident);
  }
  async tick(): Promise<void> {
    if (this.busy || (!this.targets.length && !this.project)) return;
    this.busy = true;
    const generation = this.generation;
    try {
      const sample = await this.sample().catch(() => undefined);
      if (generation !== this.generation) return;
      if (!sample) {
        this.gap(); this.health.disconnected('pm2-availability','listado PM2 no verificable'); return;
      }
      const at = this.now();
      if (!this.last || sample.epoch !== this.last.epoch || at < this.last.at || at-this.last.at > 2*interval) this.gap();
      this.last = {epoch:sample.epoch, at};
      if(this.project) this.sampleView={at,available:true,states:sample.states};
      this.health.connected('pm2-availability');
      const work: Promise<void>[] = [];
      for (const t of this.targets) {
        const status = sample.states.get(t.resource);
        if (status === 'running') {
          this.absent.delete(t.resource);
          work.push(this.incidents.observe({key:t.incident,severity:'ok',message:'PM2: '+t.label+' en línea'}));
          continue;
        }
        this.incidents.breakHealthyStreak(t.incident);
        if (status === 'unknown' || status === 'partial') { this.absent.delete(t.resource); continue; }
        // Solo una lista completa permite interpretar una identidad ausente como cero réplicas.
        const since = this.absent.get(t.resource) ?? at;
        this.absent.set(t.resource,since);
        if (at-since >= grace) work.push(this.incidents.observe({key:t.incident,severity:'warning',
          message:'PM2: '+t.label+' sin instancias en línea tras la gracia'}));
      }
      await Promise.all(work);
    } finally { this.busy = false; }
  }
}

import { openLocalDb } from './local-db.js';
import { existsSync, readFileSync } from 'node:fs';

export type Kind = 'expected' | 'job' | 'retired' | 'ignored';
export type Severity = 'warning' | 'critical';
export interface Policy { id: string; kind: Kind; severity: Severity; revision: number; mute_until: number | null }
export interface PanelChange {id:string; revision:number; kind:'expected'|'retired'; requestId:string; actor:string}
export class PanelError extends Error {
  constructor(readonly status:number,readonly reason:string){super(reason);}
}
type SampleRow = { instances: number; running: number; epoch: number };
type CatalogRow = SampleRow & (Policy | { id: string; kind: 'candidate' | 'oneoff'; severity: null; revision: 0; mute_until: null });
interface Identity { id: string; name?: string }
interface Instance extends Identity { running: boolean }

const component = /^[A-Za-z0-9][A-Za-z0-9_.-]{0,127}$/;
export function logicalId(value: string): boolean {
  const [type, resource, ...extra] = value.split(':');
  const parts = resource?.split('/') ?? [];
  return !extra.length && parts.length === (type === 'container' ? 1 : 2) &&
    ['compose', 'container', 'job'].includes(type!) && parts.every(p => component.test(p));
}

export function identity(name: string | undefined, labels: Record<string, string>, instance?: string): Identity | undefined {
  const project = labels['com.docker.compose.project'], service = labels['com.docker.compose.service'];
  const single = labels['com.docker.compose.oneoff']?.toLowerCase();
  if (project !== undefined || service !== undefined || single !== undefined) {
    if (!project || !service || !component.test(project) || !component.test(service) ||
      (single !== undefined && !['true', 'false'].includes(single))) return;
    return { id: (single === 'true' ? 'job:' : 'compose:') + project + '/' + service, name };
  }
  if (!name || !component.test(name) || (name.length >= 12 && instance?.startsWith(name))) return;
  return { id: 'container:' + name, name };
}

function record(v: unknown): v is Record<string, unknown> { return !!v && typeof v === 'object' && !Array.isArray(v); }

export function parseSnapshot(raw: unknown): { instances: Instance[]; unknown: number; ambiguous: Set<string> } {
  if (!Array.isArray(raw)) throw new Error('snapshot Docker no es una lista');
  const instances: Instance[] = [];
  let unknown = 0;
  const ambiguous = new Set<string>();
  for (const row of raw) {
    if (!record(row) || !Array.isArray(row.Names) || !row.Names.every(n => typeof n === 'string') ||
      typeof row.Id !== 'string' || !row.Id || !record(row.Labels ?? {}) ||
      typeof row.State !== 'string' || !['running', 'exited', 'created', 'dead', 'paused', 'restarting', 'removing'].includes(row.State))
      throw new Error('snapshot Docker incompleto');
    const labels = row.Labels ?? {};
    if (!Object.values(labels).every(v => typeof v === 'string')) throw new Error('etiquetas Docker inválidas');
    const name = row.Names.map(n => n.replace(/^\//, '')).find(n => component.test(n));
    const who = identity(name, labels as Record<string, string>, row.Id);
    if (who) instances.push({ ...who, running: row.State === 'running' });
    else {
      unknown++;
      const attrs = labels as Record<string, string>, project = attrs['com.docker.compose.project'];
      const compose = Object.keys(attrs).some(k => ['com.docker.compose.project', 'com.docker.compose.service', 'com.docker.compose.oneoff'].includes(k));
      if (row.State === 'running' && attrs['com.docker.compose.oneoff']?.toLowerCase() !== 'true') {
        ambiguous.add(compose ? (project && component.test(project) ? 'compose:' + project + '/' : 'compose:') : 'container:');
      }
    }
  }
  return { instances, unknown, ambiguous };
}

export class DockerCatalog {
  private db: ReturnType<typeof openLocalDb>;
  private ambiguous?: ReadonlySet<string>;
  constructor(path = ':memory:') { this.db = openLocalDb(path); }
  close(): void { this.db.close(); }
  private tx<T>(fn: () => T): T {
    this.db.exec('BEGIN IMMEDIATE');
    try { const result = fn(); this.db.exec('COMMIT'); return result; }
    catch (err) { this.db.exec('ROLLBACK'); throw err; }
  }

  importLegacyFile(path: string): void {
    if (this.db.prepare('SELECT imported FROM docker_coverage').get()!.imported || !existsSync(path)) return;
    const raw: unknown = JSON.parse(readFileSync(path, 'utf8'));
    if (!record(raw)) throw new Error('estado heredado inválido');
    if (!('expectedContainers' in raw)) return;
    if (!Array.isArray(raw.expectedContainers) || !raw.expectedContainers.every(n => typeof n === 'string'))
      throw new Error('inventario heredado inválido; no se importó');
    this.importLegacy(raw.expectedContainers);
  }
  importLegacy(names: string[]): void {
    this.tx(() => {
      if (this.db.prepare('SELECT imported FROM docker_coverage').get()!.imported) return;
      const add = this.db.prepare('INSERT OR IGNORE INTO docker_legacy(name) VALUES(?)');
      for (const name of names) add.run(name);
      this.db.exec('UPDATE docker_coverage SET imported=1');
    });
  }
  legacy(): { name: string; resolved_id: string | null }[] {
    return this.db.prepare('SELECT * FROM docker_legacy ORDER BY name').all() as unknown as { name: string; resolved_id: string | null }[];
  }

  policy(id: string): Policy | undefined {
    return this.db.prepare('SELECT * FROM docker_policy WHERE id=?').get(id) as unknown as Policy | undefined;
  }
  set(id: string, kind: Kind, severity: Severity, revision: number, until: number | null = null): void {
    if (!logicalId(id) || !['expected', 'job', 'retired', 'ignored'].includes(kind) || !['critical', 'warning'].includes(severity) ||
      !Number.isSafeInteger(revision) || revision < 0 || (id.startsWith('job:') && kind === 'expected') ||
      (until !== null && (!Number.isSafeInteger(until) || until <= Date.now())))
      throw new Error('identidad, clasificación, revisión o vencimiento inválidos');
    this.tx(() => {
      const current = this.policy(id);
      if ((current?.revision ?? 0) !== revision) throw new Error('revisión obsoleta: vuelva a listar');
      if (current?.kind === kind && current.severity === severity && current.mute_until === until) return;
      this.store(id,kind,severity,revision+1,until,Date.now());
    });
  }
  private store(id:string,kind:Kind,severity:Severity,rev:number,until:number|null,now:number) {
    const values=[id,kind,severity,rev,until] as const;
    this.db.prepare('INSERT OR REPLACE INTO docker_policy(id,kind,severity,revision,mute_until) VALUES(?,?,?,?,?)').run(...values);
    this.db.prepare('INSERT INTO docker_policy_log(id,kind,severity,revision,mute_until,changed_at) VALUES(?,?,?,?,?,?)').run(...values,now);
  }
  private panelRow(id:string){
    if(!logicalId(id))throw new PanelError(400,'invalid_service');
    const policy=this.policy(id);
    if(!policy && !this.db.prepare('SELECT 1 FROM docker_sample WHERE id=?').get(id))throw new PanelError(404,'unknown_service');
    const kind=policy?.kind??(id.startsWith('job:')?'oneoff':'candidate');
    let blocked:string|null=null;
    if(id.startsWith('job:')||kind==='job'||kind==='ignored')blocked='protected_kind';
    else if(policy?.severity==='critical')blocked='critical_policy';
    else if((policy?.mute_until??0)>Date.now())blocked='maintenance';
    else if(!policy){
      const c=this.coverage(),age=Date.now()-Number(c.sampled_at);
      if(c.unavailable || !c.sampled_at || age<0 || age>=60000 || !this.ambiguous ||
        [...this.ambiguous].some(p=>id.startsWith(p)))blocked='unverified_sample';
    }
    return {id,kind,revision:policy?.revision??0,blocked};
  }
  panelView(id:string){
    this.db.exec('BEGIN');
    try{
      const row=this.panelRow(id);
      const history=this.db.prepare(`SELECT l.revision,l.kind,l.changed_at AS "changedAt",p.actor,p.prior_kind AS "priorKind",p.request_id AS "requestId"
        FROM docker_policy_log l LEFT JOIN docker_panel_changes p USING(id,revision)
        WHERE l.id=? ORDER BY l.revision DESC LIMIT 20`).all(id);
      this.db.exec('COMMIT');return {...row,history};
    }catch(e){this.db.exec('ROLLBACK');throw e;}
  }
  panelChange(input:PanelChange) {
    const {id,revision,kind,requestId,actor}=input;
    if(!logicalId(id)||!Number.isSafeInteger(revision)||revision<0||!['expected','retired'].includes(kind)||
      typeof actor!=='string'||!actor.trim()||actor.length>60||/[\x00-\x1f\x7f]/u.test(actor)||
      !/^[a-f0-9]{8}-[a-f0-9]{4}-4[a-f0-9]{3}-[89ab][a-f0-9]{3}-[a-f0-9]{12}$/.test(requestId))throw new PanelError(400,'invalid_change');
    return this.tx(()=>{
      const receipt=()=>this.db.prepare(`SELECT id,actor,base_revision AS "baseRevision",prior_kind AS "priorKind",kind,
        revision,changed_at AS "changedAt",request_id AS "requestId" FROM docker_panel_changes WHERE request_id=?`).get(requestId);
      const prior=receipt();
      if(prior){
        if(prior.id!==id||prior.actor!==actor||prior.kind!==kind||prior.baseRevision!==revision)throw new PanelError(409,'request_conflict');
        return prior;
      }
      const row=this.panelRow(id);
      if(row.revision!==revision)throw new PanelError(409,'revision_conflict');
      if(row.blocked)throw new PanelError(409,row.blocked);
      if(row.kind===kind)throw new PanelError(409,'unchanged');
      const now=Date.now();
      this.store(id,kind,'warning',revision+1,null,now);
      this.db.prepare('INSERT INTO docker_panel_changes VALUES(?,?,?,?,?,?,?,?)')
        .run(requestId,actor,id,revision,row.kind,kind,revision+1,now);
      return receipt()!;
    });
  }
  coverage() { return this.db.prepare('SELECT sampled_at,unavailable,unidentified FROM docker_coverage').get()!; }
  gap(): void { this.db.exec('UPDATE docker_coverage SET unavailable=1'); this.ambiguous=undefined; }
  ambiguousAtLastSample(): ReadonlySet<string> | undefined { return this.ambiguous; }
  list(): CatalogRow[] {
    return this.db.prepare(`SELECT p.*,(SELECT coalesce(max(revision),0) FROM docker_policy_log l
        WHERE l.id=p.id AND l.kind!='expected') epoch,coalesce(s.instances,0) instances,coalesce(s.running,0) running
      FROM docker_policy p LEFT JOIN docker_sample s USING(id) UNION ALL
      SELECT s.id,CASE WHEN s.id LIKE 'job:%' THEN 'oneoff' ELSE 'candidate' END,NULL,0,NULL,0,s.instances,s.running
      FROM docker_sample s WHERE NOT EXISTS (SELECT 1 FROM docker_policy p WHERE p.id=s.id) ORDER BY id`).all() as unknown as CatalogRow[];
  }
  history(id: string) { return this.db.prepare('SELECT * FROM docker_policy_log WHERE id=? ORDER BY revision').all(id); }

  sample(raw: unknown, ignore: string[], now: number) {
    const { instances, unknown, ambiguous } = parseSnapshot(raw);
    const result=this.tx(() => {
      const previous = new Set(this.db.prepare('SELECT id FROM docker_sample').all().map(r => r.id));
      this.db.exec('DELETE FROM docker_sample');
      const seen = this.db.prepare(`INSERT INTO docker_sample VALUES(?,1,?) ON CONFLICT(id) DO UPDATE SET
        instances=instances+1,running=running+excluded.running`);
      const link = this.db.prepare('UPDATE docker_legacy SET resolved_id=? WHERE name=? AND resolved_id IS NULL');
      const discovered = new Set<string>();
      for (const item of instances) {
        const known = this.policy(item.id);
        if (item.name && ignore.some(p => item.name!.includes(p)) && !known) continue;
        seen.run(item.id, Number(item.running));
        if (item.name) link.run(item.id, item.name);
        if (!known && !previous.has(item.id)) discovered.add(item.id);
      }
      this.db.prepare('UPDATE docker_coverage SET sampled_at=?,unavailable=0,unidentified=?').run(now, unknown);
      return { discoveries: discovered.size, ambiguous };
    });
    this.ambiguous=ambiguous;
    return result;
  }
}

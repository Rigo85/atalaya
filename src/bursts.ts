import { createHash, randomUUID } from 'node:crypto';
import type { DatabaseSync } from 'node:sqlite';
import { transition, type Transition } from './transitions.js';

const rules = {
  'pm2.restart': ['PM2','pm2.restart.activity','activity'],
  'docker.restart': ['Docker','docker.restart.warning','opened'],
  'qbit.download-complete': ['qBittorrent','qbit.download-complete.activity','activity'],
} as const;
export type BurstFamily = keyof typeof rules;
export type EndState = 'running' | 'partial' | 'down' | 'unknown';
export type Snapshot = (family: BurstFamily) => Promise<ReadonlyMap<string,EndState>>;
export interface Member { resource: string; label: string; eventId?: string }
export interface BurstWindows { restartMs: number; downloadMs: number }
export const defaultWindows: BurstWindows = { restartMs:30_000, downloadMs:120_000 };
interface Group { id:string; family:BurstFamily; deadline:number }
interface Entry {resource:string; label:string; n:number}
const hour = 3_600_000;
export function downloadAge(seconds: unknown, now = Date.now()): 'recent' | 'historical' | 'invalid' {
  if (typeof seconds !== 'number' || !Number.isSafeInteger(seconds) || seconds <= 0 ||
      !Number.isSafeInteger(seconds * 1000) || seconds * 1000 > now) return 'invalid';
  return now - seconds * 1000 < hour ? 'recent' : 'historical';
}
const printable = (s:string) => Array.from(s.replace(/[\p{Cc}\p{Cf}\p{Cs}]/gu,' ').trim()).slice(0,160).join('') || '(sin etiqueta)';

export function groupFamily(tag:string, level:string): BurstFamily | undefined {
  if (tag==='docker.restart' && level==='warning') return tag;
  if ((tag==='pm2.restart' || tag==='qbit.download-complete') && level==='event') return tag;
}

export class BurstStore {
  constructor(private db:DatabaseSync) {}

  add(family:BurstFamily, member:Member, now:number, windows:BurstWindows): boolean {
    if (!member.resource || !member.label.trim()) throw Error('miembro de lote sin identidad');
    const width=family==='qbit.download-complete'?windows.downloadMs:windows.restartMs;
    if (!Number.isSafeInteger(width) || width<1000 || width>120_000) throw Error('ventana de lote inválida');
    const legacyKey=member.eventId ? createHash('sha256').update(JSON.stringify([family,member.resource,member.eventId])).digest('hex') : null;
    const download=family==='qbit.download-complete', seconds=Number(member.eventId);
    if(download && downloadAge(seconds,now)!=='recent') return false;
    // Keep the observed time in seen. The new key also preserves the source time across restarts.
    const key=download ? JSON.stringify([seconds,legacyKey]) : legacyKey;
    this.db.exec('BEGIN IMMEDIATE');
    try {
      if (key && this.db.prepare('SELECT 1 FROM burst_members WHERE event_key IN (?,?) UNION ALL SELECT 1 FROM burst_seen WHERE event_key IN (?,?) LIMIT 1').get(key,legacyKey,key,legacyKey)) {
        this.db.exec('COMMIT'); return false;
      }
      const old=this.db.prepare("SELECT id FROM burst_groups WHERE family=? AND state='open' AND started<=? AND deadline>? ORDER BY started DESC LIMIT 1").get(family,now,now);
      const id=old ? String(old.id) : randomUUID();
      // Close early if holding for the entire batching interval would use up the last minute.
      const expiry=seconds*1000+hour;
      const deadline=download ? Math.min(now+width,expiry-1,Math.max(now+1000,expiry-60_000)) : now+width;
      if (!old) this.db.prepare('INSERT INTO burst_groups(id,family,started,deadline) VALUES(?,?,?,?)').run(id,family,now,deadline);
      else if(download) this.db.prepare('UPDATE burst_groups SET deadline=min(deadline,?) WHERE id=?').run(deadline,id);
      this.db.prepare('INSERT INTO burst_members(group_id,resource,label,seen,event_key) VALUES(?,?,?,?,?)')
        .run(id,member.resource,printable(member.label),now,key);
      this.db.exec('COMMIT'); return true;
    } catch(err){this.db.exec('ROLLBACK');throw err;}
  }

  due(now:number):Group[] {
    // Un grupo vencido se archiva, nunca recibe una hora de vigencia nueva al reiniciar.
    this.db.prepare("UPDATE burst_groups SET state='expired' WHERE state='open' AND deadline<=?").run(now-hour);
    return this.db.prepare("SELECT id,family,deadline FROM burst_groups WHERE state='open' AND deadline<=? ORDER BY deadline,id LIMIT 32").all(now) as unknown as Group[];
  }

  compactConfirmed(now:number):number {
    const cutoff=now-30*24*hour;
    this.db.exec('BEGIN IMMEDIATE');
    try {
      const groups=this.db.prepare(`SELECT g.id FROM receipt_watch w JOIN burst_groups g ON g.id=w.episode
        WHERE w.seq=1 AND w.status='confirmed' AND w.confirmed_at<=? AND g.state='sealed' AND g.deadline<=?
        AND NOT EXISTS(SELECT 1 FROM burst_compacted c WHERE c.group_id=g.id)
        AND NOT EXISTS(SELECT 1 FROM alerts a LEFT JOIN receipt_watch rr ON rr.episode=a.episode AND rr.seq=a.seq
          WHERE a.episode=g.id AND (a.terminal<>1 OR a.withdrawn<>0 OR rr.status IS NOT 'confirmed'
          OR rr.confirmed_at IS NULL OR rr.confirmed_at>?))
        AND (g.family='qbit.download-complete' OR NOT EXISTS(
          SELECT 1 FROM burst_members m WHERE m.group_id=g.id AND NOT EXISTS(
            SELECT 1 FROM burst_end_states e WHERE e.group_id=g.id AND e.resource=m.resource AND e.status='running')))
        ORDER BY w.confirmed_at,g.id LIMIT 16`).all(cutoff,cutoff,cutoff);
      for(const g of groups) {
        const id=String(g.id);
        const n=this.db.prepare('SELECT count(*) members,count(DISTINCT resource) resources FROM burst_members WHERE group_id=?').get(id)!;
        const end=this.db.prepare('SELECT status,count(*) n FROM burst_end_states WHERE group_id=? GROUP BY status').all(id);
        this.db.prepare('INSERT INTO burst_compacted VALUES(?,?,?,?,?)')
          .run(id,n.members!,n.resources!,JSON.stringify(Object.fromEntries(end.map(r=>[String(r.status),Number(r.n)]))),now);
        this.db.prepare('INSERT INTO burst_seen SELECT event_key FROM burst_members WHERE group_id=? AND event_key IS NOT NULL').run(id);
        this.db.prepare('DELETE FROM burst_end_states WHERE group_id=?').run(id);
        this.db.prepare('DELETE FROM burst_members WHERE group_id=?').run(id);
      }
      this.db.exec('COMMIT');return groups.length;
    } catch(err){this.db.exec('ROLLBACK');throw err;}
  }

  seal(group:Group, end:ReadonlyMap<string,EndState>, now:number, stage:(t:Transition)=>unknown):Transition|undefined {
    this.db.exec('BEGIN IMMEDIATE');
    try {
      const changed=this.db.prepare("UPDATE burst_groups SET state=? WHERE id=? AND state='open' AND deadline<=?")
        .run(now>=group.deadline+hour?'expired':'sealed',group.id,now);
      if (!changed.changes || now>=group.deadline+hour) { this.db.exec('COMMIT'); return; }
      const download=group.family==='qbit.download-complete';
      const entries=(download ? this.db.prepare(`WITH timed AS (
        SELECT *,CASE WHEN json_valid(event_key) THEN json_extract(event_key,'$[0]') END seconds
        FROM burst_members WHERE group_id=?)
        SELECT resource,min(label) label,count(*) n,min(seconds)*1000 oldest FROM timed
        WHERE typeof(seconds)='integer' AND seconds*1000>? AND seconds*1000<=?
        GROUP BY resource ORDER BY min(id)`).all(group.id,now-hour,now)
        : this.db.prepare('SELECT resource,min(label) label,count(*) n FROM burst_members WHERE group_id=? GROUP BY resource ORDER BY min(id)').all(group.id)) as unknown as (Entry & {oldest?:number})[];
      if(!entries.length){
        this.db.prepare("UPDATE burst_groups SET state='expired' WHERE id=?").run(group.id);
        this.db.exec('COMMIT');return;
      }
      const set=this.db.prepare('INSERT INTO burst_end_states VALUES(?,?,?)');
      if(group.family!=='qbit.download-complete') for(const e of entries)set.run(group.id,e.resource,end.get(e.resource)??'unknown');
      const [service,rule,kind]=rules[group.family], count=entries.reduce((n,e)=>n+e.n,0);
      const names=(items:Entry[],max=10)=>items.slice(0,max).map(e=>e.label+(e.n>1?' ×'+e.n:'')).join(', ')+
        (items.length>max?' (+'+(items.length-max)+' más)':'');
      let message:string;
      if(group.family==='qbit.download-complete') {
        message=service+': '+count+(count===1?' descarga finalizada: ':' descargas finalizadas: ')+names(entries,18);
      } else {
        const subsets=(s:EndState)=>entries.filter(e=>(end.get(e.resource)??'unknown')===s);
        const statuses: [EndState,string][]=[['down','sin ejecutar'],['partial','réplicas parciales'],['unknown','sin verificar'],['running','en ejecución']];
        message=service+': '+count+(count===1?' señal de reinicio en ':' señales de reinicio en ')+entries.length+
          (entries.length===1?' servicio. ':' servicios. ')+'Estado al comprobar ('+new Date(now).toISOString()+'): '+statuses.flatMap(([s,label])=>{
            const rows=subsets(s);return rows.length?[label+' ('+rows.length+'): '+names(rows,5)]:[];
          }).join('; ');
      }
      const t=transition(rule,kind,Array.from(message).slice(0,3950).join(''),new Date(group.deadline),group.id);
      if(download) t.valid_until=new Date(entries.reduce((v,e)=>Math.min(v,e.oldest!),Infinity)+hour).toISOString();
      stage(t); // Misma transacción SQLite: nunca sellar sin crear también la transición estable.
      this.db.exec('COMMIT');return t;
    } catch(err){this.db.exec('ROLLBACK');throw err;}
  }
}

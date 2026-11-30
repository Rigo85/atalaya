import { constants as fs } from 'node:fs';
import { open } from 'node:fs/promises';
import { isIP, Socket } from 'node:net';
import { networkInterfaces } from 'node:os';
import { isAbsolute } from 'node:path';
import pg from 'pg';
import type { HealthRegistry } from '../health.js';
import type { IncidentManager, MonitorMode } from '../incidents.js';
import type { StateStore } from '../state.js';

export interface KatuPgConfig { host: string; port: number; passwordFile: string }
export const PG_SAMPLE = 'katu.postgres.sample.v1';
const key = 'katu.postgres';
export const PG_INTERVAL = 60_000;
const freshMs = 2 * PG_INTERVAL + 6000;
const descriptions = {
  ok: 'consulta SQL de prueba correcta',
  config: 'revisar destino local y archivo privado de la credencial',
  access: 'PostgreSQL rechazó el acceso del monitor; revisar rol, credencial y permisos',
  database: 'PostgreSQL no reconoce la base de mantenimiento configurada',
  unavailable: 'PostgreSQL respondió que no puede aceptar la conexión ahora',
  connection: 'no se pudo conectar desde Bluetv; revisar puerto y servicio',
  timeout: 'la comprobación SQL excedió el tiempo de espera',
  unknown: 'no se pudo verificar la consulta SQL de prueba',
} as const;
export type PgResult = keyof typeof descriptions;

function classify(err: unknown): PgResult {
  const code = (err as {code?: unknown} | null)?.code;
  if (code === '28P01' || code === '28000' || code === '42501') return 'access';
  if (code === '3D000') return 'database';
  if (code === '57P03' || code === '53300' || code === '57P01' || code === '57P02') return 'unavailable';
  if (code === 'ETIMEDOUT' || code === '57014') return 'timeout';
  if (code === 'ECONNREFUSED' || code === 'ECONNRESET' || code === 'ENETUNREACH' || code === 'EHOSTUNREACH') return 'connection';
  return 'unknown';
}

async function secret(path: string): Promise<string> {
  if (!isAbsolute(path)) throw Error();
  const f = await open(path, fs.O_RDONLY | fs.O_NOFOLLOW | fs.O_NONBLOCK);
  try {
    const st = await f.stat();
    if (!st.isFile() || st.uid !== process.getuid?.() || (st.mode & 0o077) || st.size < 1 || st.size > 512) throw Error();
    const buf = Buffer.alloc(513);
    const {bytesRead} = await f.read(buf, 0, buf.length, 0);
    const value = buf.subarray(0, bytesRead).toString('utf8').replace(/\r?\n$/, '');
    if (bytesRead !== st.size || !value || /[\r\n\0]/.test(value)) throw Error();
    return value;
  } finally { await f.close(); }
}

export async function probeKatu(config: KatuPgConfig, stop = new AbortController().signal): Promise<PgResult> {
  if (!isIP(config.host) || !Object.values(networkInterfaces()).flat().some(n => n?.address === config.host)
    || !Number.isInteger(config.port) || config.port < 1 || config.port > 65535) return 'config';
  let password: string;
  try { password = await secret(config.passwordFile); } catch { return 'config'; }
  if (stop.aborted) return 'unknown';
  const socket = new Socket();
  const client = new pg.Client({ host: config.host, port: config.port, user: 'atalaya_katu_probe', database: 'postgres',
    password, ssl: false, application_name: 'atalaya-katu-probe', stream: () => socket,
    options: '-c default_transaction_read_only=on -c statement_timeout=3000' });
  const signal = AbortSignal.any([stop, AbortSignal.timeout(5000)]);
  const cancel = () => socket.destroy();
  signal.addEventListener('abort', cancel, {once: true});
  // The query/connect promise reports errors; a separate idle error must not kill Atalaya.
  client.on('error', cancel);
  try {
    await client.connect();
    const r = await client.query('SELECT 1 AS probe');
    return r.rowCount === 1 && r.rows[0]?.probe === 1 ? 'ok' : 'unknown';
  } catch (err) { return signal.aborted ? 'timeout' : classify(err); }
  finally {
    signal.removeEventListener('abort', cancel);
    const ending = client.end();
    socket.destroy();
    await ending.catch(() => {});
  }
}

interface Sample { kind: PgResult; checked: number; lastValid: number | null }
function readSample(state: StateStore): Sample | undefined {
  try {
    const s = JSON.parse(state.getServiceBaseline(PG_SAMPLE) ?? 'null');
    if (s && typeof s.kind === 'string' && Object.hasOwn(descriptions,s.kind) &&
      Number.isSafeInteger(s.checked) && s.checked > 0 && Number.isFinite(+new Date(s.checked)) &&
      (s.lastValid === null || (Number.isSafeInteger(s.lastValid) && s.lastValid > 0 && s.lastValid <= s.checked))) return s;
  } catch { /* Un estado ilegible no es evidencia de salud. */ }
}
export function katuReminder(state: StateStore, now: Date): string | undefined {
  const s = readSample(state);
  if (!s) return 'KATU PostgreSQL: sin primera muestra SQL válida registrada';
  const stale = +now < s.checked || +now - s.checked > freshMs;
  if (!stale && s.kind === 'ok') return;
  return 'KATU PostgreSQL: ' + (stale ? 'sin muestra reciente' : descriptions[s.kind])
    + (s.lastValid ? '; último SELECT 1 válido: '+new Date(s.lastValid).toISOString() : '; sin SELECT 1 válido registrado');
}

export class KatuPgMonitor {
  private timer?: NodeJS.Timeout;
  private stopSignal = new AbortController();
  private busy = false;
  private failures = 0;
  private last?: number;
  constructor(private read: (signal: AbortSignal) => Promise<PgResult>, private mode: MonitorMode,
    private incidents: IncidentManager, private state: StateStore, private health: HealthRegistry,
    private log: {error(obj: object, msg: string): void}, private now = Date.now) {
    if (mode !== 'off') health.register('katu-postgres');
  }
  start(): void {
    if (this.timer || this.mode === 'off') return;
    this.stopSignal = new AbortController();
    const run = () => void this.tick().catch(() => this.log.error({},'no se pudo registrar la observación PostgreSQL'));
    this.timer = setInterval(run, PG_INTERVAL);
    run();
  }
  stop(): void {
    clearInterval(this.timer); this.timer = undefined; this.stopSignal.abort(); this.last = undefined;
  }
  async tick(): Promise<void> {
    const signal = this.stopSignal.signal;
    if (this.busy || signal.aborted || this.mode === 'off') return;
    this.busy = true;
    try {
      const kind = await this.read(signal).catch((): PgResult => 'unknown');
      if (signal.aborted) return;
      const checked = this.now();
      if (this.last === undefined || checked < this.last || checked - this.last > freshMs) {
        this.failures = 0; this.incidents.breakHealthyStreak(key);
      }
      this.last = checked;
      const prior = readSample(this.state);
      const lastValid = kind === 'ok' ? checked : (prior?.lastValid ?? null);
      this.state.setServiceBaseline(PG_SAMPLE, JSON.stringify({kind, checked, lastValid}));
      if (kind === 'ok') {
        this.failures = 0;
        this.health.connected('katu-postgres');
        await this.incidents.observe({key, severity:'ok', message:'KATU PostgreSQL: la consulta SELECT 1 vuelve a responder'});
      } else {
        this.health.disconnected('katu-postgres', descriptions[kind]);
        this.incidents.breakHealthyStreak(key);
        ++this.failures;
        if (this.failures >= 2 || kind === 'access' || kind === 'config' || kind === 'database')
          await this.incidents.observe({key, severity:'warning', message:'KATU PostgreSQL: '+descriptions[kind]});
      }
    } finally { this.busy = false; }
  }
}

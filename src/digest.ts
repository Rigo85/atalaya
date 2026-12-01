import type { GatewayClient } from './gateway.js';
import { incidentRule, transition } from './transitions.js';
import type { EgressSnapshot } from './adapters/remote-vps.js';
import type { HostSnapshot } from './adapters/host-monitor.js';
import { localDay, type DayStats, type DigestPart, type StateStore } from './state.js';
import type { HealthRegistry } from './health.js';
import { COVERAGE_KEY, coverageReminder, readCoverage } from './adapters/jellyfin-coverage.js';
import { katuReminder } from './adapters/katu-postgres.js';

interface Logger {
  info: (obj: object, msg: string) => void;
  error: (obj: object, msg: string) => void;
}

export interface HostDigestData {
  vps?: HostSnapshot | null;
  egress?: EgressSnapshot;
  egressUnavailable?: boolean;
}

const CHECK_EVERY_MS = 30_000;
const DIGEST_MAX_CHARS = 4000;
const TRANSIENT_RETRY_BASE_MS = 30_000;
const TRANSIENT_RETRY_MAX_MS = 15 * 60_000;

/** Digest diario y heartbeat con snapshot persistente y partes sin truncado. */
export class DigestScheduler {
  private timer?: NodeJS.Timeout;
  private inFlight = false;

  constructor(
    private gateway: GatewayClient,
    private state: StateStore,
    private hour: number,
    private log: Logger,
    private now: () => Date = () => new Date(),
    private health?: HealthRegistry,
    private hostDataProvider?: () => Promise<HostDigestData>,
  ) {}

  start(): void {
    if (this.timer) return;
    this.timer = setInterval(() => void this.tick(), CHECK_EVERY_MS);
  }

  stop(): void {
    clearInterval(this.timer);
    this.timer = undefined;
  }

  async tick(): Promise<void> {
    if (this.inFlight) return;
    const now = this.now();
    const day = localDay(now);
    let pending = this.state.getPendingDigest();
    if (pending && pending.parts.some(p => !p.envelope || Date.parse(p.envelope.valid_until) <= +now)) {
      this.state.archiveDigest(pending.parts.some(p => !p.envelope) ? 'legacy_not_replayed' : 'expired');
      this.log.error({ day: pending.day }, 'digest histórico conservado sin envío');
      pending = null;
    }
    if (!pending && (now.getHours() < this.hour || this.state.data.lastDigestDate === day)) return;
    if (pending?.blockedReason && isTransientAdmissionReason(pending.blockedReason)) {
      this.state.resumePendingDigest();
      pending = this.state.getPendingDigest();
    }
    if (pending?.blockedReason) return;
    if (pending?.nextRetryAt && new Date(pending.nextRetryAt).getTime() > now.getTime()) return;

    this.inFlight = true;
    try {
      if (!pending) {
        const hostData = this.hostDataProvider ? await this.safeHostData() : undefined;
        pending = this.state.beginDigest(day, this.composeParts(hostData).map(part => ({
          ...part, envelope: transition('atalaya.digest.activity', 'activity', part.message, now),
        })));
      }
      let rejectedPart: { id: string; reason: string; retryable: boolean; retryAfterMs?: number } | undefined;
      for (const part of pending.parts) {
        if (pending.deliveredPartIds.includes(part.id)) continue;
        const result = await this.gateway.send(part.envelope!);
        if (result.outcome === 'accepted' || result.outcome === 'deduplicated') {
          this.state.markDigestPartDelivered(part.id);
          this.log.info({ id: part.id, receipt: result.receipt?.id, outcome: result.outcome }, 'digest admitido');
        } else {
          rejectedPart = {
            id: part.id,
            reason: result.reason ?? 'rejected',
            retryable: result.retryable !== false,
            retryAfterMs: result.retryAfterMs,
          };
          break;
        }
      }
      if (rejectedPart) {
        if (!rejectedPart.retryable) {
          this.state.blockPendingDigest(rejectedPart.reason);
          this.log.error({ id: rejectedPart.id, reason: rejectedPart.reason }, 'digest bloqueado por rechazo no recuperable');
        } else {
          const delayMs = rejectedPart.retryAfterMs
            ?? transientRetryDelay(this.state.getPendingDigest()?.retryCount ?? 0);
          this.state.deferPendingDigest(delayMs, rejectedPart.reason, now);
          this.log.error({
            id: rejectedPart.id,
            reason: rejectedPart.reason,
            retryAfterMs: delayMs,
          }, 'digest diferido tras rechazo recuperable');
        }
      }
      const updated = this.state.getPendingDigest();
      if (updated && updated.parts.every((part) => updated.deliveredPartIds.includes(part.id))) {
        this.state.completeDigest();
      }
    } finally {
      this.inFlight = false;
    }
  }

  /** Compatibilidad para inspección/tests cuando el digest cabe en una parte. */
  compose(hostData?: HostDigestData): string {
    return this.composeParts(hostData)[0]?.message ?? '';
  }

  composeParts(hostData?: HostDigestData): DigestPart[] {
    const stats = this.state.data.today;
    const now = this.now();
    const date = `${String(now.getDate()).padStart(2, '0')}/${String(now.getMonth() + 1).padStart(2, '0')}`;
    const core = coreTokens(stats, this.health);
    const open = Object.values(this.state.data.activeIncidents);
    core.unshift(`Incidentes abiertos: ${open.length}`);
    const groups = new Map<string, number>();
    for (const incident of open) {
      const level = incident.severity === 'critical' ? 'Crítico' : 'Aviso';
      const [host, metric] = incident.key.split('.');
      const disk = metric === 'space' && /^(local|vps)$/.test(host!) &&
        /^HOST (?:local|vps): (\/|\/media\/[A-Za-z0-9_-]{1,32}) (\d+)% usado, (\d+(?:\.\d+)?)GiB libres$/.exec(incident.message);
      const family = incidentRule(incident.key, incident.severity).split('.')[0];
      const known: Record<string,string> = {host:'Host', docker:'Docker', pm2:'PM2', smart:'SMART', jellyfin:'Jellyfin',
        navidrome:'Navidrome', qbit:'qBittorrent', gluetun:'Gluetun', aonsoku:'Aonsoku', katu:'Katu PostgreSQL',
        backup:'Respaldos', edge:'Acceso público', certificate:'Certificados', 'certificate-probe':'Sonda de certificados', canary:'Canario', zfs:'ZFS'};
      const label = disk ? `${host === 'local' ? 'Bluetv' : 'VPS'} ${disk[1]}: ${disk[2]}% usado, ${disk[3]} GiB libres` :
        incident.key === 'vps.egress' ? 'Medición de tráfico OCI' + (hostData?.egress ? ' (lectura válida; recuperación en verificación)' : '') :
        family && Object.hasOwn(known, family) ? known[family] : 'Otro monitor';
      const key = `• ${level} · ${label}`;
      groups.set(key, (groups.get(key) ?? 0) + 1);
    }
    core.splice(1, 0, ...[...groups].sort(([a], [b]) => Number(b.startsWith('• Crítico')) - Number(a.startsWith('• Crítico')) || a.localeCompare(b))
      .map(([label, n]) => n > 1 ? `${label} (×${n})` : label));
    if (this.health?.has('jellyfin-sessions')) {
      const observation = readCoverage(this.state.getServiceBaseline(COVERAGE_KEY));
      const reminder = observation ? coverageReminder(observation, now) : 'JELLYFIN: sin primera muestra de cobertura';
      if (reminder) {
        core.push(reminder);
      }
    }
    if (this.health?.has('katu-postgres')) {
      const reminder = katuReminder(this.state, now);
      if (reminder) {
        core.push(reminder);
      }
    }
    const hosts = hostTokens(hostData);
    const title = `Atalaya · Resumen diario · ${date}`;
    const combined = render(title, [...core, ...hosts]);
    if (combined.length <= DIGEST_MAX_CHARS) return [{ id: 'main', message: combined }];

    return [
      ...pack(title, core, 'core'),
      ...pack(title, hosts, 'hosts'),
    ];
  }

  private async safeHostData(): Promise<HostDigestData> {
    try {
      return await this.hostDataProvider!();
    } catch (err) {
      this.log.error({ err: String(err) }, 'no se pudo obtener contexto host del digest');
      return { egressUnavailable: true };
    }
  }
}

function transientRetryDelay(retryCount: number): number {
  return Math.min(TRANSIENT_RETRY_BASE_MS * 2 ** retryCount, TRANSIENT_RETRY_MAX_MS);
}

function isTransientAdmissionReason(reason: string): boolean {
  return reason.startsWith('rate_limit:') || reason.startsWith('queue_limit:');
}

function coreTokens(stats: DayStats, health?: HealthRegistry): string[] {
  const parts: string[] = [];
  const count = (n:number, one:string, many = one + 's') => `${n} ${n === 1 ? one : many}`;
  parts.push('Desde el último resumen: ' + [count(stats.critical,'crítico'),count(stats.warning,'aviso'),
    count(stats.recovery,'recuperación','recuperaciones')].join(' · '));
  parts.push('Admisión al Gateway: ' + [count(stats.accepted,'aceptada'),count(stats.deduplicated,'duplicada'),
    count(stats.rejected,'rechazada')].join(' · '));
  if (health) {
    const rows = Object.entries(health.snapshot());
    const failed = rows.filter(([,h]) => h.checkedAt && !h.connected).map(([name]) => name);
    const pending = rows.filter(([,h]) => !h.checkedAt).map(([name]) => name);
    parts.push(`Monitores con última lectura correcta: ${rows.length - failed.length - pending.length}/${rows.length}`);
    if (failed.length) parts.push(`Lectura fallida: ${failed.join(', ')}`);
    if (pending.length) parts.push(`Sin primera muestra: ${pending.join(', ')}`);
  }
  if (Object.keys(stats.info).length) parts.push('Actividad observada:');
  parts.push(...Object.entries(stats.info)
    .sort((a, b) => b[1] - a[1] || a[0].localeCompare(b[0]))
    .map(([tag, count]) => `• ${tag === 'qbit.download-complete-historical' ? 'Descargas terminadas hace una hora o más (solo conteo)' : tag}: ${count}`));
  return parts;
}

function hostTokens(data?: HostDigestData): string[] {
  if (!data) return [];
  const vps = data.vps, parts: string[] = [];
  if (vps === null) parts.push('VPS OCI: sin muestra reciente del host.');
  if (vps) {
    const pct = (value: unknown) => typeof value === 'number' && Number.isFinite(value) && value >= 0 && value <= 100
      ? Math.round(value) + '%' : 'sin dato';
    const root = Array.isArray(vps.filesystems) ? vps.filesystems.find(f => f?.path === '/' && f.present === true) : undefined;
    parts.push(`VPS OCI · última muestra: disco usado ${pct(root?.usedPct)} · RAM disponible ${pct(vps.memoryAvailablePct)} · CPU usada ${pct(vps.cpuPct)}`);
    const s = vps.services;
    const active = (b?:boolean) => b === true ? 'activo' : b === false ? 'inactivo' : 'sin dato';
    const age = s?.wireguardHandshakeAgeS;
    const wg = s?.wireguardPresent === false ? 'interfaz ausente' : s?.wireguardPresent !== true ? 'sin dato' :
      typeof age === 'number' && Number.isSafeInteger(age) && age >= 0 ? `último handshake hace ${age} s` : 'sin handshake medido';
    parts.push(`Nginx ${active(s?.nginxActive)} · WireGuard: ${wg}`);
  }
  if (data.egressUnavailable) return [...parts, 'Salida de red OCI: sin medición válida; no equivale a cero.'];
  const e = data.egress;
  if (!e) return parts;
  const cutoff = new Intl.DateTimeFormat('es-PE', {timeZone:'America/Lima', hour:'2-digit', minute:'2-digit', hourCycle:'h23'}).format(new Date(e.through));
  const line = (title:string, bytes:number, minutes:number, expected:number) => {
    if (!expected) return title + ': aún no hay horas cerradas';
    if (!minutes) return title + ': sin muestras';
    const coverage = minutes === expected ? 'cobertura completa' : `parcial: faltan ${expected-minutes} min`;
    return `${title}: ${formatBytes(bytes)} (${coverage})`;
  };
  return [...parts, `Salida de red OCI · hasta ${cutoff} Lima`, line('Hoy',e.dayBytes,e.dayMinutes,e.dayExpected),
    line('Mes en curso',e.monthBytes,e.monthMinutes,e.monthExpected), 'Tráfico de la interfaz; no es consumo facturable.'];
}

function pack(prefix: string, tokens: string[], idPrefix: string): DigestPart[] {
  if (!tokens.length) return [];
  const parts: DigestPart[] = [];
  let current: string[] = [];
  for (const raw of tokens.flatMap((token) => splitLongToken(token, DIGEST_MAX_CHARS - prefix.length - 2))) {
    const candidate = render(prefix, [...current, raw]);
    if (candidate.length <= DIGEST_MAX_CHARS) {
      current.push(raw);
      continue;
    }
    parts.push({ id: `${idPrefix}-${parts.length + 1}`, message: render(prefix, current) });
    current = [raw];
  }
  if (current.length) parts.push({ id: `${idPrefix}-${parts.length + 1}`, message: render(prefix, current) });
  return parts;
}

function render(prefix: string, tokens: string[]): string {
  return [prefix, ...tokens].join('\n');
}

function splitLongToken(token: string, max: number): string[] {
  if (token.length <= max) return [token];
  const result: string[] = [];
  let rest = token;
  while (rest.length > max) {
    const boundary = rest.lastIndexOf(' ', max);
    const end = boundary > 0 ? boundary : max;
    result.push(rest.slice(0, end));
    rest = rest.slice(end).trimStart();
  }
  if (rest) result.push(rest);
  return result;
}

function formatBytes(bytes: number): string {
  const units = ['B','KiB','MiB','GiB','TiB','PiB'];
  const i = bytes > 0 ? Math.min(units.length-1, Math.floor(Math.log2(bytes)/10)) : 0;
  return `${(bytes / 1024 ** i).toLocaleString('es-PE',{maximumFractionDigits:2})} ${units[i]}`;
}

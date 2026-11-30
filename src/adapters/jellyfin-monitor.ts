import { execFile } from 'node:child_process';
import { isIP } from 'node:net';
import { promisify } from 'node:util';
import type { Dispatcher } from '../dispatcher.js';
import type { HealthRegistry } from '../health.js';
import type { IncidentManager, MonitorMode } from '../incidents.js';
import type { StateStore } from '../state.js';
import { COVERAGE_KEY, accessAction, accessIssue, detail, fresh, probeJson, publicInfo, readCoverage,
  reading, sessionList, type Coverage, type JellyfinSession, type Result } from './jellyfin-coverage.js';

const execFileAsync = promisify(execFile);
const SESSION_PREFIX = 'jellyfin.session.';

interface Logger {
  info: (obj: object, msg: string) => void;
  warn: (obj: object, msg: string) => void;
}

export interface JellyfinMonitorConfig {
  url: string;
  apiKey: string;
  intervalMs: number;
}

export function configuredJellyfin(config: { hostMonitorMode: MonitorMode; jellyfinUrl: string;
  jellyfinApiKey: string; jellyfinCheckMs: number }): JellyfinMonitorConfig | undefined {
  if (config.hostMonitorMode === 'off' || !config.jellyfinUrl.trim()) return;
  return { url: config.jellyfinUrl.trim().replace(/\/+$/, ''), apiKey: config.jellyfinApiKey, intervalMs: config.jellyfinCheckMs };
}

interface StoredSession {
  user: string;
  device: string;
  location: string;
  media: string;
}

type FetchLike = typeof fetch;
type LocateIp = (ip: string) => Promise<string>;

/** Actividad Jellyfin: baseline inicial, eventos inmediatos y resumen diario. */
export class JellyfinMonitor {
  private timer?: NodeJS.Timeout;
  private running = false;
  private sampled = false;
  private controller = new AbortController();
  // Solo se conserva en memoria: permite detectar cambios sin persistir IPs.
  private sessionIps = new Map<string, string>();

  constructor(
    private config: JellyfinMonitorConfig,
    private mode: MonitorMode,
    private dispatcher: Dispatcher,
    private incidents: IncidentManager,
    private state: StateStore,
    private health: HealthRegistry,
    private log: Logger,
    private fetchFn: FetchLike = fetch,
    private locateIp: LocateIp = () => Promise.resolve('ubicacion no disponible'),
    private now: () => Date = () => new Date(),
  ) {
    if (!Number.isInteger(config.intervalMs) || config.intervalMs < 1000 || config.intervalMs > 2_147_483_647) {
      throw new Error('JELLYFIN_CHECK_MS debe ser un intervalo válido de al menos un segundo');
    }
    health.register('jellyfin');
    health.register('jellyfin-sessions');
  }

  start(): void {
    if (this.timer || this.mode === 'off') return;
    this.controller = new AbortController();
    this.sampled = false;
    void this.tick();
    this.timer = setInterval(() => void this.tick(), this.config.intervalMs);
  }

  stop(): void {
    clearInterval(this.timer);
    this.timer = undefined;
    this.controller.abort();
    this.health.disconnected('jellyfin', 'monitor detenido');
    this.health.disconnected('jellyfin-sessions', 'monitor detenido');
  }

  async tick(): Promise<void> {
    if (this.running || this.mode === 'off' || this.controller.signal.aborted) return;
    this.running = true;
    const signal = this.controller.signal;
    try {
      const key = this.config.apiKey.trim();
      const [pub, sessions] = await Promise.all([
        probeJson(this.config.url + '/System/Info/Public', publicInfo, this.fetchFn, signal, 64 * 1024),
        key ? probeJson(this.config.url + '/Sessions', sessionList, this.fetchFn, signal, 8 * 1024 * 1024, key)
          : Promise.resolve<Result<JellyfinSession[]>>({ ok: false, error: { kind: 'missing_key' } }),
      ]);
      if (signal.aborted) return;
      const now = this.now(), at = now.toISOString();
      const prev = readCoverage(this.state.getServiceBaseline(COVERAGE_KEY));
      const contiguous = !!prev && this.sampled && fresh(prev, now);
      if (!contiguous) {
        for (const id of ['jellyfin.public', 'jellyfin.access', 'jellyfin.monitor']) this.incidents.breakHealthyStreak(id);
      }
      const current: Coverage = { checkedAt: at, intervalMs: this.config.intervalMs,
        publicApi: reading(pub, at, prev?.publicApi), sessions: reading(sessions, at, prev?.sessions) };
      this.state.setServiceBaseline(COVERAGE_KEY, JSON.stringify(current));
      if (prev?.publicApi.kind !== current.publicApi.kind || prev.publicApi.status !== current.publicApi.status ||
          prev.sessions.kind !== current.sessions.kind || prev.sessions.status !== current.sessions.status) {
        const evidence = { publicApi: detail(current.publicApi), sessions: detail(current.sessions), checkedAt: at };
        if (pub.ok && sessions.ok) this.log.info(evidence, 'Jellyfin: cobertura verificada');
        else this.log.warn(evidence, 'Jellyfin: cambió la cobertura');
      }
      this.sampled = true;
      if (pub.ok) this.health.connected('jellyfin', at);
      else this.health.disconnected('jellyfin', detail(current.publicApi), at);
      if (sessions.ok) this.health.connected('jellyfin-sessions', at);
      else this.health.disconnected('jellyfin-sessions', detail(current.sessions), at);
      await this.observeCoverage(current, contiguous ? prev : undefined);
      if (signal.aborted || !sessions.ok) return;
      const rebase = !contiguous || prev?.sessions.kind !== 'ok';
      if (rebase) this.sessionIps.clear();
      await this.consume(sessions.data, rebase, signal);
    } catch {
      if (!signal.aborted) {
        this.health.disconnected('jellyfin-sessions', 'fallo local al procesar la muestra');
        this.log.warn({}, 'Jellyfin: error local de procesamiento o persistencia');
      }
    } finally {
      this.running = false;
    }
  }

  private async observeCoverage(c: Coverage, prev?: Coverage): Promise<void> {
    const pub = c.publicApi, sessions = c.sessions;
    const valid = (key: string, message: string) => this.incidents.observe({ key, severity: 'ok', message });
    const warn = (key: string, message: string) => this.incidents.observe({ key, severity: 'warning', message });
    const pending: Promise<void>[] = [];
    if (pub.kind === 'ok') pending.push(valid('jellyfin.public', 'JELLYFIN: API pública verificada'));
    else if ((prev && prev.publicApi.kind !== 'ok') || this.state.getIncident('jellyfin.public')) {
      pending.push(warn('jellyfin.public', 'JELLYFIN: API pública no verificable: ' + detail(pub) +
        (sessions.kind === 'ok' ? '; la lectura de sesiones funciona' : '; revisar servicio, proxy y red desde Atalaya')));
    }
    if (sessions.kind === 'ok') {
      pending.push(valid('jellyfin.access', 'JELLYFIN: acceso a sesiones autorizado'),
        valid('jellyfin.monitor', 'JELLYFIN: lectura de sesiones operativa'));
    } else if (accessIssue(sessions)) {
      this.incidents.breakHealthyStreak('jellyfin.monitor');
      pending.push(warn('jellyfin.access', 'JELLYFIN: ' + (pub.kind === 'ok' ? 'API pública operativa; ' : '') +
        'sesiones sin observar: ' + detail(sessions) + '; ' + accessAction(sessions)));
    } else {
      this.incidents.breakHealthyStreak('jellyfin.access');
      // Si ambas sondas fallan no abrir una segunda alerta técnica por el mismo intervalo ciego.
      if (pub.kind === 'ok' && ((prev?.publicApi.kind === 'ok' && prev.sessions.kind !== 'ok' &&
          !accessIssue(prev.sessions)) || this.state.getIncident('jellyfin.monitor'))) {
        pending.push(warn('jellyfin.monitor', 'JELLYFIN: API pública operativa; sesiones sin observar: ' +
          detail(sessions) + '; revisar API y proxy'));
      } else this.incidents.breakHealthyStreak('jellyfin.monitor');
    }
    await Promise.all(pending);
    // Una alerta genérica heredada no es un segundo fallo ni acredita la causa histórica.
    if (this.mode === 'live' && pub.kind === 'ok' && accessIssue(sessions) && this.state.getIncident('jellyfin.access')?.notified) {
      const old = this.state.getIncident('jellyfin.monitor');
      if (old && !old.closing && old.message === 'JELLYFIN: no se pudo consultar la API') {
        if (old.opening) this.dispatcher.withdraw(old.opening.episode_id);
        this.state.withdrawIncident(old, 'jellyfin_diagnosis_replaced');
      }
    }
  }

  private async consume(sessions: JellyfinSession[], rebase: boolean, signal: AbortSignal): Promise<void> {
    const initial = rebase || this.state.getServiceBaseline('jellyfin.initialized') !== '1';
    const seen = new Set<string>();
    for (const session of sessions) {
      if (signal.aborted) return;
      if (!session.Id) continue;
      const key = `${SESSION_PREFIX}${safeKey(session.Id)}`;
      seen.add(key);
      const previous = decodeSession(this.state.getServiceBaseline(key));
      const current = await this.toStoredSession(key, session, previous);
      if (signal.aborted) return;
      if (!initial && !previous) {
        await this.emitActivity('jellyfin.session-new', `jellyfin:session:${safeKey(session.Id)}`, connectionMessage(current));
      } else if (!initial && previous && current.media && current.media !== previous.media) {
        await this.emitActivity(
          'jellyfin.playback-start',
          `jellyfin:playback:${safeKey(session.Id)}:${stableId(current.media)}`,
          playbackMessage(current),
        );
      }
      this.state.setServiceBaseline(key, JSON.stringify(current));
    }
    if (signal.aborted) return;
    for (const [key] of this.state.serviceBaselineEntries(SESSION_PREFIX)) {
      if (!seen.has(key)) {
        this.state.removeServiceBaseline(key);
        this.sessionIps.delete(key);
      }
    }
    this.state.setServiceBaseline('jellyfin.initialized', '1');
  }

  private async toStoredSession(key: string, session: JellyfinSession, previous?: StoredSession): Promise<StoredSession> {
    const ip = remoteIp(session.RemoteEndPoint ?? undefined);
    let location = 'ubicacion no disponible';
    const previousIp = this.sessionIps.get(key);
    if (!ip) {
      this.sessionIps.delete(key);
    } else if (isPrivateIp(ip)) {
      location = 'red local';
      this.sessionIps.set(key, ip);
    } else if (previousIp === ip) {
      location = previous?.location ?? location;
    } else {
      try {
        location = await this.locateIp(ip);
      } catch {
        this.log.warn({}, 'ubicacion Jellyfin no disponible');
      }
      this.sessionIps.set(key, ip);
    }
    const media = mediaLabel(session.NowPlayingItem).trim();
    return {
      user: compact(session.UserName ?? 'usuario desconocido', 36),
      device: compact(session.DeviceName ?? 'dispositivo desconocido', 30),
      location: compact(location, 42),
      media: media ? compact(media, 62) : '',
    };
  }

  private async emitActivity(tag: string, dedupKey: string, message: string): Promise<void> {
    if (this.mode !== 'live') {
      this.state.incrInfo(tag);
      this.log.info({ tag }, 'dry-run: actividad Jellyfin detectada');
      return;
    }
    await this.dispatcher.emit({ level: 'event', tag, message, dedupKey });
  }
}

export function mmdbLocator(command: string, database: string): LocateIp {
  return async (ip: string): Promise<string> => {
    if (!command || !database || !isIP(ip)) return 'ubicacion no disponible';
    const [city, region, country, accuracyRadius] = await Promise.all([
      mmdbValue(command, database, ip, ['city', 'names', 'en']),
      mmdbValue(command, database, ip, ['subdivisions', '0', 'names', 'en']),
      mmdbValue(command, database, ip, ['country', 'names', 'en']),
      mmdbValue(command, database, ip, ['location', 'accuracy_radius']),
    ]);
    return formatGeoLocation(city, region, country, accuracyRadius);
  };
}

async function mmdbValue(command: string, database: string, ip: string, path: string[]): Promise<string> {
  try {
    const { stdout } = await execFileAsync(command, ['--file', database, '--ip', ip, ...path], { timeout: 5_000 });
    return stdout.match(/"([^"\\]*(?:\\.[^"\\]*)*)"/)?.[1]?.replace(/\\"/g, '"')
      ?? stdout.match(/^\s*(\d+(?:\.\d+)?)\s*<[^>]+>\s*$/m)?.[1]
      ?? '';
  } catch {
    return '';
  }
}

/** Campos de GeoLite2 útiles para contexto, no para afirmar una ubicación exacta. */
export function formatGeoLocation(city: string, region: string, country: string, accuracyRadius: string): string {
  const places = [city, region, country].filter((value, index, values) =>
    Boolean(value) && values.slice(0, index).every((previous) => previous.localeCompare(value, undefined, { sensitivity: 'accent' }) !== 0),
  );
  const radius = Number(accuracyRadius);
  const suffix = Number.isFinite(radius) && radius > 0 ? `radio ~${Math.round(radius)} km` : '';
  // No se incluyen coordenadas ni código postal: GeoIP es aproximado y esos campos sugieren precisión indebida.
  return compact([...places, suffix].filter(Boolean).join(', ') || 'ubicacion no disponible', 52);
}

function remoteIp(endpoint: string | undefined): string | undefined {
  if (!endpoint) return undefined;
  const value = endpoint.trim();
  if (value.startsWith('[')) {
    const ip = value.slice(1, value.indexOf(']'));
    return isIP(ip) ? ip : undefined;
  }
  if (isIP(value)) return value;
  // Jellyfin puede anexar mas de un sufijo a IPv4; extraemos solo una direccion valida.
  const ipv4 = value.match(/(?:^|[^0-9])((?:25[0-5]|2[0-4]\d|1?\d?\d)(?:\.(?:25[0-5]|2[0-4]\d|1?\d?\d)){3})(?=$|[^0-9])/);
  return ipv4?.[1] && isIP(ipv4[1]) === 4 ? ipv4[1] : undefined;
}

function isPrivateIp(ip: string): boolean {
  if (isIP(ip) === 4) {
    const [a, b = 0] = ip.split('.').map(Number);
    return a === 10 || a === 127 || (a === 169 && b === 254)
      || (a === 172 && b >= 16 && b <= 31) || (a === 192 && b === 168) || (a === 100 && b >= 64 && b <= 127);
  }
  return ip === '::1' || /^f[cd]/i.test(ip) || /^fe80:/i.test(ip);
}

function mediaLabel(item: JellyfinSession['NowPlayingItem']): string {
  if (!item?.Name) return '';
  const parent = item.SeriesName ?? item.AlbumArtist;
  return parent ? `${parent} - ${item.Name}` : item.Name;
}

function connectionMessage(session: StoredSession): string {
  const media = session.media ? `; reproduce ${session.media}` : '';
  return `JELLYFIN: ${session.user} conectado desde ${session.location} (${session.device})${media}`;
}

function playbackMessage(session: StoredSession): string {
  return `JELLYFIN: ${session.user} reproduce ${session.media} desde ${session.location} (${session.device})`;
}

function decodeSession(raw: string | undefined): StoredSession | undefined {
  if (!raw) return undefined;
  try {
    const value = JSON.parse(raw) as Partial<StoredSession>;
    if (typeof value.user !== 'string' || typeof value.device !== 'string'
      || typeof value.location !== 'string' || typeof value.media !== 'string') return undefined;
    return value as StoredSession;
  } catch {
    return undefined;
  }
}

function safeKey(value: string): string {
  return value.replace(/[^a-zA-Z0-9_-]/g, '_');
}

function stableId(value: string): string {
  let hash = 5381;
  for (const char of value) hash = ((hash << 5) + hash) ^ char.charCodeAt(0);
  return (hash >>> 0).toString(36);
}

function compact(value: string, max: number): string {
  const ascii = value.normalize('NFD').replace(/[\u0300-\u036f]/g, '').replace(/[^\x20-\x7E]/g, '?');
  return ascii.replace(/\s+/g, ' ').trim().slice(0, max) || 'sin datos';
}

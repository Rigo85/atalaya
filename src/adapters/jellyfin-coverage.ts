/** Evidencia técnica: nunca guarda cuerpos, URL, IP, credenciales ni datos de reproducción. */
export const COVERAGE_KEY = 'jellyfin.coverage.v1';
export interface Probe {
  kind: 'ok' | 'missing_key' | 'http' | 'timeout' | 'network' | 'invalid';
  status?: number;
}
export type Result<T> = { ok: true; data: T } | { ok: false; error: Probe };
export interface Reading extends Probe { lastValidAt: string | null }
export interface Coverage {
  checkedAt: string;
  intervalMs: number;
  publicApi: Reading;
  sessions: Reading;
}

export interface JellyfinSession {
  Id: string;
  UserName?: string | null;
  DeviceName?: string | null;
  RemoteEndPoint?: string | null;
  NowPlayingItem?: { Name?: string | null; SeriesName?: string | null; AlbumArtist?: string | null } | null;
}

function record(v: unknown): v is Record<string, unknown> {
  return typeof v === 'object' && v !== null && !Array.isArray(v);
}

export function publicInfo(v: unknown): v is { Id: string; Version: string } {
  return record(v) && typeof v.Id === 'string' && !!v.Id.trim() &&
    typeof v.Version === 'string' && !!v.Version.trim();
}

export function sessionList(v: unknown): v is JellyfinSession[] {
  if (!Array.isArray(v)) return false;
  const ids = new Set<string>();
  const strings = (o: Record<string, unknown>, fields: string[]) =>
    fields.every(field => o[field] == null || typeof o[field] === 'string');
  return v.every(s => {
    if (!record(s) || typeof s.Id !== 'string' || !s.Id.trim() ||
      !strings(s, ['UserName', 'DeviceName', 'RemoteEndPoint'])) return false;
    const key = s.Id.replace(/[^a-zA-Z0-9_-]/g, '_');
    if (ids.has(key)) return false;
    ids.add(key);
    return s.NowPlayingItem == null || (record(s.NowPlayingItem) &&
      strings(s.NowPlayingItem, ['Name', 'SeriesName', 'AlbumArtist']));
  });
}

export async function probeJson<T>(url: string, validate: (v: unknown) => v is T, fetchFn: typeof fetch,
  signal: AbortSignal, maxBytes: number, token?: string): Promise<Result<T>> {
  const timeout = AbortSignal.timeout(10_000);
  const combined = AbortSignal.any([signal, timeout]);
  let response: Response | undefined;
  try {
    response = await fetchFn(url, {
      method: 'GET', redirect: 'manual',
      headers: {
        Accept: 'application/json', 'Cache-Control': 'no-cache, no-store',
        ...(token ? { Authorization: `MediaBrowser Client="Atalaya", Device="Monitor", DeviceId="atalaya-monitor", Version="0.1.0", Token="${encodeURIComponent(token)}"` } : {})
      },
      signal: combined
    });
    if (response.status !== 200) {
      return { ok: false, error: { kind: 'http', status: response.status } };
    }
    if (!response.body || Number(response.headers.get('content-length')) > maxBytes) {
      return { ok: false, error: { kind: 'invalid' } };
    }
    const chunks: Uint8Array[] = [];
    const reader = response.body.getReader();
    try {
      let size = 0;
      for (; ;) {
        const { done, value } = await reader.read();
        if (done) break;
        if ((size += value.length) > maxBytes) return { ok: false, error: { kind: 'invalid' } };
        chunks.push(value);
      }
    } finally { reader.releaseLock(); }
    let data: unknown;
    try { data = JSON.parse(Buffer.concat(chunks).toString('utf8')); }
    catch { return { ok: false, error: { kind: 'invalid' } }; }
    return validate(data) ? { ok: true, data } : { ok: false, error: { kind: 'invalid' } };
  } catch (err) {
    const timedOut = timeout.aborted || (err instanceof Error && err.name === 'TimeoutError');
    return { ok: false, error: { kind: timedOut ? 'timeout' : 'network' } };
  } finally {
    // No leer (ni registrar) cuerpos de rechazo ni esperar una redirección.
    if (response?.body) void response.body.cancel().catch(() => { });
  }
}

export function readCoverage(raw: string | undefined): Coverage | undefined {
  if (!raw) return;
  try {
    const value: unknown = JSON.parse(raw);
    const iso = (s: unknown) => typeof s === 'string' && Number.isFinite(Date.parse(s)) && new Date(s).toISOString() === s;
    const reading = (r: unknown) => record(r) && ['ok', 'http', 'missing_key', 'timeout', 'network', 'invalid'].includes(String(r.kind)) &&
      (r.kind !== 'http' || (Number.isInteger(r.status) && Number(r.status) >= 100 && Number(r.status) <= 599)) &&
      (r.lastValidAt === null || iso(r.lastValidAt));
    if (record(value) && iso(value.checkedAt) &&
      typeof value.intervalMs === 'number' && Number.isFinite(value.intervalMs) && value.intervalMs > 0 &&
      reading(value.publicApi) && reading(value.sessions)) return value as unknown as Coverage;
  } catch { /* No convertir una muestra ilegible en una lectura correcta. */ }
}

export function fresh(c: Coverage, now: Date): boolean {
  const age = +now - Date.parse(c.checkedAt);
  return age >= 0 && age <= 2 * c.intervalMs + 10_000;
}

export function reading<T>(result: Result<T>, at: string, before?: Reading): Reading {
  return result.ok ? { kind: 'ok', lastValidAt: at } : { ...result.error, lastValidAt: before?.lastValidAt ?? null };
}

export function accessIssue(r: Probe): boolean {
  return r.kind === 'missing_key' || (r.kind === 'http' && (r.status === 401 || r.status === 403));
}

export function detail(r: Probe): string {
  switch (r.kind) {
    case 'ok': return 'lectura válida';
    case 'missing_key': return 'falta la clave de Atalaya';
    case 'http': return 'HTTP ' + r.status;
    case 'invalid': return 'respuesta no válida';
    case 'network': return 'sin conexión desde Atalaya';
    case 'timeout': return 'tiempo de espera agotado';
  }
}
export function accessAction(r: Probe): string {
  if (r.kind === 'missing_key') return 'configurar la clave de lectura';
  return r.status === 401 ? 'revisar clave y método de autenticación' : 'revisar permisos y reglas de acceso';
}

export function coverageReminder(c: Coverage, now: Date): string | undefined {
  const last = c.sessions.lastValidAt ? 'última lectura válida de sesiones ' + c.sessions.lastValidAt : 'sin lectura válida de sesiones registrada';
  if (!fresh(c, now)) return 'JELLYFIN: sin muestra reciente; última comprobación ' + c.checkedAt + '; ' + last;
  if (c.publicApi.kind === 'ok' && c.sessions.kind === 'ok') return;
  return 'JELLYFIN: API pública: ' + detail(c.publicApi) + '; sesiones: ' + detail(c.sessions) +
    (accessIssue(c.sessions) ? '; ' + accessAction(c.sessions) : '') + '; ' + last;
}

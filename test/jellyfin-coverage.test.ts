import { createServer } from 'node:http';
import { once } from 'node:events';
import type { AddressInfo } from 'node:net';
import { describe, expect, it, vi } from 'vitest';
import { configuredJellyfin, JellyfinMonitor } from '../src/adapters/jellyfin-monitor.js';
import { COVERAGE_KEY, probeJson, publicInfo, readCoverage, sessionList } from '../src/adapters/jellyfin-coverage.js';
import { DigestScheduler } from '../src/digest.js';
import { Dispatcher } from '../src/dispatcher.js';
import { HealthRegistry } from '../src/health.js';
import { IncidentManager, type MonitorMode } from '../src/incidents.js';
import { fakeGateway, silentLog, tempState } from './helpers.js';

const publicBody = { Id: 'private-server-id', Version: 'fixture' };
const publicOk = () => Response.json(publicBody);
const fail = (status: number) => new Response('sensitive response detail', { status });
const sessionsOk = () => Response.json([]);
function setup(mode: MonitorMode = 'live', key = 'private-fixture-key') {
  const state = tempState(), gw = fakeGateway(), health = new HealthRegistry([]);
  const logs: unknown[] = [];
  const log = { ...silentLog, warn: (...args: unknown[]) => logs.push(args) };
  const dispatcher = new Dispatcher(gw.client, state, log);
  const now = { t: Date.now() }, clock = () => new Date(now.t);
  const incidents = new IncidentManager(state, dispatcher, mode, log, clock);
  const endpoint = { public: publicOk, sessions: sessionsOk };
  const requests: { url: string; auth: string | null; legacy: boolean; redirect: RequestInit['redirect'] }[] = [];
  const fn: typeof fetch = async (url, init) => {
    const headers = new Headers(init?.headers);
    requests.push({ url: String(url), auth: headers.get('authorization'), legacy: headers.has('x-emby-token'), redirect: init?.redirect });
    return String(url).endsWith('/System/Info/Public') ? endpoint.public() : endpoint.sessions();
  };
  const create = () => new JellyfinMonitor({ url: 'http://jf.test/base', apiKey: key, intervalMs: 30_000 },
    mode, dispatcher, incidents, state, health, log, fn, undefined, clock);
  let monitor = create();
  const tick = async (ms = 30_000) => { now.t += ms; await monitor.tick(); };
  return {
    state, sent: gw.sent, health, now, logs, endpoint, requests, tick,
    restart: () => { monitor.stop(); monitor = create(); },
    coverage: () => readCoverage(state.getServiceBaseline(COVERAGE_KEY))!,
    digest: new DigestScheduler(gw.client, state, 0, log, clock, health)
  };
}

describe('dos sondas Jellyfin, evidencia y episodios', () => {
  it('al arrancar, URL y modo seleccionan el monitor; la credencial no desactiva la supervisión', () => {
    const config = { hostMonitorMode: 'live' as const, jellyfinUrl: 'http://fixture.test/base/', jellyfinApiKey: '', jellyfinCheckMs: 30_000 };
    expect(configuredJellyfin(config)).toEqual({ url: 'http://fixture.test/base', apiKey: '', intervalMs: 30_000 });
    expect(configuredJellyfin({ ...config, hostMonitorMode: 'off' })).toBeUndefined();
    expect(configuredJellyfin({ ...config, jellyfinUrl: '' })).toBeUndefined();
  });
  it('sustituye un aviso genérico heredado sin borrarlo ni anunciar una falsa recuperación', async () => {
    const h = setup(), date = new Date(h.now.t).toISOString();
    h.state.setIncident({
      key: 'jellyfin.monitor', openedAt: date, updatedAt: date, severity: 'warning', notified: true,
      lastNotificationAttemptAt: date, healthyObservations: 0, message: 'JELLYFIN: no se pudo consultar la API'
    });
    h.endpoint.sessions = () => fail(401);
    await h.tick(); await h.tick();
    expect(h.state.activeIncidentCount()).toBe(1);
    expect(h.state.data.withdrawnIncidents).toHaveLength(1);
    expect(h.state.data.withdrawnIncidents[0]?.reason).toBe('jellyfin_diagnosis_replaced');
    expect(h.sent.map(t => t.transition)).toEqual(['opened']);
  });
  it.each([401, 403])('público 200, sesiones %i: aviso de acceso inmediato, no caída ni actividad', async status => {
    const h = setup(); h.endpoint.sessions = () => fail(status);
    await h.tick(); await h.tick();
    expect(h.sent.map(t => t.rule_id)).toEqual(['jellyfin.access.warning']);
    expect(h.sent[0]?.message).toContain('API pública operativa'); expect(h.sent[0]?.message).toContain(String(status));
    expect(h.sent[0]?.message).toContain(status === 401 ? 'clave' : 'permisos');
    expect(h.health.snapshot().jellyfin.connected).toBe(true);
    expect(h.health.snapshot()['jellyfin-sessions'].connected).toBe(false);
    expect(h.coverage().sessions).toMatchObject({ kind: 'http', status, lastValidAt: null });
    expect(h.requests.every(r => r.redirect === 'manual')).toBe(true);
    const evidence = JSON.stringify([h.logs, h.sent, h.coverage(), h.digest.compose()]);
    for (const secret of ['private-fixture-key', 'sensitive response detail', 'private-server-id', 'http://']) expect(evidence).not.toContain(secret);
  });

  it('usa Authorization MediaBrowser solo para /Sessions, sin cabecera antigua ni token en la URL', async () => {
    const h = setup(); await h.tick();
    expect(h.requests).toHaveLength(2);
    expect(h.requests).toContainEqual({ url: 'http://jf.test/base/System/Info/Public', auth: null, legacy: false, redirect: 'manual' });
    expect(h.requests).toContainEqual({
      url: 'http://jf.test/base/Sessions', legacy: false, redirect: 'manual',
      auth: expect.stringMatching(/^MediaBrowser Client="Atalaya", Device="[^"]+", DeviceId="[^"]+", Version="[^"]+", Token="private-fixture-key"$/)
    });
  });

  it('sin clave: mantiene sonda pública, no consulta sesiones ni renueva el incidente tras reiniciar', async () => {
    const h = setup('live', '  '); await h.tick(); h.restart(); await h.tick();
    expect(h.requests).toHaveLength(2); expect(h.requests.every(r => r.url.endsWith('/Public'))).toBe(true);
    expect(h.sent).toHaveLength(1); expect(h.sent[0]?.message).toContain('falta la clave');
    expect(h.coverage().sessions.kind).toBe('missing_key');
  });

  it('dos fallos de red simultáneos: un aviso técnico, no un diagnóstico de credencial', async () => {
    const h = setup(); h.endpoint.public = h.endpoint.sessions = () => { throw new TypeError('private-fixture-key'); };
    await h.tick(); expect(h.sent).toHaveLength(0);
    await h.tick(); expect(h.sent.map(t => t.rule_id)).toEqual(['jellyfin.public.warning']);
    expect(h.coverage().sessions.kind).toBe('network');
    h.endpoint.sessions = sessionsOk; await h.tick(); expect(h.health.snapshot()['jellyfin-sessions'].connected).toBe(true);
    expect(h.sent).toHaveLength(1);
    h.endpoint.public = publicOk; await h.tick(); await h.tick();
    expect(h.sent[1]).toMatchObject({ transition: 'recovered', episode_id: h.sent[0]?.episode_id });
  });

  it.each(['timeout', '5xx', 'html', 'invalid-row', 'duplicate-id', 'redirect'])('sesiones %s no es una lectura válida ni borra baseline', async failure => {
    const h = setup(); h.endpoint.sessions = () => Response.json([{ Id: 'known', UserName: 'sample' }]); await h.tick();
    const previous = h.coverage().sessions.lastValidAt;
    h.endpoint.sessions = () => {
      if (failure === 'timeout') throw new DOMException('fixture', 'TimeoutError');
      if (failure === 'html') return new Response('<html>login</html>');
      if (failure === 'invalid-row') return Response.json([{ Id: 'other' }, { Missing: 'Id' }]);
      if (failure === 'duplicate-id') return Response.json([{ Id: 'a b' }, { Id: 'a_b' }]);
      return fail(failure === 'redirect' ? 302 : 503);
    };
    await h.tick(); await h.tick();
    expect(h.state.getServiceBaseline('jellyfin.session.known')).toBeDefined();
    expect(h.state.getServiceBaseline('jellyfin.session.other')).toBeUndefined();
    expect(h.coverage().sessions.lastValidAt).toBe(previous);
    expect(h.sent.map(t => t.rule_id)).toEqual(['jellyfin.monitor.warning']);
    expect(h.sent[0]?.message).toContain(failure === 'timeout' ? 'tiempo de espera' : failure === '5xx' ? '503' : failure === 'redirect' ? '302' : 'no válida');
    h.endpoint.sessions = () => fail(401); await h.tick();
    expect(h.sent.at(-1)?.rule_id).toBe('jellyfin.access.warning');
  });

  it('exige dos lecturas válidas consecutivas; un hueco, reinicio o 503 no confirma recuperación', async () => {
    const h = setup(); h.endpoint.sessions = () => fail(401); await h.tick(); h.endpoint.sessions = sessionsOk;
    await h.tick(); h.restart(); await h.tick(); await h.tick(300_000); expect(h.sent).toHaveLength(1);
    h.endpoint.sessions = () => fail(503); await h.tick(); h.endpoint.sessions = sessionsOk;
    await h.tick(); expect(h.sent).toHaveLength(1); await h.tick();
    expect(h.sent[1]).toMatchObject({ rule_id: 'jellyfin.access.warning', sequence: 2, episode_id: h.sent[0]?.episode_id });
    expect(h.coverage().sessions.kind).toBe('ok');
  });

  it('tras un intervalo ciego observa el presente sin inventar una conexión ni reproducción durante el hueco', async () => {
    const h = setup(); await h.tick(); h.endpoint.sessions = () => fail(401); await h.tick();
    h.endpoint.sessions = () => Response.json([{ Id: 'new', NowPlayingItem: { Name: 'playing' } }]); await h.tick();
    h.endpoint.sessions = () => Response.json([{ Id: 'new' }]); await h.tick();
    expect(h.sent.map(t => t.transition)).toEqual(['opened', 'recovered']);
    h.endpoint.sessions = () => Response.json([{ Id: 'new', NowPlayingItem: { Name: 'later' } }]); await h.tick();
    expect(h.sent.at(-1)?.rule_id).toBe('jellyfin.playback-start.activity');
    h.endpoint.sessions = sessionsOk; await h.tick();
    expect(h.state.getServiceBaseline('jellyfin.session.new')).toBeUndefined();
  });

  it('recordatorio diario con fecha de última lectura; una muestra vieja no se presenta como un 401 actual', async () => {
    const h = setup(); await h.tick(); const last = h.coverage().sessions.lastValidAt!;
    h.endpoint.sessions = () => fail(401); await h.tick();
    expect(h.digest.compose()).toContain(last);
    await h.digest.tick(); await h.digest.tick();
    expect(h.sent.filter(t => t.rule_id === 'atalaya.digest.activity')).toHaveLength(1);
    expect(h.sent.at(-1)?.message).toContain('401'); h.now.t += 300_000;
    expect(h.digest.compose()).toContain('sin muestra reciente'); expect(h.digest.compose()).not.toContain('HTTP 401');
  });
  it('dry-run observa sin despachar; off no consulta', async () => {
    const dry = setup('dry-run', ''); await dry.tick(); expect(dry.sent).toEqual([]); expect(dry.coverage().sessions.kind).toBe('missing_key');
    const off = setup('off'); await off.tick(); expect(off.requests).toEqual([]); expect(off.coverage()).toBeUndefined();
  });
  it('el límite de tamaño y el esquema público no convierten un portal HTML o un JSON ajeno en disponibilidad', async () => {
    for (const response of [Response.json({ message: 'proxy' }), Response.json(publicBody, { headers: { 'content-length': '100000' } }),
    new Response('x'.repeat(1000))]) {
      expect(await probeJson('http://jf.test', publicInfo, async () => response, new AbortController().signal, 100))
        .toMatchObject({ ok: false, error: { kind: 'invalid' } });
    }
    expect(sessionList([])).toBe(true); expect(sessionList([null])).toBe(false);
  });
  it('no reenvía token a otro origen ante un redirect HTTP real', async () => {
    const leaked = vi.fn(), sink = createServer((_q, s) => { leaked(); s.end('[]'); });
    sink.listen(0, '127.0.0.1'); await once(sink, 'listening');
    const base = createServer((_q, s) => s.writeHead(302, { location: 'http://127.0.0.1:' + (sink.address() as AddressInfo).port + '/other' }).end());
    base.listen(0, '127.0.0.1'); await once(base, 'listening');
    try {
      const r = await probeJson('http://127.0.0.1:' + (base.address() as AddressInfo).port + '/Sessions', sessionList,
        fetch, new AbortController().signal, 1024, 'fixture');
      expect(r).toMatchObject({ ok: false, error: { kind: 'http', status: 302 } }); expect(leaked).not.toHaveBeenCalled();
    } finally {
      for (const s of [base, sink]) { s.closeAllConnections(); await new Promise<void>(resolve => s.close(() => resolve())); }
    }
  });
});

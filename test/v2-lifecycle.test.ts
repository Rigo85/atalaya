import { mkdtempSync, readFileSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';
import { tmpdir } from 'node:os';
import { describe, expect, it, vi } from 'vitest';
import { GatewayClient } from '../src/gateway.js';
import { IncidentManager } from '../src/incidents.js';
import { Dispatcher } from '../src/dispatcher.js';
import { StateStore } from '../src/state.js';
import { TransitionJournal } from '../src/transition-journal.js';
import { transition, type Transition } from '../src/transitions.js';
import { receipt, silentLog } from './helpers.js';

const cfg = { url: 'http://gw.test', apiKey: 'fixture' };
const newDir = () => mkdtempSync(join(tmpdir(), 'v2-lifecycle-'));

describe('v2: reinicio y evidencia', () => {
  it('combina solo la misma señal en una ventana fija que no se alarga al repetir', () => {
    const file = join(newDir(), 'window.sqlite'), now = Date.now();
    const signal = (ms: number) => transition('pm2.restart.activity', 'activity', 'reinicio', new Date(now + ms));
    const one = new TransitionJournal(file).signal(signal(0), 'recurso-a');
    const next = new TransitionJournal(file);
    expect(next.signal(signal(29_000), 'recurso-a')).toEqual(one);
    expect(next.signal(signal(29_000), 'recurso-b').episode_id).not.toBe(one.episode_id);
    expect(next.signal(signal(30_000), 'recurso-a').episode_id).not.toBe(one.episode_id);
  });

  it('rechaza recibos ajenos o incompletos y conserva evidencia de ambos canales sin reintentar admisiones parciales', async () => {
    for (const variant of ['episode', 'severity', 'route', 'partial']) {
      const t = transition('fixture.critical', 'opened', 'prueba');
      const data = await receipt(t).json();
      if (variant === 'episode') data.episode_id = 'otro';
      if (variant === 'severity') data.severity = 'warning';
      if (variant === 'route') data.routes.pop();
      if (variant === 'partial') Object.assign(data.routes[1], { state: 'deferred', reason: 'channel_not_authorized' });
      const post = vi.fn(async () => Response.json(data, { status: 201 }));
      const client = new GatewayClient(cfg, silentLog, post);
      const result = await client.send(t);
      expect(result.outcome).toBe('rejected');
      if (variant === 'partial') {
        expect(result.receipt?.routes).toHaveLength(2);
        expect(result.retryable).toBe(false);
        await client.send(t);
        expect(post).toHaveBeenCalledOnce();
      } else expect(result.reason).toBe('invalid_receipt');
    }
  });

  it('conserva la recuperación y su cuerpo si el Gateway está pausado y Atalaya reinicia', async () => {
    const root = newDir(), path = join(root, 'state.json'), at = Date.now();
    let now = at, paused = false;
    const requests: Transition[] = [];
    const fetchFn: typeof fetch = async (_url, init) => {
      const body = JSON.parse(String(init?.body));
      requests.push(body);
      return paused ? Response.json({ reason: 'output_paused' }, { status: 503 }) : receipt(body);
    };
    const setup = () => {
      const state = new StateStore(path);
      const gw = new GatewayClient(cfg, silentLog, fetchFn, undefined, new TransitionJournal(path + '.v2.sqlite'));
      return { state, incidents: new IncidentManager(state, new Dispatcher(gw, state, silentLog),
        'live', silentLog, () => new Date(now)) };
    };
    const bad = { key: 'local.memory', severity: 'critical', message: 'RAM baja' } as const;
    const ok = { ...bad, severity: 'ok', message: 'RAM normal' } as const;
    let ctx = setup();
    await ctx.incidents.observe(bad);
    paused = true;
    await ctx.incidents.observe(ok);
    await ctx.incidents.observe(ok);
    expect(ctx.state.getIncident(bad.key)?.closing).toMatchObject({ sequence: 2, episode_id: requests[0]?.episode_id });
    ctx = setup(); paused = false; now += 16 * 60_000;
    const clock = vi.spyOn(Date, 'now').mockReturnValue(now);
    try { await ctx.incidents.observe({ ...ok, message: 'lectura más reciente' }); }
    finally { clock.mockRestore(); }
    expect(requests[1]).toEqual(requests[2]);
    expect(ctx.state.getIncident(bad.key)).toBeUndefined();
  });

  it('no reproduce pendientes de otro proceso hasta su revalidación, ni reabre lo ya cerrado', () => {
    const path = join(newDir(), 'queue.sqlite');
    const t = transition('fixture.critical', 'opened', 'prueba'), j1 = new TransitionJournal(path);
    j1.stage(t);
    const j2 = new TransitionJournal(path);
    expect(j2.pending()).toEqual([]);
    j2.stage(t);
    expect(j2.pending()).toEqual([t]);
    const closing = transition(t.rule_id, 'recovered', 'normal', new Date(), t.episode_id);
    j2.stage(closing);
    expect(j2.pending()).toEqual([closing]);
    expect(j2.stage(t)?.reason).toBe('superseded');
    expect(() => j2.stage({ ...t, message: 'cambio' })).toThrow('local_idempotency_conflict');
  });

  it('no reemplaza un estado ilegible por uno vacío', () => {
    const path = join(newDir(), 'state.json');
    writeFileSync(path, '{dañado');
    expect(() => new StateStore(path)).toThrow();
    expect(readFileSync(path, 'utf8')).toBe('{dañado');
  });
});

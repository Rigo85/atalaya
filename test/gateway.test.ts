import { describe, expect, it, vi } from 'vitest';
import { GatewayClient } from '../src/gateway.js';

import { transition } from '../src/transitions.js';
import { receipt } from './helpers.js';

const cfg = { url: 'http://gateway.test', apiKey: 'key' };
const opts = transition('test.critical', 'opened', 'alerta');

function logger() {
  return { warn: vi.fn(), error: vi.fn() };
}

describe('GatewayClient', () => {
  it.each([true, false])('el cierre crítico repetido exige un DONE correlacionado para SMS: %s', async valid => {
    const item=transition('test.critical','recovered','prueba');
    const b=await receipt(item).json();
    Object.assign(b.routes[1],{state:'provider_accepted',reason:'goip_done',attempts:1,
      goip_confirmed:valid,provider_message_id:null,provider_accepted_at:new Date().toISOString()});
    const client=new GatewayClient(cfg,logger(),async()=>Response.json(b,{status:200}));
    expect((await client.send(item)).outcome).toBe(valid?'deduplicated':'rejected');
  });
  it.each([true, false])('un recibo físico repetido exige evidencia de Telegram: %s', async valid => {
    const item = transition('test.activity', 'activity', 'prueba');
    const b = await receipt(item).json();
    Object.assign(b.routes[0], { state: 'provider_accepted', reason: 'telegram_accepted', attempts: 1,
      provider_message_id: valid ? 24 : null, provider_accepted_at: new Date().toISOString() });
    const client = new GatewayClient(cfg, logger(), async () => Response.json(b, {status: 200}));
    expect((await client.send(item)).outcome).toBe(valid ? 'deduplicated' : 'rejected');
  });
  it('acepta una notificación encolada y una deduplicada', async () => {
    for (const response of [
      receipt(opts),
      receipt(opts, 200),
    ]) {
      const client = new GatewayClient(cfg, logger(), vi.fn(async () => response) as typeof fetch);
      expect((await client.send(opts)).outcome).toBe(response.status === 200 ? 'deduplicated' : 'accepted');
    }
  });

  it('no interpreta un 2xx suprimido por capacidad como enviado', async () => {
    const log = logger();
    const fetchFn = vi.fn(async () => new Response('{"status":"suppressed"}', { status: 202 }));
    const client = new GatewayClient(cfg, log, fetchFn as typeof fetch);
    expect((await client.send(opts)).outcome).toBe('rejected');
    expect(fetchFn).toHaveBeenCalledTimes(1);
    expect(log.error).toHaveBeenCalledOnce();
  });

  it('429 recuperable se registra, no se reintenta en línea y conserva Retry-After', async () => {
    const fetchFn = vi.fn(async () => new Response(
      '{"status":"suppressed","reasons":["rate_limit:api_key"],"retryable":true}',
      { status: 429, headers: { 'retry-after': '3600' } },
    ));
    const client = new GatewayClient(cfg, logger(), fetchFn as typeof fetch);
    await expect(client.send(opts)).resolves.toMatchObject({
      outcome: 'rejected', reason: 'rate_limit:api_key', retryable: true, retryAfterMs: 3_600_000,
    });
    expect(fetchFn).toHaveBeenCalledTimes(1);
  });

  it('503 respeta Retry-After antes de reintentar', async () => {
    const fetchFn = vi.fn()
      .mockResolvedValueOnce(new Response('{}', { status: 503, headers: { 'retry-after': '60' } }))
      .mockResolvedValueOnce(receipt(opts));
    const delays: number[] = [];
    const client = new GatewayClient(
      cfg,
      logger(),
      fetchFn as typeof fetch,
      async (ms) => { delays.push(ms); },
    );
    expect((await client.send(opts)).outcome).toBe('accepted');
    expect(fetchFn).toHaveBeenCalledTimes(2);
    expect(delays).toEqual([60_000]);
  });

  it('limita Retry-After remoto a cinco minutos', async () => {
    const fetchFn = vi.fn()
      .mockResolvedValueOnce(new Response('{}', { status: 503, headers: { 'retry-after': '3600' } }))
      .mockResolvedValueOnce(receipt(opts));
    const delays: number[] = [];
    const client = new GatewayClient(
      cfg,
      logger(),
      fetchFn as typeof fetch,
      async (ms) => { delays.push(ms); },
    );
    expect((await client.send(opts)).outcome).toBe('accepted');
    expect(delays).toEqual([300_000]);
  });

  it('stop cancela una espera de reintento y no vuelve a llamar al gateway', async () => {
    const fetchFn = vi.fn(async () => new Response('{}', { status: 503 }));
    const client = new GatewayClient(
      cfg,
      logger(),
      fetchFn as typeof fetch,
      async (_ms, signal) => new Promise<void>((_resolve, reject) => {
        signal?.addEventListener('abort', () => reject(new Error('aborted')), { once: true });
      }),
    );
    const sending = client.send(opts);
    await vi.waitFor(() => expect(fetchFn).toHaveBeenCalledOnce());
    client.stop();
    await expect(sending).resolves.toMatchObject({ outcome: 'rejected', reason: 'shutdown' });
    expect(fetchFn).toHaveBeenCalledOnce();
  });
});

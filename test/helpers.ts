import { mkdtempSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { StateStore } from '../src/state.js';
import { GatewayClient } from '../src/gateway.js';
import { Dispatcher } from '../src/dispatcher.js';

import type { Transition } from '../src/transitions.js';

export function receipt(body: Transition, status = 201): Response {
  const severity = body.rule_id.split('.').at(-1);
  return Response.json({ ...body, severity, receipt_id: '12345678-1234-4123-8123-123456789abc',
    routes: ['telegram', 'sms'].map(channel => channel === 'sms' && severity !== 'critical'
      ? { channel, state: 'not_applicable', reason: 'noncritical',part:1,attempts:0 }
      : { channel, state: 'pending', reason: 'simulation_queue', target_ref: 'fixture',part:1,attempts:0 }) }, { status });
}

export const silentLog = {
  info: () => {},
  warn: () => {},
  error: () => {},
};

export function tempState(): StateStore {
  return new StateStore(join(mkdtempSync(join(tmpdir(), 'atalaya-')), 'state.json'));
}

/** GatewayClient con fetch falso que registra los envíos */
export function fakeGateway(): { client: GatewayClient; sent: Transition[]; failWith?: () => number } {
  const box: { client: GatewayClient; sent: Transition[]; failStatus: number | null } = {
    client: null as unknown as GatewayClient,
    sent: [],
    failStatus: null,
  };
  const fetchFn = (async (_url: unknown, init?: { body?: string }) => {
    if (box.failStatus) return new Response('{}', { status: box.failStatus });
    const body = JSON.parse(String(init?.body ?? '{}'));
    box.sent.push(body);
    return receipt(body);
  }) as typeof fetch;
  box.client = new GatewayClient(
    { url: 'http://gw.test', apiKey: 'k' },
    silentLog,
    fetchFn,
  );
  return box as unknown as { client: GatewayClient; sent: Transition[] };
}

export function makeDispatcher() {
  const state = tempState();
  const gw = fakeGateway();
  return { dispatcher: new Dispatcher(gw.client, state, silentLog), sent: gw.sent, state,
    flush:()=>gw.client.flushBursts(undefined,undefined,()=>Date.now()+120_000) };
}

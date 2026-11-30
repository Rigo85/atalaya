import { createServer } from 'node:http';
import { mkdtempSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { once } from 'node:events';
import { expect, it, vi } from 'vitest';
import { DockerCatalog } from '../src/docker-catalog.js';
import { DockerWatcher } from '../src/adapters/docker-events.js';
import { IncidentManager } from '../src/incidents.js';
import { HealthRegistry } from '../src/health.js';
import { makeDispatcher, silentLog } from './helpers.js';

it('socket HTTP local: inventario completo, fallo de lectura, ausencia y recuperación sin eventos', async () => {
  const path = join(mkdtempSync(join(tmpdir(), 'docker-wire-')), 'engine.sock');
  const ctx = makeDispatcher(), catalog = new DockerCatalog(), health = new HealthRegistry();
  catalog.set('container:test', 'expected', 'critical', 0);
  const watcher = new DockerWatcher(ctx.dispatcher, catalog, new IncidentManager(ctx.state, ctx.dispatcher, 'live', silentLog),
    { sockPath: path, downGraceMs: 140, pollMs: 100, ignore: [] }, silentLog, health);
  let mode: 'running' | 'missing' | 'failure' = 'running';
  const seen = new Set<string>();
  const server = createServer((req, res) => {
    seen.add(req.method + ' ' + req.url?.split('?')[0]);
    if (req.url?.startsWith('/events?')) { res.writeHead(200); res.flushHeaders(); return; }
    if (req.url != '/containers/json?all=1') { res.writeHead(404).end(); return; }
    if (mode === 'failure') { res.writeHead(503).end(); return; }
    res.end(JSON.stringify(mode === 'missing' ? [] : [{ Names: ['/test'], Id: 'fixture', Labels: {}, State: 'running' }]));
  });
  server.listen(path);
  await once(server, 'listening');
  try {
    await watcher.start();
    expect(catalog.list()[0]?.running).toBe(1);
    expect((await watcher.currentStates()).get('container:test')).toBe('running');
    mode = 'failure';
    await expect(watcher.currentStates()).rejects.toThrow();
    await vi.waitFor(() => expect(catalog.coverage().unavailable).toBe(1));
    expect(catalog.list()[0]?.running).toBe(1);
    expect(ctx.sent).toHaveLength(0);
    mode = 'missing';
    await vi.waitFor(() => expect(ctx.sent).toHaveLength(1), { timeout: 4000 });
    mode = 'running';
    await vi.waitFor(() => expect(ctx.sent).toHaveLength(2), { timeout: 4000 });
    expect(ctx.sent[1]).toMatchObject({ sequence: 2, episode_id: ctx.sent[0]?.episode_id });
    expect([...seen].sort()).toEqual(['GET /containers/json', 'GET /events']);
  } finally { watcher.stop(); server.closeAllConnections(); await new Promise<void>(resolve => server.close(() => resolve())); }
});

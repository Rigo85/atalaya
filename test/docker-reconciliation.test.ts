import { describe, expect, it } from 'vitest';
import { DockerCatalog } from '../src/docker-catalog.js';
import { DockerWatcher } from '../src/adapters/docker-events.js';
import { IncidentManager } from '../src/incidents.js';
import { makeDispatcher, silentLog } from './helpers.js';

const labels = (oneoff = false) => ({
  'com.docker.compose.project': 'demo', 'com.docker.compose.service': 'db',
  'com.docker.compose.oneoff': oneoff ? 'True' : 'False'
});
function row(name: string, state = 'running', attrs: Record<string, string> = {}) {
  return { Id: 'fixture-' + name, Names: name ? ['/' + name] : [], State: state, Labels: attrs };
}
function setup() {
  const ctx = makeDispatcher(), catalog = new DockerCatalog(), clock = { t: Date.now() };
  const incidents = new IncidentManager(ctx.state, ctx.dispatcher, 'live', silentLog, () => new Date(clock.t));
  const watcher = new DockerWatcher(ctx.dispatcher, catalog, incidents, { sockPath: '/unused', ignore: [], downGraceMs: 90_000, pollMs: 30_000 }, silentLog, undefined, () => clock.t);
  return { ...ctx, catalog, clock, watcher, tick: (raw: unknown, ms = 30_000) => { clock.t += ms; return watcher.applySnapshot(raw); } };
}

describe('reconciliación desde muestras de Docker', () => {
  it('seis temporales no esperados, incluso heredados, no avisan por ausencia; lo esperado sí', async()=>{
    const {catalog,tick,sent}=setup();
    const temporary=Array.from({length:6},(_,i)=>'fixture-temp-'+i);
    catalog.importLegacy(temporary);
    catalog.set('container:fixture-service','expected','warning',0);
    await tick([row('fixture-service'),...temporary.map(n=>row(n))]);
    for(let i=0;i<5;i++)await tick([row('fixture-service')]);
    expect(sent).toEqual([]);expect(catalog.legacy()).toHaveLength(6);
    for(let i=0;i<4;i++)await tick([]);
    expect(sent.map(t=>t.rule_id)).toEqual(['docker.missing.warning']);catalog.close();
  });
  it('34 nombres heredados no crean 34 ausencias, no se promueve ni el descubrimiento ni el one-off', async () => {
    const { catalog, tick, sent } = setup();
    catalog.importLegacy(['demo-db-1', ...Array.from({ length: 33 }, (_, i) => 'old-' + i)]);
    catalog.importLegacy(['unrelated']);
    await tick([row('demo-db-1', 'running', labels()), row('anon-task'), row('demo-db-run-test', 'running', labels(true)), row('')]);
    expect(catalog.list().map(e => e.kind)).toEqual(['candidate', 'candidate', 'oneoff']);
    expect(catalog.legacy()).toHaveLength(34);
    expect(catalog.legacy().find(e => e.name === 'demo-db-1')?.resolved_id).toBe('compose:demo/db');
    for (let i = 0; i < 8; i++) await tick([]);
    expect(catalog.list()).toEqual([]); expect(catalog.legacy()).toHaveLength(34); expect(sent).toEqual([]);
  });

  it('parada ordenada, gracia y recuperación bajo otra instancia: un solo episodio crítico', async () => {
    const { catalog, tick, sent, state, watcher } = setup();
    catalog.set('compose:demo/db', 'expected', 'critical', 0);
    await tick([row('old', 'running', labels())]);
    await watcher.handleEvent({ Type: 'container', Action: 'die', Actor: { Attributes: { ...labels(), name: 'old', exitCode: '0' } } });
    const notUp = [row('old', 'exited', labels()), row('manual', 'running', labels(true))];
    for (let i = 0; i < 3; i++) await tick(notUp);
    expect(sent).toHaveLength(0);
    await tick(notUp); await tick(notUp);
    expect(sent.map(t => t.rule_id)).toEqual(['docker.missing.critical']);
    await tick([row('replacement', 'running', labels()), row('old', 'exited', labels())]);
    expect(sent).toHaveLength(1);
    await tick([row('replica-new', 'running', labels())]);
    expect(sent[1]).toMatchObject({ transition: 'recovered', rule_id: 'docker.missing.critical', episode_id: sent[0]?.episode_id });
    expect(state.activeIncidentCount()).toBe(0);
  });

  it('un contenedor anónimo no oculta una caída Compose ni demuestra por sí solo una caída standalone', async () => {
    const { catalog, tick, sent } = setup();
    catalog.set('compose:demo/db', 'expected', 'warning', 0); catalog.set('container:standalone', 'expected', 'critical', 0);
    for (let i = 0; i < 4; i++) await tick([row('')]);
    expect(sent.map(t => t.rule_id)).toEqual(['docker.missing.warning']);
    expect(catalog.coverage().unidentified).toBe(1);
  });

  it('una muestra inválida conserva la anterior; tras un hueco se exige una nueva ventana', async () => {
    const { catalog, tick, sent, watcher } = setup();
    catalog.set('container:db', 'expected', 'warning', 0);
    await tick([row('db')]); await expect(tick([{}])).rejects.toThrow();
    expect(catalog.list()[0]?.running).toBe(1);
    await tick([]); await tick([]); watcher.gap('socket perdido');
    await tick([], 3_600_000); await tick([]); await tick([]);
    expect(sent).toHaveLength(0); await tick([]);
    expect(sent).toHaveLength(1);
    await tick([row('db')]); watcher.gap('otro hueco'); await tick([row('db')]); expect(sent).toHaveLength(1);
    await tick([row('db')]); expect(sent).toHaveLength(2);
  });

  it('una réplica running basta; ni paused ni restarting confirman ejecución', async () => {
    const { catalog, tick, sent } = setup(); catalog.set('compose:demo/db', 'expected', 'critical', 0);
    const partial = [row('r1', 'paused', labels()), row('r2', 'running', labels())];
    for (let i = 0; i < 5; i++) await tick(partial);
    expect(catalog.list()[0]).toMatchObject({ instances: 2, running: 1 }); expect(sent).toHaveLength(0);
    for (let i = 0; i < 4; i++) await tick([partial[0], row('r3', 'restarting', labels())]);
    expect(sent).toHaveLength(1);
  });

  it('mantenimiento no inventa recuperación; retiro archiva, reactivar inicia otro episodio', async () => {
    const { catalog, tick, sent, clock, state } = setup();
    catalog.set('container:db', 'expected', 'critical', 0, clock.t + 90_000);
    for (let i = 0; i < 5; i++) await tick([]);
    expect(sent).toHaveLength(0);
    await tick([]); expect(sent).toHaveLength(1);
    catalog.set('container:db', 'retired', 'critical', 1);
    // La reactivación también puede ocurrir entre muestras.
    catalog.set('container:db', 'expected', 'critical', 2);
    for (let i = 0; i < 4; i++) await tick([]);
    expect(state.data.withdrawnIncidents).toHaveLength(1);
    expect(sent.map(t => t.transition)).toEqual(['opened', 'opened']);
    expect(sent[0]?.episode_id).not.toBe(sent[1]?.episode_id);
  });
});

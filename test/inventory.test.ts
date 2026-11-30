import { mkdtempSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { describe, expect, it } from 'vitest';
import { runInventory } from '../src/inventory-cli.js';
import { DockerCatalog } from '../src/docker-catalog.js';
import { TransitionJournal } from '../src/transition-journal.js';
import { transition } from '../src/transitions.js';

describe('catálogo compartido por CLI y daemon', () => {
  it('rechaza escrituras con revisión obsoleta; observar no cambia una decisión', () => {
    const path = join(mkdtempSync(join(tmpdir(), 'catalog-')), 'shared.sqlite');
    const daemon = new DockerCatalog(path), cli = new DockerCatalog(path), lines: string[] = [];
    const run = (...args: string[]) => runInventory(args, cli, s => lines.push(s));
    expect(run('set', 'compose:test/cache', 'expected', 'warning', '--rev', '0')).toBe(0);
    expect(run('set', 'compose:test/cache', 'retired', 'warning', '--rev', '0')).toBe(1);
    expect(run('set', 'compose:test/cache', 'retired', 'warning', '--rev', '1')).toBe(0);
    daemon.sample([], [], Date.now());
    expect(daemon.policy('compose:test/cache')).toMatchObject({ kind: 'retired', revision: 2 });
    expect(daemon.history('compose:test/cache')).toHaveLength(2);
    expect(run('list')).toBe(0);
    expect(lines.at(-1)).toContain('retired');
    expect(run('set', 'job:test/cache', 'expected', 'critical', '--rev', '0')).toBe(1);
    expect(run('forget', 'test', '--yes')).toBe(2);
  });
  it('solo mantenimiento temporal, con revisión correcta y vencimiento explícito', () => {
    const cat = new DockerCatalog(), run = (...args: string[]) => runInventory(args, cat, () => { });
    expect(run('set', 'container:db', 'expected', 'critical', '--rev', '0')).toBe(0);
    expect(run('mute', 'container:db', 'mañana', '--rev', '1')).toBe(1);
    expect(run('mute', 'container:db', new Date(Date.now() - 1000).toISOString(), '--rev', '1')).toBe(1);
    expect(run('mute', 'container:db', new Date(Date.now() + 60_000).toISOString(), '--rev', '1')).toBe(0);
    expect(run('unmute', 'container:db', '--rev', '1')).toBe(1);
    expect(run('unmute', 'container:db', '--rev', '2')).toBe(0);
    expect(cat.policy('container:db')?.mute_until).toBeNull();
  });
  it('archivo compartido: los cambios de política no tocan una transición pendiente', () => {
    const path = join(mkdtempSync(join(tmpdir(), 'catalog-')), 'shared.sqlite');
    const journal = new TransitionJournal(path), alert = transition('fixture.critical', 'opened', 'prueba');
    journal.stage(alert);
    const catalog = new DockerCatalog(path);
    catalog.importLegacy(['legacy']); catalog.set('container:edge', 'expected', 'critical', 0);
    expect(journal.pending()).toEqual([alert]);
  });
  it('retirar un episodio pendiente no reintenta ni cancela otro', () => {
    const journal = new TransitionJournal(), a = transition('docker.missing.critical', 'opened', 'a');
    const b = transition(a.rule_id, 'opened', 'b');
    journal.stage(a); journal.stage(b); journal.withdraw(a.episode_id);
    expect(journal.pending()).toEqual([b]);
    expect(journal.stage(a)).toMatchObject({ reason: 'policy_withdrawn', retryable: false });
  });
});

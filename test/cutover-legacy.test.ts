import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { expect, it } from 'vitest';
import { EgressDataError, parseEgressReport } from '../src/adapters/remote-vps.js';
import { Dispatcher } from '../src/dispatcher.js';
import { IncidentManager } from '../src/incidents.js';
import { StateStore } from '../src/state.js';
import { fakeGateway, silentLog } from './helpers.js';

it('conserva cinco originales; solo abre fallos actuales y no anuncia recuperaciones v1', async () => {
  const dir = mkdtempSync(join(tmpdir(), 'atalaya-cutover-'));
  const path = join(dir, 'state.json');
  const gateway = fakeGateway();
  const warnings = ['local.space.test-a', 'local.space.test-b', 'vps.egress'];
  const healthy = ['jellyfin.monitor', 'gluetun.vpn'];
  const originals = [...warnings, ...healthy].map(key => ({ key, severity:'warning' as const,
    openedAt:'2024-01-01T00:00:00Z', updatedAt:'2024-01-02T00:00:00Z', message:'original',
    notified:true, lastNotificationAttemptAt:'2024-01-01T00:00:01Z', healthyObservations:1 }));
  function manager(mode: 'live' | 'dry-run') {
    const state = new StateStore(path);
    return { state, manager: new IncidentManager(state, new Dispatcher(gateway.client, state, silentLog), mode, silentLog) };
  }
  try {
    const dry = manager('dry-run');
    for (const row of originals) dry.state.setIncident(row);
    for (const key of healthy) await dry.manager.observe({ key, severity:'ok', message:'ok' });
    expect(dry.state.activeIncidentCount()).toBe(5);
    const first = manager('live');
    for (const key of healthy) await first.manager.observe({ key, severity:'ok', message:'ok' });
    expect(first.state.activeIncidentCount()).toBe(5);
    expect(gateway.sent).toHaveLength(0);
    const next = manager('live');
    for (const key of healthy) await next.manager.observe({ key, severity:'ok', message:'ok' });
    expect(next.state.activeIncidentCount()).toBe(5);
    next.manager.breakHealthyStreak(healthy[0]!);
    for (const key of healthy) await next.manager.observe({ key, severity:'ok', message:'ok' });
    expect(next.state.activeIncidentCount()).toBe(4);
    await next.manager.observe({ key:healthy[0]!, severity:'ok', message:'ok' });
    for (const key of warnings) {
      for (let n=0; n<2; n++) await next.manager.observe({ key, severity:'warning', message:'medido ahora' });
    }
    expect(gateway.sent.map(row => [row.rule_id, row.transition, row.message])).toEqual(
      ['host.space.warning','host.space.warning','host.egress.warning'].map(rule => [rule,'opened','medido ahora']));
    const reloaded = new StateStore(path);
    expect(reloaded.activeIncidentCount()).toBe(3);
    expect(reloaded.data.legacyIncidentHistory.map(row => row.incident)).toHaveLength(5);
    expect(reloaded.data.legacyIncidentHistory.map(row => row.incident)).toEqual(expect.arrayContaining(originals));
  } finally { rmSync(dir, {recursive:true, force:true}); }
});

it('no confunde errores de contabilidad con consumo cero', () => {
  const at = '2026-01-02T08:34:15-05:00';
  const report = (day: unknown, month: unknown, sampled: unknown = at) => (
    { day_bytes:day, month_bytes:month, sampled_at:sampled, source:'vnic', through:'2026-01-02T13:00:00Z',
      day_minutes:480, day_expected:480, month_minutes:1920, month_expected:1920 }
  );
  for (const invalid of [null, report(18,-42), report(18,12), report(null,1), report('0',1),
    report(1.5,20), report(1,2,'invalid'), report(1,2,'2026-01-01')]) {
    expect(() => parseEgressReport(invalid, Date.parse(at))).toThrow(EgressDataError);
  }
  const r = report(18,45), now = Date.parse(at);
  expect(parseEgressReport(report(0,0), now)).toMatchObject({dayBytes:0, monthBytes:0, sampledAt:at});
  expect(parseEgressReport({...r,month_minutes:1910},now).monthMinutes).toBe(1910);
  for (const patch of [{source:'agent'}, {through:at}, {day_minutes:481}, {month_expected:1921},
    {day_minutes:0}, {month_minutes:0}, {day_minutes:479,month_minutes:1920}]) {
    expect(() => parseEgressReport({...r,...patch},now)).toThrow(EgressDataError);
  }
  expect(() => parseEgressReport(r,now+601000)).toThrow(EgressDataError);
  expect(() => parseEgressReport(r,now-121000)).toThrow(EgressDataError);
});

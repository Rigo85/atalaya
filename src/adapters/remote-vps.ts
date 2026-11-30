import { execFile } from 'node:child_process';
import { promisify } from 'node:util';
import type { HostSnapshot, SnapshotCollector } from './host-monitor.js';

const execFileAsync = promisify(execFile);

export interface EgressSnapshot {
  dayBytes: number;
  monthBytes: number;
  sampledAt: string;
}

export class EgressDataError extends Error {}

export function parseEgressReport(value: unknown): EgressSnapshot {
  if (!value || typeof value !== 'object') throw new EgressDataError('informe de egress invalido');
  const { day_bytes: dayBytes, month_bytes: monthBytes, sampled_at: sampledAt } = value as Record<string, unknown>;
  if (typeof dayBytes !== 'number' || !Number.isSafeInteger(dayBytes) || dayBytes < 0 ||
      typeof monthBytes !== 'number' || !Number.isSafeInteger(monthBytes) || monthBytes < dayBytes ||
      typeof sampledAt !== 'string' || !/^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(?:\.\d+)?(?:Z|[+-]\d\d:\d\d)$/.test(sampledAt) ||
      !Number.isFinite(Date.parse(sampledAt))) throw new EgressDataError('informe de egress invalido');
  return { dayBytes, monthBytes, sampledAt };
}

export interface NavidromeClientRecord {
  user: string;
  mediaId: string;
  ip: string;
  seenAt: string;
}

export class RemoteVpsClient {
  constructor(
    private host: string,
    private user: string,
    private port: number,
    private keyPath: string,
  ) {}

  collector(): SnapshotCollector {
    return () => this.run<HostSnapshot>('host');
  }

  async egress(): Promise<EgressSnapshot> {
    return parseEgressReport(await this.run<unknown>('egress'));
  }

  async navidromeClients(): Promise<NavidromeClientRecord[]> {
    const value = await this.run<unknown>('navidrome-clients');
    if (!Array.isArray(value)) throw new Error('respuesta navidrome-clients inválida');
    return value.filter((entry): entry is NavidromeClientRecord => {
      if (!entry || typeof entry !== 'object') return false;
      const record = entry as Partial<NavidromeClientRecord>;
      return typeof record.user === 'string' && typeof record.mediaId === 'string'
        && typeof record.ip === 'string' && typeof record.seenAt === 'string';
    });
  }

  private async run<T>(command: 'host' | 'egress' | 'navidrome-clients'): Promise<T> {
    const args = [
      '-o', 'BatchMode=yes',
      '-o', 'ConnectTimeout=8',
      '-o', 'StrictHostKeyChecking=yes',
      '-i', this.keyPath,
      '-p', String(this.port),
      `${this.user}@${this.host}`,
      command,
    ];
    const { stdout } = await execFileAsync('ssh', args, { timeout: command === 'egress' ? 60_000 : 15_000 });
    try {
      return JSON.parse(stdout) as T;
    } catch {
      if (command === 'egress') throw new EgressDataError('informe de egress no es JSON');
      throw new Error(`respuesta ${command} no es JSON`);
    }
  }
}

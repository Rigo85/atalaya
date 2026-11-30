export type AdapterName = 'docker' | 'pm2' | 'pm2-availability' | 'host' | 'vps' | 'canary' | 'backup' | 'smart' | 'gluetun' | 'qbittorrent' | 'jellyfin' | 'jellyfin-sessions' | 'aonsoku' | 'aonsoku-logs' | 'navidrome' | 'navidrome-logs' | 'katu-postgres';

export interface AdapterHealth {
  connected: boolean;
  checkedAt: string | null;
  lastConnectedAt: string | null;
  lastEventAt: string | null;
  lastError: string | null;
  reconnects: number;
}

export class HealthRegistry {
  private adapters = new Map<AdapterName, AdapterHealth>();

  constructor(names: AdapterName[] = ['docker', 'pm2']) {
    for (const name of names) this.adapters.set(name, emptyHealth());
  }

  register(name: AdapterName): void {
    this.get(name);
  }

  has(name: AdapterName): boolean { return this.adapters.has(name); }

  connected(name: AdapterName, at = new Date().toISOString()): void {
    const health = this.get(name);
    if (health.lastConnectedAt !== null && !health.connected) health.reconnects++;
    health.connected = true;
    health.lastConnectedAt = at;
    health.checkedAt = health.lastConnectedAt;
    health.lastError = null;
  }

  disconnected(name: AdapterName, error: string, at = new Date().toISOString()): void {
    const health = this.get(name);
    health.connected = false;
    health.checkedAt = at;
    health.lastError = error;
  }

  event(name: AdapterName): void {
    this.get(name).lastEventAt = new Date().toISOString();
  }

  snapshot(): Record<AdapterName, AdapterHealth> {
    return Object.fromEntries(
      [...this.adapters].map(([name, health]) => [name, { ...health }]),
    ) as Record<AdapterName, AdapterHealth>;
  }

  degraded(): AdapterName[] {
    return [...this.adapters].filter(([, health]) => !health.connected).map(([name]) => name);
  }

  private get(name: AdapterName): AdapterHealth {
    let health = this.adapters.get(name);
    if (!health) {
      health = emptyHealth();
      this.adapters.set(name, health);
    }
    return health;
  }
}

function emptyHealth(): AdapterHealth {
  return { connected: false, checkedAt:null, lastConnectedAt: null, lastEventAt: null, lastError: null, reconnects: 0 };
}

import type { Dispatcher } from './dispatcher.js';
import type { ActiveIncident, StateStore } from './state.js';
import { incidentRule, transition } from './transitions.js';

export type IncidentSeverity = 'ok' | 'warning' | 'critical';
export type MonitorMode = 'off' | 'dry-run' | 'live';

interface Logger {
  info: (obj: object, msg: string) => void;
  warn: (obj: object, msg: string) => void;
}

export interface IncidentObservation {
  key: string;
  severity: IncidentSeverity;
  message: string;
}

const RETRY_NOTIFICATION_MS = 15 * 60_000;

export class IncidentManager {
  private sampledLegacy = new Map<string, string>();

  private prepareLegacy(incident: ActiveIncident | undefined): boolean {
    if (!incident?.notified || incident.opening || incident.closing) return true;
    if (this.mode !== 'live') return false;
    if (this.sampledLegacy.get(incident.key) !== incident.openedAt) {
      this.state.captureLegacyIncident(incident, this.now().toISOString());
      incident.healthyObservations = 0;
      this.sampledLegacy.set(incident.key, incident.openedAt);
    }
    return true;
  }

  breakHealthyStreak(key: string): void {
    const incident = this.state.getIncident(key);
    if (!incident?.healthyObservations || incident.closing) return;
    if (!this.prepareLegacy(incident)) return;
    incident.healthyObservations = 0;
    this.state.setIncident(incident);
  }

  dockerCoverage(expected: Set<string> | undefined, running: Set<string>): void {
    for (const incident of Object.values(this.state.data.activeIncidents)) {
      if (!incident.key.startsWith('docker.missing.')) continue;
      if (expected && !expected.has(incident.key)) {
        if (incident.opening) this.dispatcher.withdraw(incident.opening.episode_id);
        this.state.withdrawIncident(incident);
      } else if (!running.has(incident.key) && incident.healthyObservations) {
        this.breakHealthyStreak(incident.key);
      }
    }
  }

  private observing = new Map<string, Promise<void>>();
  constructor(
    private state: StateStore,
    private dispatcher: Dispatcher,
    private mode: MonitorMode,
    private log: Logger,
    private now: () => Date = () => new Date(),
  ) {}

  async observe(observation: IncidentObservation): Promise<void> {
    const previous = this.observing.get(observation.key);
    const work = (previous ?? Promise.resolve()).catch(() => {}).then(() => this.apply(observation));
    this.observing.set(observation.key, work);
    try { await work; } finally {
      if (this.observing.get(observation.key) === work) this.observing.delete(observation.key);
    }
  }

  private async apply(observation: IncidentObservation): Promise<void> {
    if (this.mode === 'off') return;
    const existing = this.state.getIncident(observation.key);
    if (!this.prepareLegacy(existing)) return;
    if (observation.severity === 'ok') {
      await this.observeHealthy(observation, existing);
      return;
    }

    const nowIso = this.now().toISOString();
    const escalated = existing?.severity === 'warning' && observation.severity === 'critical';
    const changed = !existing || escalated || existing.message !== observation.message;
    const incident: ActiveIncident = existing && !escalated && !existing.closing
      ? { ...existing, updatedAt: nowIso, message: observation.message, healthyObservations: 0 }
      : {
          key: observation.key,
          severity: observation.severity,
          openedAt: nowIso,
          updatedAt: nowIso,
          message: observation.message,
          notified: false,
          lastNotificationAttemptAt: null,
          healthyObservations: 0,
        };
    if (escalated) incident.severity = 'critical';
    this.state.setIncident(incident);

    if (this.mode === 'dry-run') {
      if (changed) this.log.warn({ ...observation }, 'dry-run: incidente detectado');
      return;
    }
    if (!incident.opening) {
      // Sólo una muestra nueva inicia v2; un flag "notified" heredado no es un recibo.
      incident.opening = transition(incidentRule(incident.key, incident.severity), 'opened', incident.message, this.now());
      incident.notified = false;
      incident.lastNotificationAttemptAt = null;
    }
    if (!shouldNotify(incident, this.now())) return;

    incident.lastNotificationAttemptAt = nowIso;
    this.state.setIncident(incident);
    const attempt = this.dispatcher.emit({
      level: incident.severity,
      tag: `incident.${incident.key}`,
      message: incident.message,
      envelope: incident.opening,
    });
    if (escalated && existing.opening && !existing.closing) {
      const prior = existing.opening;
      await Promise.all([attempt, this.dispatcher.emit({ level: 'recovery', tag: 'incident.escalated',
        envelope: transition(prior.rule_id, 'recovered', 'Aviso anterior cerrado por escalada: ' + observation.message,
          this.now(), prior.episode_id) })]);
    }
    const result = await attempt;
    if (result === 'accepted' || result === 'deduplicated') {
      incident.notified = true;
      this.state.setIncident(incident);
    }
  }

  private async observeHealthy(
    observation: IncidentObservation,
    existing: ActiveIncident | undefined,
  ): Promise<void> {
    if (!existing) return;
    existing.healthyObservations += 1;
    existing.updatedAt = this.now().toISOString();
    this.state.setIncident(existing);
    if (existing.healthyObservations < 2) return;

    if (this.mode !== 'live' || !existing.opening) {
      if (this.mode !== 'live' && existing.opening) return;
      this.state.removeIncident(existing.key);
      this.log.info({}, 'incidente cerrado sin apertura v2');
      return;
    }

    const duration = formatDuration(this.now().getTime() - Date.parse(existing.openedAt));
    if (existing.closing && existing.lastNotificationAttemptAt &&
        +this.now() - Date.parse(existing.lastNotificationAttemptAt) < RETRY_NOTIFICATION_MS) return;
    existing.closing ??= transition(existing.opening.rule_id, 'recovered',
      `RECUPERADO: ${observation.message} tras ${duration}`, this.now(), existing.opening.episode_id);
    existing.lastNotificationAttemptAt = this.now().toISOString();
    this.state.setIncident(existing);
    const result = await this.dispatcher.emit({
      level: 'recovery',
      tag: `recovery.${existing.key}`,
      message: `RECUPERADO: ${observation.message} tras ${duration}`,
      envelope: existing.closing,
    });
    if (result === 'accepted' || result === 'deduplicated') this.state.removeIncident(existing.key);
  }
}

function shouldNotify(incident: ActiveIncident, now: Date): boolean {
  if (incident.notified) return false;
  if (!incident.lastNotificationAttemptAt) return true;
  return now.getTime() - Date.parse(incident.lastNotificationAttemptAt) >= RETRY_NOTIFICATION_MS;
}

function formatDuration(ms: number): string {
  const minutes = Math.max(1, Math.round(ms / 60_000));
  if (minutes < 60) return `${minutes}m`;
  const hours = Math.floor(minutes / 60);
  const rest = minutes % 60;
  return rest ? `${hours}h${rest}m` : `${hours}h`;
}

import { randomUUID } from 'node:crypto';

export type Severity = 'activity' | 'warning' | 'critical';
export interface Transition {
  rule_id: string;
  episode_id: string;
  transition: 'activity' | 'opened' | 'recovered';
  sequence: 1 | 2;
  occurred_at: string;
  valid_until: string;
  message: string;
}

export function transition(rule: string, kind: Transition['transition'], message: string,
  now = new Date(), episode: string = randomUUID()): Transition {
  return {
    rule_id: rule, episode_id: episode, transition: kind, sequence: kind === 'recovered' ? 2 : 1,
    occurred_at: now.toISOString(), valid_until: new Date(+now + 3_600_000).toISOString(), message,
  };
}

// La parte variable (pista, usuario, montaje, disco, dominio) no identifica una regla.
export function incidentRule(key: string, severity: Exclude<Severity, 'activity'>): string {
  const [source, metric, ...rest] = key.split('.');
  let family: string;
  if (source === 'local' || source === 'vps') family = 'host.' + metric;
  else if (source === 'qbit' && metric === 'error') family = 'qbit.error';
  else if ((source === 'docker' || source === 'pm2') && metric === 'missing') family = source + '.missing';
  else if (source === 'smart' && rest.length) family = 'smart.' + rest.at(-1);
  else if (source === 'certificate' || source === 'certificate-probe' || source === 'canary' ||
           source === 'zfs' || source === 'edge') family = source;
  else family = key;
  return family + '.' + severity;
}

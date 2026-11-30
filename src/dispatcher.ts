import type { GatewayClient } from './gateway.js';
import type { StateStore } from './state.js';
import { transition, type Transition } from './transitions.js';
import { groupFamily, type Member } from './bursts.js';

export type Level = 'critical' | 'warning' | 'recovery' | 'event' | 'info';

export interface AtalayaEvent {
  level: Level;
  /** contador corto para el digest, ej. 'docker.stop' */
  tag: string;
  count?: number;
  /** texto del SMS (excepto info); ASCII para no gastar en UCS-2 */
  message?: string;
  dedupKey?: string;
  envelope?: Transition;
  member?: Member;
}

interface Logger {
  info: (obj: object, msg: string) => void;
}

/** El Gateway autoriza reglas y destinos; Atalaya no elige canales. */
export class Dispatcher {
  withdraw(episode: string): void { this.gateway.withdraw(episode); }
  private gateway: GatewayClient;
  private state: StateStore;
  private log: Logger;

  constructor(gateway: GatewayClient, state: StateStore, log: Logger) {
    this.gateway = gateway;
    this.state = state;
    this.log = log;
  }

  async emit(event: AtalayaEvent): Promise<'accepted' | 'deduplicated' | 'rejected' | 'recorded'> {
    this.log.info({ level: event.level, rule: event.envelope?.rule_id ?? event.tag }, 'evento');
    if (event.level === 'info') {
      this.state.incrInfoBy(event.tag,event.count ?? 1);
      return 'recorded';
    }
    const family=!event.envelope && groupFamily(event.tag,event.level);
    if(family && event.member){
      if(!this.gateway.recordBurst(family,event.member)) return 'deduplicated';
      if(event.level==='event')this.state.incrInfo(event.tag);
      else this.state.incrAlert('warning');
      return 'recorded';
    }
    if (event.level === 'event') this.state.incrInfo(event.tag);
    else this.state.incrAlert(event.level);
    if (event.level === 'recovery' && !event.envelope) throw new Error('recuperación sin episodio');
    const activity = event.level === 'event';
    const result = await this.gateway.send(event.envelope ?? transition(
      event.tag + '.' + (activity ? 'activity' : event.level), activity ? 'activity' : 'opened',
      event.message ?? event.tag,
    ), event.envelope ? undefined : event.dedupKey);
    this.state.recordGateway(result.outcome);
    return result.outcome;
  }
}

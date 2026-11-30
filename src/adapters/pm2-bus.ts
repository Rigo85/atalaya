import { createRequire } from 'node:module';
import type { Dispatcher } from '../dispatcher.js';
import type { HealthRegistry } from '../health.js';
import type { EndState } from '../bursts.js';
import type { ProcessSnapshot } from './pm2-availability.js';

const require = createRequire(import.meta.url);

export interface Pm2EventPacket {
  event?: string;
  at?: number;
  process?: { name?: string; status?: string; pm_id?:number; namespace?:string };
}

interface Logger {
  info: (obj: object, msg: string) => void;
  warn: (obj: object, msg: string) => void;
}

export interface Pm2WatcherConfig {
  stormCount: number;
  stormWindowMs: number;
  selfName: string;
  expectedWarning?: ReadonlySet<string>;
}

interface EventSource {
  on(event: string, listener: (...args: unknown[]) => void): void;
  off?(event: string, listener: (...args: unknown[]) => void): void;
  removeListener?(event: string, listener: (...args: unknown[]) => void): void;
}

export interface Pm2Like {
  connect(cb: (err?: Error) => void): void;
  launchBus(cb: (err: Error | undefined, bus: EventSource, socket?: EventSource) => void): void;
  disconnect?(): void;
  list?(cb:(err:Error|null, list:{name?:string;pm2_env?:{status?:string;namespace?:string}}[])=>void):void;
}

const RECONNECT_MS = 15_000;

export class Pm2Watcher {
  private restarts = new Map<string, number[]>();
  private stormNotified = new Set<string>();
  private gatewayPackets = new Map<string, number>();
  private running = false;
  private connected = false;
  private connectionEpoch = 0;
  private reconnectTimer?: NodeJS.Timeout;
  private bus?: EventSource;
  private socket?: EventSource;
  private pm2?: Pm2Like;

  private readonly processListener = (packet: unknown): void => {
    this.health?.event('pm2');
    void this.handleEvent(packet as Pm2EventPacket).catch(()=>this.log.warn({},'evento PM2 no procesado'));
  };
  private readonly connectListener = (): void => {
    this.connected = true;
    this.connectionEpoch++;
    this.health?.connected('pm2');
    this.log.info({}, 'pm2 bus conectado');
  };
  private readonly reconnectListener = (): void => {
    this.connected = false;
    this.connectionEpoch++;
    this.health?.disconnected('pm2', 'reconectando socket PM2');
  };
  private readonly closeListener = (): void => {
    this.connected = false;
    this.connectionEpoch++;
    this.health?.disconnected('pm2', 'socket PM2 cerrado');
  };

  constructor(
    private dispatcher: Dispatcher,
    private cfg: Pm2WatcherConfig,
    private log: Logger,
    private now: () => number = Date.now,
    private health?: HealthRegistry,
    private pm2Factory: () => Pm2Like = () => require('pm2') as Pm2Like,
  ) {}

  start(): void {
    if (this.running) return;
    this.running = true;
    this.connect();
  }

  stop(): void {
    this.running = false;
    this.connected = false;
    this.connectionEpoch++;
    this.health?.disconnected('pm2', 'watcher detenido');
    clearTimeout(this.reconnectTimer);
    this.reconnectTimer = undefined;
    remove(this.bus, 'process:event', this.processListener);
    remove(this.socket, 'connect', this.connectListener);
    remove(this.socket, 'reconnect attempt', this.reconnectListener);
    remove(this.socket, 'close', this.closeListener);
    this.bus = undefined;
    this.socket = undefined;
    this.pm2?.disconnect?.();
    this.pm2 = undefined;
  }

  private connect(): void {
    if (!this.running) return;
    const pm2 = this.pm2Factory();
    this.pm2 = pm2;
    pm2.connect((err) => {
      if (!this.running || this.pm2 !== pm2) return;
      if (err) {
        this.health?.disconnected('pm2', String(err));
        this.scheduleReconnect(`pm2 connect falló: ${String(err)}`);
        return;
      }
      pm2.launchBus((busErr, bus, socket) => {
        if (!this.running || this.pm2 !== pm2) return;
        if (busErr) {
          this.health?.disconnected('pm2', String(busErr));
          this.scheduleReconnect(`pm2 launchBus falló: ${String(busErr)}`);
          return;
        }
        this.bus = bus;
        this.socket = socket;
        this.connected = true;
        this.connectionEpoch++;
        bus.on('process:event', this.processListener);
        socket?.on('connect', this.connectListener);
        socket?.on('reconnect attempt', this.reconnectListener);
        socket?.on('close', this.closeListener);
        this.health?.connected('pm2');
        this.log.info({}, 'pm2 bus conectado');
      });
    });
  }

  private scheduleReconnect(reason: string): void {
    if (!this.running || this.reconnectTimer) return;
    this.log.warn({ reason }, `PM2 no disponible; reintento en ${RECONNECT_MS / 1000}s`);
    this.pm2?.disconnect?.();
    this.reconnectTimer = setTimeout(() => {
      this.reconnectTimer = undefined;
      this.connect();
    }, RECONNECT_MS);
  }

  async currentStates():Promise<Map<string,EndState>> {
    return new Map((await this.readSnapshot(false))?.states);
  }

  async verifiedSnapshot():Promise<ProcessSnapshot|undefined> {
    return this.readSnapshot(true);
  }

  private async readSnapshot(requireComplete:boolean):Promise<ProcessSnapshot|undefined> {
    const client=this.pm2;
    const epoch=this.connectionEpoch;
    if (!this.running || !this.connected || !client?.list) return;
    const rows=await new Promise<{name?:string;pm2_env?:{status?:string;namespace?:string}}[]>((ok,fail)=>{
      const timer=setTimeout(()=>fail(Error('timeout de listado')),2000);
      client.list!((e,items)=>{clearTimeout(timer);if(e)fail(e);else ok(items);});
    });
    if (!this.connected || epoch!==this.connectionEpoch || !Array.isArray(rows)) return;
    const groups=new Map<string,Set<EndState>>();
    for(const row of rows){
      if(typeof row?.name!=='string' || !row.name) {
        if(requireComplete) return;
        continue;
      }
      if(requireComplete && (typeof row.pm2_env?.namespace!=='string' || !row.pm2_env.namespace)) return;
      const key=JSON.stringify([row.pm2_env?.namespace??'default',row.name]), status=row.pm2_env?.status;
      const states=groups.get(key)??new Set();
      states.add(status==='online'?'running':status==='errored'||status==='stopped'?'down':'unknown');
      groups.set(key,states);
    }
    return {epoch, states:new Map([...groups].map(([k,v])=>[k,v.has('unknown')?'unknown':v.size>1?'partial':v.has('running')?'running':'down']))};
  }

  async handleEvent(packet: Pm2EventPacket): Promise<void> {
    const name = packet.process?.name;
    const event = packet.event ?? '';
    if (!name || name === this.cfg.selfName) return;
    const ns=packet.process?.namespace??'default', resource=JSON.stringify([ns,name]);
    const warningOnly=this.cfg.expectedWarning?.has(resource);

    if (event === 'restart overlimit' || packet.process?.status === 'errored') {
      if(warningOnly) {
        await this.dispatcher.emit({level:'info',tag:'pm2.error-observed'});
        return;
      }
      await this.dispatcher.emit({
        level: 'critical', tag: 'pm2.errored',
        message: `PM2: ${name} en estado errored (pm2 se rindio)`, dedupKey: `pm2:errored:${name}`,
      });
      return;
    }

    if (event === 'restart' || event === 'reload' || event === 'graceful reload') {
      const eventId=Number.isSafeInteger(packet.at) && Number.isSafeInteger(packet.process?.pm_id)
        ? JSON.stringify([packet.at,packet.process?.pm_id,event]) : undefined;
      const ordinary=()=>this.dispatcher.emit({
        level:'event', tag:'pm2.restart', member:{resource,label:ns==='default'?name:ns+'/'+name,eventId}
      });
      // El replay de un paquete no es un reinicio nuevo, ni otro voto para la tormenta.
      if(name!=='notification-gateway' && await ordinary()==='deduplicated') return;
      // Ya queda una señal en el lote Telegram. La caída se confirma por listado, no por este paquete.
      if(warningOnly) return;
      const instance=JSON.stringify([resource,packet.process?.pm_id??null]);
      const times = this.restarts.get(instance) ?? [];
      const cutoff = this.now() - this.cfg.stormWindowMs;
      if(name==='notification-gateway' && eventId) {
        const key=JSON.stringify([ns,eventId]);
        for(const [k,t] of this.gatewayPackets)if(t<=cutoff)this.gatewayPackets.delete(k);
        if(this.gatewayPackets.has(key))return;
        this.gatewayPackets.set(key,this.now());
      }
      const recent = [...times.filter((time) => time > cutoff), this.now()];
      this.restarts.set(instance, recent);
      if (recent.length >= this.cfg.stormCount) {
        if (!this.stormNotified.has(instance)) {
          this.stormNotified.add(instance);
          setTimeout(() => this.stormNotified.delete(instance), this.cfg.stormWindowMs).unref();
          await this.dispatcher.emit({
            level: 'critical', tag: 'pm2.storm',
            message: `PM2: ${name} en bucle de reinicios (${recent.length} en ${this.cfg.stormWindowMs / 60000} min)`,
            dedupKey: `pm2:storm:${resource}`,
          });
        }
        return;
      }
      if(name!=='notification-gateway')return;
      await this.dispatcher.emit({
        level: 'critical',
        tag: 'pm2.gateway-restart',
        message: `PM2: ${name} se reinicio`,
        dedupKey: `pm2:restart:${name}`,
      });
      return;
    }

    if (event === 'stop' || event === 'delete') {
      await this.dispatcher.emit({ level: 'info', tag: 'pm2.stop' });
    }
  }
}

function remove(source: EventSource | undefined, event: string, listener: (...args: unknown[]) => void): void {
  source?.off?.(event, listener);
  if (!source?.off) source?.removeListener?.(event, listener);
}

import pino from 'pino';
import { config } from './config.js';
import { StateStore } from './state.js';
import { GatewayClient } from './gateway.js';
import { TransitionJournal } from './transition-journal.js';
import { Dispatcher } from './dispatcher.js';
import { DigestScheduler } from './digest.js';
import { DockerWatcher } from './adapters/docker-events.js';
import { DockerCatalog } from './docker-catalog.js';
import { listenCatalog } from './catalog-control.js';
import { Pm2Watcher } from './adapters/pm2-bus.js';
import { Pm2Availability, warningProcesses } from './adapters/pm2-availability.js';
import { HealthRegistry } from './health.js';
import { MonitorPublisher, projectMonitor } from './monitor-projection.js';
import { IncidentManager } from './incidents.js';
import { HostMonitor, LocalHostCollector, type HostSnapshot } from './adapters/host-monitor.js';
import { EgressDataError, RemoteVpsClient } from './adapters/remote-vps.js';
import { CanaryMonitor } from './adapters/canary.js';
import { BackupMonitor } from './adapters/backup-monitor.js';
import { SmartMonitor } from './adapters/smart-monitor.js';
import { GluetunMonitor } from './adapters/gluetun-monitor.js';
import { QbittorrentMonitor } from './adapters/qbittorrent-monitor.js';
import { configuredJellyfin, JellyfinMonitor, mmdbLocator } from './adapters/jellyfin-monitor.js';
import { StaticWebMonitor } from './adapters/static-web-monitor.js';
import { ContainerLogMonitor, aonsokuLogError, navidromeLogError } from './adapters/container-log-monitor.js';
import { NavidromeMonitor } from './adapters/navidrome-monitor.js';
import { KatuPgMonitor, probeKatu } from './adapters/katu-postgres.js';

const log = pino({ level: config.logLevel });

const state = new StateStore(config.statePath);
const gateway = new GatewayClient(
  { url: config.gatewayUrl, apiKey: config.apiKey,burstWindows:config.burstWindows },
  log, fetch, undefined, new TransitionJournal(config.statePath + '.v2.sqlite'),
);
const dispatcher = new Dispatcher(gateway, state, log);
const health = new HealthRegistry();
const incidents = new IncidentManager(state, dispatcher, config.hostMonitorMode, log);

const monitors: Array<{ start: () => void; stop: () => void }> = [];
if (config.katuPgEnabled && config.hostMonitorMode !== 'off') {
  monitors.push(new KatuPgMonitor(signal => probeKatu(config.katuPg, signal), config.hostMonitorMode,
    incidents, state, health, log));
}
const mounts = [...new Set([...config.systemMounts, ...config.mediaMounts])];
if (config.hostMonitorMode !== 'off' && mounts.length) {
  const collector = new LocalHostCollector(mounts);
  monitors.push(new HostMonitor(
    'local', 'host', () => collector.collect(), new Set(config.systemMounts), new Set(config.mediaMounts),
    config.thresholds, config.hostCheckMs, incidents, state, health, log,
  ));
}

let remoteVps: RemoteVpsClient | undefined;
let vpsSample: {at: number; value: HostSnapshot} | undefined;
if (config.hostMonitorMode !== 'off' && config.vpsHost && config.vpsKeyPath) {
  remoteVps = new RemoteVpsClient(config.vpsHost, config.vpsUser, config.vpsPort, config.vpsKeyPath);
  const collect = remoteVps.collector();
  monitors.push(new HostMonitor(
    'vps', 'vps', async () => {
      const value = await collect();
      vpsSample = {at: Date.now(), value};
      return value;
    }, new Set(['/']), new Set(), config.thresholds,
    config.vpsCheckMs, incidents, state, health, log,
  ));
}

if (config.hostMonitorMode !== 'off' && (config.edgeCanaryUrl || config.canaryTargets.length)) {
  monitors.push(new CanaryMonitor({
    edge: config.edgeCanaryUrl ? {
      name: 'public-gateway', url: config.edgeCanaryUrl, expectedStatus: config.edgeCanaryExpectedStatus,
    } : undefined,
    targets: config.canaryTargets,
    edgeIntervalMs: config.edgeCanaryCheckMs,
    targetIntervalMs: config.canaryCheckMs,
    certificateIntervalMs: config.certificateCheckMs,
    certificateWarningDays: config.thresholds.certificateWarningDays,
    certificateCriticalDays: config.thresholds.certificateCriticalDays,
  }, incidents, health, log));
}

if (config.hostMonitorMode !== 'off' && config.libretorioBackupDir) {
  monitors.push(new BackupMonitor(
    config.libretorioBackupDir, config.backupCheckMs, incidents, health, log,
  ));
}

if (config.hostMonitorMode !== 'off' && config.smartSnapshotCommand) {
  monitors.push(new SmartMonitor(
    config.smartSnapshotCommand, config.smartCheckMs, incidents, state, health, log,
  ));
}

if (config.hostMonitorMode !== 'off' && config.gluetunControlApiKey) {
  monitors.push(new GluetunMonitor({
    dockerSocket: config.dockerSock,
    container: config.gluetunContainer,
    controlPort: config.gluetunControlPort,
    apiKey: config.gluetunControlApiKey,
    intervalMs: config.gluetunCheckMs,
  }, incidents, state, health, log));
}

if (config.hostMonitorMode !== 'off' && config.qbittorrentUrl
  && config.qbittorrentUsername && config.qbittorrentPassword) {
  monitors.push(new QbittorrentMonitor({
    url: config.qbittorrentUrl,
    username: config.qbittorrentUsername,
    password: config.qbittorrentPassword,
    intervalMs: config.qbittorrentCheckMs,
  }, dispatcher, incidents, state, health, log, fetch, config.hostMonitorMode));
}

const jellyfin = configuredJellyfin(config);
if (jellyfin) {
  monitors.push(new JellyfinMonitor(jellyfin, config.hostMonitorMode, dispatcher, incidents, state, health, log, fetch,
  mmdbLocator(config.geoIpLookupCommand, config.geoIpDatabase)));
}

if (config.hostMonitorMode !== 'off' && config.aonsokuUrl) {
  monitors.push(new StaticWebMonitor({
    name: 'aonsoku', url: config.aonsokuUrl, requiredPaths: ['/', '/env-config.js'], intervalMs: config.aonsokuCheckMs,
  }, incidents, health, log));
  monitors.push(new ContainerLogMonitor({
    container: config.aonsokuContainer, adapter: 'aonsoku-logs', stateKey: 'aonsoku.logs.cursor',
    tag: 'aonsoku', incidentKey: 'aonsoku.logs', serviceLabel: 'AONSOKU', intervalMs: config.serviceLogCheckMs,
    errorThreshold: 3, matchesError: aonsokuLogError,
  }, incidents, state, health, log));
}

if (config.hostMonitorMode !== 'off' && config.navidromeUrl) {
  const navidromeClientRecords = config.navidromeClientLocationEnabled && remoteVps
    ? () => remoteVps.navidromeClients()
    : undefined;
  monitors.push(new NavidromeMonitor({
    url: config.navidromeUrl, username: config.navidromeUsername, password: config.navidromePassword,
    metricsUrl: config.navidromeMetricsUrl, metricsPassword: config.navidromeMetricsPassword,
    intervalMs: config.navidromeCheckMs,
  }, config.hostMonitorMode, dispatcher, incidents, state, health, log, fetch,
  navidromeClientRecords, mmdbLocator(config.geoIpLookupCommand, config.geoIpDatabase)));
  monitors.push(new ContainerLogMonitor({
    container: config.navidromeContainer, adapter: 'navidrome-logs', stateKey: 'navidrome.logs.cursor',
    tag: 'navidrome', incidentKey: 'navidrome.logs', serviceLabel: 'NAVIDROME', intervalMs: config.serviceLogCheckMs,
    errorThreshold: 3, matchesError: navidromeLogError,
  }, incidents, state, health, log));
}

const digest = new DigestScheduler(
  gateway,
  state,
  config.digestHour,
  log,
  undefined,
  health,
  async () => {
    if (!remoteVps) return {};
    const hostSample = () => vpsSample && health.snapshot().vps?.connected && Date.now() >= vpsSample.at &&
      Date.now() - vpsSample.at < 2 * config.vpsCheckMs ? vpsSample.value : null;
    let egress;
    try {
      egress = await remoteVps.egress();
    } catch (err) {
      await incidents.observe({
        key: 'vps.egress', severity: 'warning', message: err instanceof EgressDataError
          ? 'OCI egress: informe recibido con datos invalidos' : 'OCI egress: no se pudo consultar el informe',
      });
      return { vps: hostSample(), egressUnavailable: true };
    }
    await incidents.observe({ key: 'vps.egress', severity: 'ok', message: 'OCI egress disponible' });
    return { vps: hostSample(), egress };
  },
);
const catalog = new DockerCatalog(config.statePath + '.v2.sqlite');
catalog.importLegacyFile(config.statePath);
// Failure of the optional editor must not stop monitoring or substitute a second writer.
let editor:Awaited<ReturnType<typeof listenCatalog>>|undefined;
if(process.env.CATALOG_CONTROL_SOCKET) {
  try{editor=await listenCatalog(process.env.CATALOG_CONTROL_SOCKET,catalog);}
  catch{log.warn({},'editor del catálogo no disponible; continúa la observación');}
}
const docker = new DockerWatcher(
  dispatcher,
  catalog,
  new IncidentManager(state, dispatcher, 'live', log),
  { sockPath: config.dockerSock, downGraceMs: config.downGraceMs, ignore: config.dockerIgnore },
  log,
  health,
);
const expectedWarning = warningProcesses(config.pm2ExpectedWarning,'atalaya');
const pm2Watcher = new Pm2Watcher(
  dispatcher,
  { stormCount: config.stormCount, stormWindowMs: config.stormWindowMs, selfName: 'atalaya', expectedWarning },
  log,
  Date.now,
  health,
);

const project=process.env.PANEL_PROJECTION_ENABLED==='true';
const availability=new Pm2Availability(expectedWarning, () => pm2Watcher.verifiedSnapshot(),
  new IncidentManager(state,dispatcher,'live',log), health, log, Date.now, project);
if(expectedWarning.size || project) monitors.push(availability);
if(project) monitors.push(new MonitorPublisher(process.env.PANEL_GATEWAY_URL??'http://127.0.0.1:8090',config.apiKey,
  ()=>projectMonitor(state,catalog,health,availability.projection(),expectedWarning,{
    docker:30000,'pm2-availability':30000,host:config.hostCheckMs,vps:config.vpsCheckMs,smart:config.smartCheckMs,
    backup:config.backupCheckMs,gluetun:config.gluetunCheckMs,qbittorrent:config.qbittorrentCheckMs,
    jellyfin:config.jellyfinCheckMs,'jellyfin-sessions':config.jellyfinCheckMs,'katu-postgres':60000,
    aonsoku:config.aonsokuCheckMs,'aonsoku-logs':config.serviceLogCheckMs,
    navidrome:config.navidromeCheckMs,'navidrome-logs':config.serviceLogCheckMs,
  },config.hostMonitorMode), log));

gateway.start(family=>family==='pm2.restart'?pm2Watcher.currentStates():docker.currentStates(),
  outcome=>state.recordGateway(outcome));
digest.start();
pm2Watcher.start();
docker.start().catch((err) => {
  log.error({ err: String(err) }, 'no se pudo iniciar el watcher de docker');
});
for (const monitor of monitors) monitor.start();

void dispatcher.emit({ level: 'info', tag: 'atalaya.start' });
log.info(
  { digestHour: config.digestHour, protocol: 'v2' },
  'atalaya observando',
);

let shuttingDown = false;
const shutdown = async (signal: string): Promise<void> => {
  if (shuttingDown) return;
  shuttingDown = true;
  if(editor){editor.close();editor.closeAllConnections();}
  log.info({ signal }, 'apagando');
  digest.stop();
  docker.stop();
  pm2Watcher.stop();
  for (const monitor of monitors) monitor.stop();
  gateway.stop();
  process.exit(0);
};
process.on('SIGINT', () => void shutdown('SIGINT'));
process.on('SIGTERM', () => void shutdown('SIGTERM'));

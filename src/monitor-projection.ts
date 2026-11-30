import { createHash } from 'node:crypto';
import type { StateStore } from './state.js';
import type { HealthRegistry, AdapterName } from './health.js';
import type { DockerCatalog } from './docker-catalog.js';
import type { Pm2Availability } from './adapters/pm2-availability.js';
import { COVERAGE_KEY,readCoverage } from './adapters/jellyfin-coverage.js';
import { incidentRule } from './transitions.js';

interface Item {source:string;id:string;kind:string;state:string;at:number|null;periodMs:number;reason:string|null;http:number|null;muteUntil:number|null;validAt:number|null}
const hash=(s:string)=>createHash('sha256').update(s).digest('hex');
const safe=/^[A-Za-z0-9_.:/-]{1,272}$/;
export function projectMonitor(state:StateStore, catalog:DockerCatalog, health:HealthRegistry,
  pm:ReturnType<Pm2Availability['projection']>, expected:ReadonlySet<string>,
  periods:Partial<Record<AdapterName,number>>, probeMode:'off'|'dry-run'|'live', now=Date.now()) {
  const services:Item[]=[],subjects=new Map<string,string>();
  function add(source:string,id:string,kind:string,status:string,at:number|null,periodMs:number,reason:string|null=null,http:number|null=null,muteUntil:number|null=null,validAt:number|null=null){
    services.push({source,id,kind,state:at===null?'unknown':status,at,periodMs,reason,http,muteUntil,validAt});
  }
  const c=catalog.coverage(), dockerAt=Number(c.sampled_at)||null;
  for(const r of catalog.list()){
    const gap=!!c.unavailable,prefixes=catalog.ambiguousAtLastSample();
    const ambiguous=prefixes?[...prefixes].some(p=>r.id.startsWith(p)):Number(c.unidentified)>0;
    add('docker',r.id,r.kind,gap||ambiguous?'unknown':r.running===0?'down':r.running<r.instances?'partial':'running',
      dockerAt,30000,gap?'gap':ambiguous?'identity':null,null,r.mute_until);
    subjects.set('docker.missing.'+hash(r.id+':'+r.epoch),r.id);
  }
  for(const key of new Set([...expected,...(pm?.states.keys()??[])])){
    const [ns,name]=JSON.parse(key) as [string,string];
    const id=[ns,name].every(s=>/^[A-Za-z0-9_.-]{1,128}$/.test(s))?ns+'/'+name:'unidentified/'+hash(key).slice(0,16);
    add('pm2',id,expected.has(key)?'expected':'observed',pm?.available?(pm.states.get(key)??'down'):'unknown',
      pm?.at??null,30000,pm?.available?null:'gap');
    subjects.set('pm2.missing.'+hash(key),id);
  }
  const jf=readCoverage(state.getServiceBaseline(COVERAGE_KEY));
  for(const [name,h] of Object.entries(health.snapshot())){
    const period=periods[name as AdapterName];
    if(!period) continue; // Event-only adapters have no periodic validation.
    const at=h.checkedAt?Date.parse(h.checkedAt):null;
    if((name==='jellyfin' || name==='jellyfin-sessions') && jf && at!==null){
      const probe=name==='jellyfin'?jf.publicApi:jf.sessions;
      if(h.connected===(probe.kind==='ok') && jf.checkedAt===h.checkedAt){
        add('probe',name,'monitor',h.connected?'readable':'unavailable',Date.parse(jf.checkedAt),period,
          probe.kind==='ok'?null:probe.kind,probe.status??null,null,probe.lastValidAt?Date.parse(probe.lastValidAt):null); continue;
      }
    }
    add('probe',name,'monitor',h.connected?'readable':'unavailable',at,period,at===null?'not_sampled':h.connected?null:'gap',null,null,h.lastConnectedAt?Date.parse(h.lastConnectedAt):null);
  }
  const incidents=Object.values(state.data.activeIncidents).map(i=>{
    const rule=i.opening?.rule_id??incidentRule(i.key,i.severity);
    return {ref:hash(i.key+'\n'+i.openedAt),rule:/^[a-z0-9][a-z0-9_.:-]{0,95}$/.test(rule)?rule:'monitor.'+i.severity,
      episode:i.opening?.episode_id??null,subject:subjects.get(i.key)??(safe.test(i.key) && /^(local|vps)\./.test(i.key)?i.key:null),
      severity:i.severity,openedAt:Date.parse(i.openedAt),updatedAt:Date.parse(i.updatedAt)};
  });
  return {version:1,capturedAt:now,probeMode,services,incidents};
}

export class MonitorPublisher {
  private timer?:NodeJS.Timeout;
  private active?:AbortController;
  private url:URL;
  constructor(base:string,private token:string,private snapshot:()=>ReturnType<typeof projectMonitor>,
    private log:{warn:(obj:object,msg:string)=>void},private request:typeof fetch=fetch){
    this.url=new URL('/api/v2/monitor/snapshot',base);
    if(!['http:','https:'].includes(this.url.protocol) || !['127.0.0.1','[::1]','localhost'].includes(this.url.hostname)
      || this.url.username || this.url.password) throw Error('PANEL_GATEWAY_URL debe ser local');
  }
  start(){ if(!this.timer){this.timer=setInterval(()=>void this.tick(),30000);void this.tick();} }
  stop(){clearInterval(this.timer);this.timer=undefined;this.active?.abort();}
  async tick(){
    if(this.active) return;
    const ctrl=this.active=new AbortController();
    try{
      const body=this.snapshot();
      if(body.services.length>512 || body.incidents.length>512) throw Error('projection too large');
      const res=await this.request(this.url,{method:'PUT',headers:{authorization:'Bearer '+this.token,'content-type':'application/json'},
        body:JSON.stringify(body),signal:AbortSignal.any([ctrl.signal,AbortSignal.timeout(5000)]),redirect:'error'});
      void res.body?.cancel().catch(()=>{});
      if(res.status!==204)this.log.warn({status:res.status},'publicación del panel rechazada');
    }catch{if(!ctrl.signal.aborted)this.log.warn({},'panel sin publicar; se intentará con una muestra nueva');}
    finally{this.active=undefined;}
  }
}

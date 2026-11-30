import { expect,it,vi } from 'vitest';
import { projectMonitor, MonitorPublisher } from '../src/monitor-projection.js';
import { HealthRegistry } from '../src/health.js';
import { DockerCatalog } from '../src/docker-catalog.js';
import { COVERAGE_KEY } from '../src/adapters/jellyfin-coverage.js';
import { tempState,silentLog } from './helpers.js';

it('conserva fechas reales, estados parciales, políticas y 401; no publica cuerpos privados',()=>{
  const state=tempState(),cat=new DockerCatalog(),health=new HealthRegistry([]),at=Date.now()-120000,date=new Date(at).toISOString();
  try{
    cat.set('container:app','expected','warning',0);
    cat.sample([{Id:'x',Names:['/app'],State:'running'},{Id:'y',Names:['/other'],State:'exited'}],[],at);
    health.connected('jellyfin',date);health.disconnected('jellyfin-sessions','private-error',date);
    state.setServiceBaseline(COVERAGE_KEY,JSON.stringify({checkedAt:date,intervalMs:30000,
      publicApi:{kind:'ok',lastValidAt:date},sessions:{kind:'http',status:401,lastValidAt:new Date(at-60000).toISOString()}}));
    state.setIncident({key:'jellyfin.access',severity:'warning',openedAt:date,updatedAt:date,message:'private-title',
      notified:true,lastNotificationAttemptAt:null,healthyObservations:0});
    const pm={available:true,at,states:new Map([['["default","index"]','partial' as const]])};
    const make=()=>projectMonitor(state,cat,health,pm,new Set(['["default","index"]']),{jellyfin:30000,'jellyfin-sessions':30000},'live');
    const s=make();expect(s.services).toEqual(expect.arrayContaining([
      expect.objectContaining({id:'jellyfin',state:'readable',at}),expect.objectContaining({id:'jellyfin-sessions',state:'unavailable',reason:'http',http:401,at,validAt:at-60000}),
      expect.objectContaining({id:'container:app',kind:'expected',state:'running',at}),
      expect.objectContaining({id:'container:other',kind:'candidate',state:'down'}),
      expect.objectContaining({id:'default/index',state:'partial',kind:'expected'}),
    ]));
    expect(s.incidents[0]).toMatchObject({episode:null,rule:'jellyfin.access.warning'});
    expect(JSON.stringify(s)).not.toContain('private-');
    cat.sample([{Id:'anon',Names:[],State:'running'},{Id:'v',Names:['/demo'],State:'running',
      Labels:{'com.docker.compose.project':'demo','com.docker.compose.service':'media'}}],[],at);
    expect(make().services.find(r=>r.id==='container:app')?.state).toBe('unknown');
    expect(make().services.find(r=>r.id==='compose:demo/media')?.state).toBe('running');
    cat.gap();pm.available=false;expect(make().services.filter(r=>r.source!=='probe').every(r=>r.state==='unknown')).toBe(true);
  }finally{cat.close();}
});
it('solo envía la última muestra a loopback, sin seguir redirecciones ni reintentar el cuerpo anterior',async()=>{
  const cat=new DockerCatalog();try{
    const state=tempState(),snapshot=vi.fn(()=>projectMonitor(state,cat,new HealthRegistry([]),undefined,new Set(),{},'off'));
    let complete!:(r:Response)=>void;const fetcher=vi.fn<typeof fetch>().mockImplementationOnce(()=>new Promise(r=>complete=r)).mockResolvedValue(new Response(null,{status:204}));
    expect(()=>new MonitorPublisher('http://example.org','private',snapshot,silentLog,fetcher)).toThrow();
    const pub=new MonitorPublisher('http://127.0.0.1','private',snapshot,silentLog,fetcher);
    const first=pub.tick();await pub.tick();expect(fetcher).toHaveBeenCalledTimes(1);
    complete(new Response(null,{status:503}));await first;await pub.tick();
    expect(snapshot).toHaveBeenCalledTimes(2);
    expect(fetcher.mock.calls[0]?.[1]).toMatchObject({method:'PUT',redirect:'error'});
  }finally{cat.close();}
});

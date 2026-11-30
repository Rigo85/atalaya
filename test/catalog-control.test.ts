import { randomUUID } from 'node:crypto';
import { mkdtempSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { createRequire } from 'node:module';
import { expect,it } from 'vitest';
import { DockerCatalog } from '../src/docker-catalog.js';
const { DatabaseSync }=createRequire(import.meta.url)('node:sqlite') as typeof import('node:sqlite');

const sample=[{Id:'0123456789abcdef',Names:['/fixture'],Labels:{},State:'running'}];
const input=()=>({id:'container:fixture',actor:'tester',revision:0,kind:'expected' as const,requestId:randomUUID()});
it('recibo durable, actor, concurrencia con CLI y 4→5 sin reinterpretar historial previo',()=>{
  const file=join(mkdtempSync(join(tmpdir(),'catalog-control-')),'state.sqlite'),first=new DockerCatalog(file);
  first.set('container:legacy','expected','warning',0);first.close();
  const old=new DatabaseSync(file);old.exec('DROP TABLE docker_panel_changes; PRAGMA user_version=4');old.close();
  const c=new DockerCatalog(file),cli=new DockerCatalog(file);
  try{
    expect(c.panelView('container:legacy').history[0]).toMatchObject({actor:null,requestId:null,revision:1});
    c.sample(sample,[],Date.now());const cmd=input(),receipt=c.panelChange(cmd);
    expect(receipt).toMatchObject({actor:'tester',priorKind:'candidate',revision:1});
    cli.set(cmd.id,'retired','warning',1);
    expect(c.panelChange(cmd)).toEqual(receipt);
    expect(()=>c.panelChange({...cmd,actor:'other'})).toThrow('request_conflict');
    expect(()=>c.panelChange({...cmd,requestId:randomUUID()})).toThrow('revision_conflict');
    const reopened=new DockerCatalog(file);
    expect(reopened.panelChange(cmd)).toEqual(receipt);
    expect(reopened.panelView(cmd.id)).toMatchObject({kind:'retired',revision:2,history:[
      {actor:null,revision:2},{actor:'tester',revision:1,priorKind:'candidate',requestId:cmd.requestId}]});
    reopened.close();
  }finally{c.close();cli.close();}
});
it('no promueve servicios desconocidos, temporales, con muestra caducada, críticos o en mantenimiento',()=>{
  const c=new DockerCatalog(),cmd=input();
  try{
    expect(()=>c.panelChange(cmd)).toThrow('unknown_service');
    c.sample(sample,[],Date.now()-60001);expect(()=>c.panelChange(cmd)).toThrow('unverified_sample');
    c.sample(sample,[],Date.now());c.gap();expect(()=>c.panelChange(cmd)).toThrow('unverified_sample');
    c.sample([...sample,{Id:'anon',Names:[],Labels:{},State:'running'}],[],Date.now());
    expect(()=>c.panelChange(cmd)).toThrow('unverified_sample');
    c.sample([{...sample[0],Labels:{'com.docker.compose.project':'p','com.docker.compose.service':'s','com.docker.compose.oneoff':'true'}}],[],Date.now());
    expect(()=>c.panelChange({...cmd,id:'job:p/s'})).toThrow('protected_kind');
    c.set(cmd.id,'expected','critical',0);expect(()=>c.panelChange({...cmd,kind:'retired',revision:1})).toThrow('critical_policy');
    c.set(cmd.id,'expected','warning',1,Date.now()+60000);
    expect(()=>c.panelChange({...cmd,kind:'retired',revision:2})).toThrow('maintenance');
    expect(c.panelView(cmd.id).history.every(h=>h.requestId===null)).toBe(true);
  }finally{c.close();}
});
it('un fallo al guardar la auditoría revierte también la clasificación',()=>{
  const file=join(mkdtempSync(join(tmpdir(),'catalog-atomic-')),'state.sqlite');
  const c=new DockerCatalog(file),db=new DatabaseSync(file);
  try{
    c.sample(sample,[],Date.now());
    db.exec("CREATE TRIGGER audit_fail BEFORE INSERT ON docker_panel_changes BEGIN SELECT RAISE(ABORT,'fixture'); END");
    expect(()=>c.panelChange(input())).toThrow('fixture');
    expect(c.panelView('container:fixture')).toMatchObject({kind:'candidate',revision:0,history:[]});
  }finally{db.close();c.close();}
});

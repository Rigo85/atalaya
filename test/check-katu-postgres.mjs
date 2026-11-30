// Requires a disposable PostgreSQL listener on loopback and the private fixture role.
import assert from 'node:assert/strict';
import { mkdtempSync, writeFileSync, rmSync, chmodSync, symlinkSync } from 'node:fs';
import { join } from 'node:path';
import { tmpdir } from 'node:os';
import { createServer } from 'node:net';
import { once } from 'node:events';
import { probeKatu } from '../dist/adapters/katu-postgres.js';
const port=Number(process.argv[2]);assert.ok(Number.isInteger(port)&&port>0&&port<=65535);
const dir=mkdtempSync(join(tmpdir(),'katu-pg-probe-')),passwordFile=join(dir,'secret');
const conf={port,passwordFile,host:'127.0.0.1'};
try {
  writeFileSync(passwordFile,'invalid-for-this-test\n',{mode:0o600});
  assert.equal(await probeKatu(conf),'access');
  writeFileSync(passwordFile,'fixture-probe-only\n');
  assert.equal(await probeKatu(conf),'ok');
  chmodSync(passwordFile,0o644);assert.equal(await probeKatu(conf),'config');chmodSync(passwordFile,0o600);
  symlinkSync(passwordFile,passwordFile+'.link');assert.equal(await probeKatu({...conf,passwordFile:passwordFile+'.link'}),'config');
  const sockets=new Set();const s=createServer(c=>{sockets.add(c);c.on('close',()=>sockets.delete(c));});
  s.listen(0,'127.0.0.1');await once(s,'listening');
  const noAnswer={...conf,port:s.address().port};
  try {
    const start=Date.now();assert.equal(await probeKatu(noAnswer),'timeout');
    assert.ok(Date.now()-start<7000,'deadline must close the socket');
  } finally {for(const c of sockets)c.destroy();await new Promise(done=>s.close(done));}
  assert.equal(await probeKatu(noAnswer),'connection');
  console.log('OK: SQL correcto, 28P01, archivo no privado/enlace, timeout acotado y conexión rechazada');
} finally {rmSync(dir,{recursive:true,force:true});}

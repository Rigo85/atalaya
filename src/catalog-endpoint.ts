import { constants, lstatSync, openSync, fstatSync, readFileSync, closeSync, realpathSync } from 'node:fs';
import { basename, dirname, isAbsolute, join } from 'node:path';

// Only the two local processes of the same account should be able to use this endpoint.
export function catalogEndpoint(path:string,client:boolean){
  const dir=dirname(path),uid=process.getuid?.();
  if(!isAbsolute(path)||basename(path)!=='catalog.sock'||Buffer.byteLength(path)>100||realpathSync(dir)!==dir)throw Error('Invalid private socket path');
  const d=lstatSync(dir);
  if(!d.isDirectory()||d.uid!==uid||(d.mode&0o077)!==0)throw Error('Invalid private socket directory');
  const fd=openSync(join(dir,'catalog.key'),constants.O_RDONLY|constants.O_NOFOLLOW|constants.O_NONBLOCK);
  try{
    const k=fstatSync(fd);
    if(!k.isFile()||k.uid!==uid||(k.mode&0o077)!==0||k.size<64||k.size>65)throw Error('Invalid private key file');
    const key=readFileSync(fd,'utf8').replace(/\n$/,'');
    if(!/^[a-f0-9]{64}$/.test(key))throw Error('Invalid private key');
    if(client){const sock=lstatSync(path);if(!sock.isSocket()||sock.uid!==uid)throw Error('Invalid control socket');}
    return key;
  }finally{closeSync(fd);}
}

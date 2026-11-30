import { createServer } from 'node:http';
import { timingSafeEqual } from 'node:crypto';
import { catalogEndpoint } from './catalog-endpoint.js';
import { DockerCatalog, PanelError } from './docker-catalog.js';

export function listenCatalog(path:string,catalog:DockerCatalog) {
  const auth=Buffer.from('Bearer '+catalogEndpoint(path,false));
  const server=createServer({maxHeaderSize:4096,requestTimeout:5000,headersTimeout:5000},async(req,res)=>{
    function send(status:number,body:unknown){
      res.writeHead(status,{'content-type':'application/json','cache-control':'no-store','connection':'close'});
      res.end(JSON.stringify(body));
    }
    try{
      const credential=Buffer.from(req.headers.authorization??'');
      if(credential.length!==auth.length||!timingSafeEqual(auth,credential))return send(403,{reason:'forbidden'});
      const url=new URL(req.url??'','http://local');
      if(req.method==='GET' && url.pathname==='/policy'){
        return send(200,catalog.panelView(url.searchParams.get('id')??''));
      }
      if(req.method!=='POST'||req.url!=='/change')return send(404,{reason:'not_found'});
      if(req.headers['content-type']!=='application/json')return send(415,{reason:'invalid_change'});
      let n=0;const chunks:Buffer[]=[];
      for await(const chunk of req){
        const b=Buffer.from(chunk);if((n+=b.length)>2048)return send(413,{reason:'invalid_change'});chunks.push(b);
      }
      let value;try{value=JSON.parse(Buffer.concat(chunks).toString());}catch{return send(400,{reason:'invalid_change'});}
      if(!value||typeof value!=='object'||Object.keys(value).sort().join(',')!=='actor,id,kind,requestId,revision'||
        typeof value.id!=='string'||typeof value.requestId!=='string')return send(400,{reason:'invalid_change'});
      return send(200,catalog.panelChange(value));
    }catch(err){return err instanceof PanelError?send(err.status,{reason:err.reason}):send(503,{reason:'writer_unavailable'});}
  });
  server.maxConnections=8;
  return new Promise<typeof server>((resolve,reject)=>{
    server.once('error',reject);server.listen(path,()=>{server.removeListener('error',reject);resolve(server);});
  });
}

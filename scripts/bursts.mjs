import 'dotenv/config';
import { DatabaseSync } from 'node:sqlite';

// Abrir solo para lectura: ni crear el archivo ausente ni aplicar migraciones.
const [cmd='list', id, offset='0', ...rest]=process.argv.slice(2);
let db;
try {
  db=new DatabaseSync((process.env.STATE_PATH??'state.json')+'.v2.sqlite',{readOnly:true});
  db.exec('PRAGMA query_only=ON; PRAGMA busy_timeout=2000');
  if(cmd==='list'&&!id&&process.argv.length<=3){
    const rows=db.prepare(`SELECT g.id,g.family,g.started,g.deadline,g.state,
      coalesce(c.members,(SELECT count(*) FROM burst_members WHERE group_id=g.id)) members,c.compacted_at,
      json_extract(a.result,'$.outcome') admission,json_extract(a.result,'$.receipt.id') receipt
      FROM burst_groups g LEFT JOIN alerts a ON a.episode=g.id AND a.seq=1 LEFT JOIN burst_compacted c ON c.group_id=g.id
      ORDER BY g.started DESC,g.rowid DESC LIMIT 50`).all();
    for(const row of rows)console.log(JSON.stringify(row));
  } else if(cmd==='show'&&id&&/^[a-f0-9-]{36}$/.test(id)&&/^\d{1,9}$/.test(offset)&&rest.length===0){
    if(!db.prepare('SELECT 1 FROM burst_groups WHERE id=?').get(id))throw Error('Lote no encontrado');
    const summary=db.prepare('SELECT members,resources,end_counts,compacted_at FROM burst_compacted WHERE group_id=?').get(id);
    if(summary)console.log(JSON.stringify({...summary,end_counts:JSON.parse(summary.end_counts),detail:'compacted'}));
    else for(const row of db.prepare(`SELECT m.id,m.resource,m.label,m.seen,e.status
      FROM burst_members m LEFT JOIN burst_end_states e ON e.group_id=m.group_id AND e.resource=m.resource
      WHERE m.group_id=? ORDER BY m.id LIMIT 100 OFFSET ?`).all(id,Number(offset)))console.log(JSON.stringify(row));
  } else throw Error('Uso: bursts list | show ID [OFFSET]');
} catch(e){console.error(e.message);process.exitCode=1;}
finally{db?.close();}

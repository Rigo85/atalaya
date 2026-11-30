import 'dotenv/config';
import { DatabaseSync } from 'node:sqlite';

const [cmd='list',id,...rest]=process.argv.slice(2);
let db;
try {
  if(rest.length || !(['list','stats'].includes(cmd) && !id || cmd==='show' && /^[a-f\d]{8}(-[a-f\d]{4}){3}-[a-f\d]{12}$/i.test(id??''))) {
    throw Error('Uso: receipts list | stats | show ID');
  }
  db=new DatabaseSync((process.env.STATE_PATH??'state.json')+'.v2.sqlite',{readOnly:true});
  db.exec('PRAGMA query_only=ON; PRAGMA busy_timeout=2000');
  if(![4,5].includes(db.prepare('PRAGMA user_version').get().user_version))throw Error('Se requiere una base de Atalaya de versión 4 o 5');
  const cols="id,episode,seq,status,last_error,failures,datetime(last_good/1000,'unixepoch') last_valid_utc,datetime(last_check/1000,'unixepoch') last_check_utc,datetime(next_check/1000,'unixepoch') next_check_utc";
  const rows=cmd==='stats'?db.prepare(`SELECT
    (SELECT page_count FROM pragma_page_count)*(SELECT page_size FROM pragma_page_size) sqlite_bytes,
    (SELECT freelist_count FROM pragma_freelist_count)*(SELECT page_size FROM pragma_page_size) reusable_bytes,
    (SELECT count(*) FROM alerts WHERE terminal=0 AND withdrawn=0) pending_admissions_including_unratified,
    (SELECT count(*) FROM receipt_watch WHERE next_check IS NOT NULL) receipts_followed,
    (SELECT count(*) FROM receipt_watch WHERE failures>0) receipts_without_fresh_read,
    (SELECT count(*) FROM burst_members) detail_rows,(SELECT count(*) FROM burst_compacted) compacted_groups`).all():
    cmd==='list'?db.prepare('SELECT '+cols+' FROM receipt_watch ORDER BY coalesce(last_check,0) DESC,rowid DESC LIMIT 50').all():
    db.prepare('SELECT '+cols+',routes FROM receipt_watch WHERE id=?').all(id);
  if(cmd==='show'&&!rows.length)throw Error('Recibo no encontrado');
  for(const row of rows)console.log(JSON.stringify(row.routes?{...row,routes:JSON.parse(row.routes)}:row));
} catch(e){console.error(e.message);process.exitCode=1;}
finally{db?.close();}

import 'dotenv/config';
import { pathToFileURL } from 'node:url';
import { DockerCatalog, type Kind, type Severity } from './docker-catalog.js';

const usage = 'inventory list | legacy | history ID | set ID expected|job|retired|ignored warning|critical --rev N | mute ID FECHA_ISO --rev N | unmute ID --rev N';

export function runInventory(args: string[], catalog: DockerCatalog, write: (s: string) => void): number {
  const [command, id, kind, severity] = args;
  try {
    if (command === 'list' && args.length === 1) {
      const coverage = catalog.coverage();
      write('Última muestra: ' + (coverage.sampled_at ? new Date(Number(coverage.sampled_at)).toISOString() : 'ninguna') +
        (coverage.unavailable || Date.now() - Number(coverage.sampled_at) > 60_000 ?
          ' (sin observación vigente)' : ' (no es una consulta en vivo)') + '; sin identidad: ' + coverage.unidentified);
      for (const row of catalog.list()) write([row.id, row.kind, row.severity ?? '-', 'rev=' + row.revision,
      'en ejecución=' + row.running + '/' + row.instances,
      'mute_until' in row && row.mute_until ? 'mantenimiento_hasta=' + new Date(row.mute_until).toISOString() : ''].filter(Boolean).join('\t'));
      return 0;
    }
    if (command === 'legacy' && args.length === 1) {
      for (const row of catalog.legacy()) write(JSON.stringify(row.name) + '\t' + (row.resolved_id ?? 'candidato sin vincular'));
      return 0;
    }
    if (command === 'history' && args.length === 2 && id) {
      for (const row of catalog.history(id)) write(JSON.stringify(row));
      return 0;
    }
    const count = command === 'set' ? 6 : command === 'mute' ? 5 : command === 'unmute' ? 4 : 0;
    if (!id || !count || args.length !== count || args.at(-2) !== '--rev' || !/^\d+$/.test(args.at(-1)!)) {
      write(usage); return 2;
    }
    const rev = Number(args.at(-1)), previous = catalog.policy(id);
    if (command === 'set') catalog.set(id, kind as Kind, severity as Severity, rev, previous?.mute_until && previous.mute_until > Date.now() ? previous.mute_until : null);
    else {
      if (!previous || !['expected', 'job'].includes(previous.kind)) throw new Error('solo un servicio esperado o job admite mantenimiento');
      if (command === 'mute' && !/(Z|[+-]\d\d:\d\d)$/.test(kind!)) throw new Error('indique fecha ISO con zona horaria');
      catalog.set(id, previous.kind, previous.severity, rev, command === 'mute' ? Date.parse(kind!) : null);
    }
    write(id + ' rev=' + catalog.policy(id)!.revision);
    return 0;
  } catch (err) { write(err instanceof Error ? err.message : 'error de catálogo'); return 1; }
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  const path = process.env.STATE_PATH ?? 'state.json';
  const catalog = new DockerCatalog(path + '.v2.sqlite');
  try {
    catalog.importLegacyFile(path);
    process.exitCode = runInventory(process.argv.slice(2), catalog, console.log);
  } finally { catalog.close(); }
}

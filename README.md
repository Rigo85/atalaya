# atalaya

Observador de infraestructura. Escucha docker y pm2, clasifica eventos y los envía
al [notification-gateway](https://github.com/Rigo85/notification-gateway) mediante su API v2. El Gateway autoriza las reglas y decide los canales y destinos.

## Clases de evento

| Clase | Acción |
|---|---|
| crítico autorizado | Telegram y SMS, incluida la recuperación del mismo episodio |
| advertencia | Telegram; SMS no aplicable |
| actividad | Telegram y contador en digest (sesión/reproducción relevante) |
| info | contador local → digest diario |

El **resumen diario** (hora configurable) es actividad de **Telegram**, sin SMS, incluso
cuando enumera críticos abiertos; estos tienen su propio aviso y recuperación. Se prepara
también sin novedades. Separa incidentes abiertos, eventos desde el resumen anterior,
admisiones al Gateway (no entregas), última lectura de monitores y muestras pendientes.
Para el VPS reutiliza la muestra periódica reciente de disco, RAM, CPU, Nginx y WireGuard;
un fallo de la contabilidad no declara caído el túnel ni oculta esa muestra.
Su ausencia invita a revisar monitor, Gateway y canal; por sí sola no prueba una caída.

## Adapters (F1)

- **docker-events**: el stream acelera la revisión; un GET completo en arranque y cada 30 s contrasta las instancias con el catálogo. Solo los servicios declarados pueden generar una ausencia, incluso tras una parada limpia. Se requieren muestras válidas separadas por al menos 90 s de gracia; dos muestras en ejecución confirman recuperación. Desconexión, lectura inválida o un hueco no equivalen a caída. Una réplica en ejecución confirma presencia del servicio, no su salud funcional ni que haya alcanzado su escala deseada.
- **pm2-bus**: eventos del daemon PM2 local. Un reinicio aislado es actividad, salvo el del propio Gateway que conserva una regla crítica separada. ≥3 en
  10 min añade una alerta de bucle; `errored`/`restart overlimit` → crítico. Instrumenta la
  reconexión nativa del socket PM2 sin abrir una segunda suscripción.

## Hosts

El monitoreo de hosts es opcional y se activa con `HOST_MONITOR_MODE`:

- `off`: no inicia los adapters de host;
- `dry-run`: evalúa y persiste incidentes, pero no publica transiciones;
- `live`: envía aperturas, escalaciones y recuperaciones.

Incluye capacidad y presencia de montajes, inodos, RAM disponible, CPU, iowait,
temperatura, reloj, reinicios, SMART/ZFS, frescura/retención de backups, canaries HTTP,
certificados y un snapshot remoto restringido. Los valores altos deben sostenerse durante
la ventana configurada; disco ausente, solo lectura o SMART fallido son inmediatos.

Los canaries correlacionan fallos simultáneos para evitar un SMS por dominio cuando falla
la capa común. Una alerta aceptada produce recuperación después de dos lecturas sanas.
Los críticos abiertos se resumen en el digest sin repetir continuamente el SMS.

Los montajes, URLs, host remoto y rutas privadas viven solo en `.env`. El formato de
`CANARY_TARGETS` es `nombre|url|status;nombre2|url2|status`.

## Servicios funcionales

Los adapters funcionales se activan solo cuando tienen sus variables privadas en `.env`
y `HOST_MONITOR_MODE` no es `off`. Con `dry-run` establecen baseline e incidentes sin emitir;
con `live` notifican segun su regla.

- **Gluetun** comprueba el estado real del VPN mediante un rol API de lectura y cuenta
  cambios de salida en el digest, sin exponer la IP.
- **qBittorrent** usa su feed incremental: baseline inicial sin eventos retroactivos,
  altas en digest, finalizaciones agrupadas en Telegram y errores como advertencia.
  Tras una interrupción, `completion_on` decide la antigüedad: con menos de una hora
  puede avisar; a partir de una hora solo suma al digest. La primera instalación
  no anuncia el catálogo existente. Reanudar el monitor o la cola no renueva el plazo.
- **Jellyfin** separa disponibilidad de la API pública y permiso de lectura de sesiones.
  En `live`, conexiones y cambios de reproducción observados son actividad inmediata y también se resumen en el digest. La ubicación
  aproximada se resuelve contra GeoLite2 City local, nunca mediante un tercero. Cuando
  existen, incluye ciudad, region, pais y radio de precision; no muestra coordenadas ni
  codigo postal porque no son una ubicacion exacta.
- **Aonsoku** valida la SPA servida por Nginx y su configuracion estatica; no intenta
  simular reproduccion porque es un cliente de Navidrome/Subsonic, no un backend propio.
  Sus errores Nginx se agrupan en el digest y tres o mas en un intervalo abren aviso.
- **Navidrome** comprueba `/ping`, consulta `Now Playing` con una cuenta tecnica y envia
  inicio/cambio de tema en `live`. Si se habilita la correlacion efimera del proxy,
  puede sumar ciudad/pais aproximados sin persistir IP. Las sesiones que terminan y los
  errores de log van al digest; tres o mas errores en un intervalo abren aviso. Si se
  configura, valida tambien el endpoint Prometheus protegido sin registrar su ruta ni
  sus credenciales.

Los lectores de logs de Aonsoku y Navidrome no acumulan fallos antiguos para
abrir un aviso tras una parada larga. Si transcurren mas de dos periodos de
`SERVICE_LOG_CHECK_MS` entre lecturas, el digest registra un hueco de cobertura
(`aonsoku.log-gap` o `navidrome.log-gap`) y solo el ultimo periodo cuenta para
el umbral. Los errores de ese periodo si pueden abrir un aviso. El hueco no
acredita que el servicio estuvo sano ni elimina sus logs de Docker.

El estado y la bandeja local pueden contener nombres de usuario y títulos de media; son privados y no deben entrar en Git ni en exportaciones públicas. Las notificaciones
no incluyen IP completa, rutas, tokens ni contenido de archivos.

### Katu PostgreSQL

La sonda opcional de **Katu PostgreSQL** usa únicamente `SELECT 1` en la base de mantenimiento `postgres` cada 60 s, con un plazo total de red de 5 s. No lee tablas de aplicaciones ni acredita que esas aplicaciones estén sanas. Activarla con `KATU_PG_ENABLED=true` y el modo de monitorización correspondiente. Configurar `KATU_PG_HOST` como IP local del host, el puerto publicado y `KATU_PG_PASSWORD_FILE` como archivo privado del propietario del proceso, con la clave del rol `atalaya_katu_probe` (sin usar superusuario ni roles de aplicaciones). Sin destino válido o sin credencial la cobertura queda degradada; no se cambia a otro usuario.

Un rechazo de acceso o configuración inválida abre un aviso inmediato; dos fallos técnicos consecutivos abren un aviso de conexión/consulta. Dos lecturas correctas consecutivas recuperan el mismo episodio; un hueco de observación interrumpe esa racha. Única regla: `katu.postgres.warning`, Telegram en apertura y recuperación, sin SMS. Retirar la sonda y su regla cuando se retire esta dependencia temporal; borrar una base de aplicación no hace fallar una lectura del motor en `postgres`.

### Cobertura de Jellyfin

La actividad de Jellyfin y Navidrome mantiene sus avisos inmediatos; el estado de acceso a la API no se mezcla con reproducciones ni lotes de infraestructura.

Con `JELLYFIN_URL` y el monitor habilitado, Atalaya consulta [la API pública](https://github.com/jellyfin/jellyfin/blob/master/Jellyfin.Api/Controllers/SystemController.cs) sin credencial y [la lista de sesiones](https://github.com/jellyfin/jellyfin/blob/master/Jellyfin.Api/Controllers/SessionController.cs) solo con la clave configurada. El intervalo predeterminado es 30 s; `JELLYFIN_CHECK_MS` puede ajustarlo (mínimo 1 s). Solo usa GET, sin seguir redirecciones. Un JSON de sesiones válido y vacío es una lectura correcta; un timeout, un rechazo o un cuerpo inválido no significan que no haya usuarios.

Para sesiones se usa la cabecera `Authorization: MediaBrowser …`. [Jellyfin 12 desactiva por defecto los métodos de autenticación antiguos](https://jellyfin.org/posts/jellyfin-release-12.0/). Si la sonda pública responde pero sesiones devuelve 401, comprobar tanto la clave como la cabecera utilizada; un 401 por sí solo no demuestra que la clave haya caducado.

La falta de clave, el 401 o el 403 abren un aviso de acceso desde la primera observación. Si cambia el síntoma, el detalle se actualiza sin abrir avisos idénticos en cada ciclo. Para errores técnicos se exigen dos muestras consecutivas antes de abrir el aviso; si ambas APIs dejan de responder, no se abre además un segundo aviso de sesiones por el mismo fallo. Dos lecturas válidas consecutivas de la sonda afectada confirman recuperación. La primera lectura de sesiones tras un hueco restablece la referencia sin inventar actividad intermedia. El digest diario recuerda la causa y la fecha de última lectura válida; si la muestra envejeció, informa que faltan datos recientes. El diagnóstico no incluye URL, clave, usuarios ni títulos.

### Privilegios mínimos

`scripts/atalaya-smart-snapshot.py` se instala como helper root fijo y Atalaya solo recibe
permiso `sudo` para esa ruta exacta. Los helpers `atalaya-vps-*` se instalan en el VPS y la
clave pública del host monitorizado se restringe con `command=...` y `restrict`: únicamente acepta los
comandos lógicos `host`, `egress` y `navidrome-clients`, nunca una shell remota.

El helper de egress consulta `oci_vcn / VnicToNetworkBytes` con instance principal.
Para una sola VNIC adjunta suma bytes por hora cerrada y comprueba el número de muestras
minutales del día y mes calendario en `America/Lima`. La medianoche cierra el día anterior.
Informa el corte y los minutos ausentes; sin muestras no declara cero. El tráfico de salida de
la interfaz no equivale a tráfico facturable, ni necesariamente a Internet. No se copia una
API key OCI al host ni se ejecuta un servicio adicional en el VPS.

### Digest sin pérdida

El digest se prepara para Telegram: una parte hasta 4000 caracteres, o partes semánticas con identidad independiente si crece. El snapshot queda persistido hasta
que todas las partes sean aceptadas, sin truncar ni perder eventos posteriores.

## Uso

```bash
cp .env.example .env   # URL, credencial de origen y hora del digest
npm ci && npm run build
node -e "require('node:sqlite').DatabaseSync"  # comprobar con el mismo Node que usará el daemon
```

El JSON en `STATE_PATH` conserva contadores e incidentes. La SQLite adyacente (`<STATE_PATH>.v2.sqlite`) contiene la bandeja v2, el catálogo Docker y el detalle de los grupos de avisos. Ambos archivos son privados y deben respaldarse juntos. Para una copia en marcha usar el helper de la sección siguiente, no copiar los dos archivos por separado. Para restaurar sobre el servicio, detener primero los escritores. El esquema local 5 conserva la auditoría del catálogo; no migra PostgreSQL ni requiere Redis.

### Respaldo y restauración

El helper `scripts/atalaya-state-backup.py` requiere Python 3 y SQLite de la biblioteca estándar; no necesita red, credenciales ni detener los monitores. Crea un ZIP del estado JSON y de una instantánea SQLite (incluye transacciones confirmadas en el WAL), lo descomprime y verifica antes de publicarlo. Comprueba que el JSON publicado por Atalaya no haya cambiado de archivo al fijar la instantánea. Esto preserva un punto del estado en disco; no convierte actualizaciones lógicas separadas en una transacción común. Conservar por separado el respaldo PostgreSQL del Gateway.

```sh
python3 scripts/atalaya-state-backup.py backup "$STATE_PATH" "$PRIVATE_BACKUPS"
python3 scripts/atalaya-state-backup.py verify "$ARCHIVE"
python3 scripts/atalaya-state-backup.py restore "$ARCHIVE" "$NEW_DIRECTORY"
```

El directorio principal debe ser privado. Opcionales: `--mirror DIRECTORIO --mirror-mount MONTAJE` copia el mismo ZIP **sin cifrar** solo si está montado el disco; un fallo de la réplica no anula la copia local. La retención predeterminada es de 48 h por destino, después de publicar una copia válida. `--allow-pre-v2` permite dejar evidencia solo JSON mientras aún no exista la primera SQLite; tras el primer ZIP completo el marcador local `.full-required` impide volver a ese modo. Quitar esa opción al activar v2, incluso si aún no se ha ejecutado el respaldo completo. La restauración solo acepta un directorio nuevo; no arranca servicios ni reenvía pendientes. Para volver a producción, detener escritores y conciliar la copia con el Gateway antes de habilitar envíos.

Pruebas específicas: `python3 -B -m unittest discover -s test -p test_state_backup.py` y, tras compilar Atalaya, `node test/check-state-backup.mjs`.

Para un único destino en un disco dedicado, sin copia en el sistema, usar en Linux:

```sh
python3 scripts/atalaya-state-backup.py backup-mounted "$STATE_PATH" "$MOUNT/atalaya-state-backup" \
  --require-mount "$MOUNT" --require-device "/dev/disk/by-uuid/$UUID"
```

En este modo el ZIP, la instantánea de trabajo y la verificación se escriben en el volumen indicado, incluso si no aplica permisos POSIX privados. El ZIP no está cifrado. Si falta el montaje, es la partición raíz o el dispositivo no coincide, la tarea falla sin escribir en un destino alternativo. Para una verificación manual controlar también la extracción temporal con `verify ARCHIVE --scratch DIRECTORIO`.

### Agrupación de avisos

| Origen | Qué se agrupa | Ventana desde la primera observación |
|---|---|---|
| PM2 | Señales explícitas de reinicio o recarga; las réplicas pertenecen al servicio de su namespace. | `RESTART_BATCH_MS`, por defecto 30 s |
| Docker | Reinicio de un servicio esperado, o arranque observado tras una salida con error dentro de la gracia. | `RESTART_BATCH_MS`, por defecto 30 s |
| qBittorrent | Finalizaciones recientes después del baseline, incluidas las descubiertas al volver. En `dry-run` solo se cuentan. El lote puede cerrarse antes si alguna está por vencer. | `DOWNLOAD_BATCH_MS`, por defecto 120 s |

Las ventanas son fijas y configurables entre 1 y 120 s. Solo se agrupa dentro de la misma familia: coincidencia temporal no demuestra que Docker y PM2 se hayan reiniciado por la misma causa. Un crítico, su recuperación y la reproducción de Jellyfin/Navidrome no esperan a que cierre un grupo. Un error de descarga no se cuenta como una descarga finalizada.

El resumen de reinicios distingue número de señales y número de servicios. Consulta otra vez al supervisor al cerrar: «en ejecución» no significa que la aplicación responda; «sin verificar» no significa caída. Un problema de listado no descarta las señales. Los resúmenes son no críticos: con las reglas autorizadas se enrutan a Telegram, sin SMS.

Para consultar el registro local en modo de solo lectura, desde el directorio de Atalaya y con su `STATE_PATH`:

```sh
npm run bursts -- list
npm run bursts -- show ID
npm run bursts -- show ID 100
```

`list` muestra los últimos 50 grupos; `show` pagina 100 observaciones con el estado comprobado cuando corresponda. Un grupo `sealed` está cerrado localmente; no demuestra admisión del Gateway ni entrega. El resumen y su ID se conservan hasta poder reintentarlo, con una hora de vigencia desde el fin de la ventana. Los grupos abiertos ya vencidos no se envían. Su detalle se conserva incluso cuando la lista de nombres no cabe en Telegram. Tratar los nombres de servicios y descargas como información privada.

### Disponibilidad PM2

La disponibilidad de procesos PM2 se configura aparte con `PM2_EXPECTED_WARNING`: lista de `namespace/nombre` exactos separados por comas, vacía por defecto. Para estos procesos se consulta el listado cada 30 s. Si no aparece ninguna instancia o todas figuran detenidas/en error durante al menos 90 s de observaciones continuas, se abre `pm2.missing.warning`. Dos muestras consecutivas con todas las instancias en línea recuperan el mismo episodio. Si el listado no es verificable, no se declara caída ni recuperación. Un estado parcial tampoco confirma ninguna de las dos. Esta regla requiere en el Gateway autorización de aviso para Telegram; SMS no aplica. Las señales de reinicio siguen agrupadas, y para estas identidades los paquetes de error/sobrelímite no abren un crítico por otra vía. La excepción no alcanza al Gateway ni al proceso de Atalaya.

### Catálogo Docker

`compose:proyecto/servicio` identifica un servicio por sus [etiquetas oficiales de Compose](https://docs.docker.com/reference/compose-file/container-spec/#labels); `container:nombre` identifica un servicio independiente. Una ejecución [one-off de Compose](https://github.com/docker/compose/blob/main/pkg/compose/run.go) usa `job:proyecto/servicio`: no satisface la disponibilidad del servicio del mismo proyecto. No se infiere criticidad por el nombre ni se promocionan contenedores al arrancar.

```bash
npm run inventory -- list
npm run inventory -- legacy
npm run inventory -- set compose:demo/media expected warning --rev 0
npm run inventory -- set job:demo/import job warning --rev 0
npm run inventory -- history compose:demo/media
npm run inventory -- set compose:demo/media retired warning --rev 1
```

Usar el mismo `STATE_PATH` que el daemon. `list` muestra la última muestra fechada, su cobertura y la revisión vigente; `legacy` conserva los nombres importados y el vínculo de aquellos que pudieron identificarse. Los candidatos corresponden a la última muestra; desaparecer no dispara una notificación. `expected`, `job`, `retired` e `ignored` son decisiones persistentes. Solo un job declarado avisa de su fallo. Para un mantenimiento temporal: `mute ID FECHA_ISO_CON_ZONA --rev N` y `unmute ID --rev N`. Silencia detecciones nuevas, no revoca una solicitud que ya se presentó al Gateway. Retirar una política archiva el incidente local pendiente sin declarar una recuperación ficticia.

Las revisiones son por identidad: para la primera decisión usar 0, después el valor mostrado por `list`. Una revisión obsoleta se rechaza. Observador y CLI usan la misma API transaccional del catálogo; la CLI no reescribe el JSON. No usar el CLI de la versión antigua sobre este estado. **Sin servicios esperados declarados no hay vigilancia de ausencias**: el digest y la cobertura del adaptador indican que el catálogo aún está vacío.

```bash
npm test   # reglas de adapters, dispatcher, digest y contrato con el gateway
```

## Contrato de salida v2

Para señales puntuales, únicamente las repeticiones con la misma regla, recurso y texto comparten episodio durante 30 segundos desde la primera. Esta protección no agrupa reinicios de servicios distintos ni sustituye la correlación de un reinicio general.

Atalaya envía las notificaciones al Gateway mediante `POST /api/v2/transitions`. Un episodio tiene un identificador opaco; apertura y recuperación usan la misma regla y las secuencias 1 y 2. La escalada abre un episodio crítico y cierra el aviso anterior como escalado, no como servicio sano. El Gateway configura la severidad de cada regla; el productor no envía teléfonos, chats, prioridad ni una lista de canales.

El panel usa un flujo independiente: con `PANEL_PROJECTION_ENABLED=true`, Atalaya publica la última observación de servicios e incidentes en `PUT /api/v2/monitor/snapshot`. El Gateway debe autorizar la clave de Atalaya mediante `MONITOR_WRITER_KEY_ID`. Actualizar el panel no encola avisos ni envía Telegram o SMS; funciona incluso con el Gateway en pausa.

- Reglas de actividad: `atalaya.digest.activity`, `pm2.restart.activity`, `qbit.download-complete.activity`, `jellyfin.{session-new,playback-start}.activity`, `navidrome.{session-new,playback-start}.activity`.
- Cobertura Jellyfin: `jellyfin.public.warning` (sonda pública), `jellyfin.access.warning` (credencial o permisos) y `jellyfin.monitor.warning` (error técnico al leer sesiones). Autorizar cada regla como advertencia para Telegram; SMS no aplica. Una regla no aprovisionada no entrega por otro canal.
- Docker: `docker.missing.warning|critical` para ausencia y recuperación; `docker.oom.warning|critical` y `docker.job-failed.warning|critical` según la política; `docker.restart.warning` y `docker.unhealthy.warning`. PM2: `pm2.{gateway-restart,errored,storm}.critical`. Los monitores de hosts y servicios usan la familia de la condición más `.warning` o `.critical` (por ejemplo `host.space.critical` o `jellyfin.monitor.warning`). Provisionar solo reglas y destinos aprobados.
- Un 201 admite; un 200 puede recuperar el recibo anterior. Se cotejan episodio, secuencia, regla, texto, fechas, severidad y rutas. Una ruta requerida diferida, incierta o fallida se conserva como admisión incompleta; no se repite el POST para consultar la entrega. Un recibo pendiente o simulado no acredita entrega física.
- Desde el esquema local 4, Atalaya consulta el recibo por GET autenticado, incluso tras reiniciar, y guarda por separado la admisión inicial y la última evidencia por canal, destino lógico y parte. El ID y el contenido deben coincidir; un 401, 404, timeout o cambio de identidad deja la evidencia anterior con su fecha y el error de lectura. El seguimiento usa un ciclo separado de 30 s (16 recibos por tanda, 4 consultas simultáneas, espera creciente ante error). Un incierto no se reenvía. “Confirmed” significa acuse del proveedor en todas las rutas requeridas, no lectura en el dispositivo.
- Inspección local de solo lectura: `npm run receipts -- stats`, `npm run receipts -- list`, `npm run receipts -- show ID`. El detalle no incluye texto de notificaciones, teléfonos, ID del chat ni identificadores del módem. Las fechas de la consola están en UTC. Los resultados simulados permanecen identificados como tales.
- Retención: tras **30 días desde el cierre y la confirmación observada** de un lote, se compactan los miembros individuales. Para reinicios, todos los recursos deben haber sido observados en ejecución al cerrar. Se conservan resumen, conteos, huellas de deduplicación y recibos. Los lotes abiertos, sin comprobación, simulados, fallidos o inciertos no se purgan; los incidentes y la bandeja tampoco. El texto del resumen conservado puede mencionar algunos servicios o descargas. SQLite reutiliza las páginas liberadas; no se fuerza un VACUUM del monitor ni se promete reducir inmediatamente el tamaño del archivo.
- Actualizar primero el helper de respaldo a una versión que verifique el esquema 5 y ensayar la restauración en aislamiento. El esquema 5 añade auditoría del catálogo; conserva los recibos del esquema 4. Los ZIP de esquemas anteriores siguen admitidos.

El editor opcional del Gateway delega en Atalaya por un socket Unix privado. En ambos
procesos, bajo la misma cuenta, definir `CATALOG_CONTROL_SOCKET` solo para habilitarlo:
ruta absoluta terminada en `catalog.sock`, dentro de un directorio propio 0700 sin
enlaces y con un archivo `catalog.key` 0600 de 64 dígitos hexadecimales aleatorios
en minúsculas. Atalaya no reemplaza un socket preexistente: comprobar su propietario
y la ausencia de otro escritor antes de gestionar un socket residual. La observación
continúa si el editor no puede abrirse. Mantener el directorio fuera del repositorio.

Las escrituras del panel requieren revisión y quedan confirmadas con ID, usuario y hora
en la misma transacción que la clasificación. La CLI conserva su historial; no se le
atribuye retroactivamente ningún usuario. El panel no edita políticas críticas, jobs,
servicios ignorados ni mantenimientos vigentes. Un descubierto requiere muestra reciente.
- Solicitud y recibo se conservan en SQLite. En la misma ejecución el reintento usa el cuerpo original; una recuperación invalida el reintento local de su apertura. Tras reiniciar, se retoman los grupos persistidos aún vigentes con el mismo ID. Para el resto de la bandeja, el monitor o el digest deben ratificar el episodio; los eventos puntuales sin ratificación quedan como evidencia. Las transiciones de ensayo tienen una hora de vigencia. Los pendientes de digest de la versión anterior se archivan sin reenviar ni impedir el digest siguiente.
- El código no provisiona permisos ni arranca en producción por sí solo. Los errores permanentes requieren intervención; no hay transporte v1 alternativo. Para el ensayo reproducible con PostgreSQL local nuevo y ambos repos compilados: `node test/check-gateway-v2.mjs /ruta/al/gateway/dist PUERTO_LOCAL`. El script exige la base vacía y el nombre de fixture que especifica su código.

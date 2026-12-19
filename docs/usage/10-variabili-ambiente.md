# 10 — Variabili d'ambiente

Ogni flag della CLI ha la sua variabile `RUST_BACKUP_<NOME_IN_MAIUSCOLO_SNAKE>`.
Le uniche eccezioni sono `-v/--verbose`, `-P/--param` e `--no-udp` (che è la
negazione esplicita di `--udp`, il quale legge `RUST_BACKUP_UDP`).

## Caso minimal

Tutta l'invocazione può stare nell'ambiente, tranne il modulo e il ruolo:

```bash
export RUST_BACKUP_TO=127.0.0.1:7835
export RUST_BACKUP_CHANNEL=demo
export RUST_BACKUP_ROOT=/srv/data

rust-backup filesystem source
```

## Precedenza

**CLI > ambiente > YAML > default interno.** Un flag passato sulla riga di
comando vince sulla variabile; la variabile vince sul file `--config`; il file
vince sul default compilato nel programma.

Vale per i comandi di modulo (`rust-backup <modulo> source|destination`) e per
`plan`. `rust-backup run --config` invece legge i target **solo dal file**. Le
variabili dei target (`RUST_BACKUP_PASSWORD`, `RUST_BACKUP_ROOT`, …) non vengono
applicate. Valgono solo quelle di `run` stesso (`RUST_BACKUP_CONFIG`,
`RUST_BACKUP_PARALLEL_TARGETS`, `RUST_BACKUP_FAIL_FAST`) e quelle senza flag
elencate più sotto. Vedi [07 — Sicurezza del file](07-sessioni-yaml.md#sicurezza-del-file).

Una variabile **vuota** conta come impostata: `RUST_BACKUP_SECRET=` insieme a
`--secret-file` fallisce con `--secret and --secret-file are mutually
exclusive`. Per disattivarne una va tolta dall'ambiente (`unset`, oppure
commentata nel file `--env-file`).

## Trasporto (tutti i moduli, entrambi i ruoli)

| Variabile | Flag equivalente | Default |
|-----------|------------------|---------|
| `RUST_BACKUP_TO` | `--to` | — |
| `RUST_BACKUP_CHANNEL` | `--channel` | — |
| `RUST_BACKUP_SECRET` | `--secret` | nessuno |
| `RUST_BACKUP_SECRET_FILE` | `--secret-file` | nessuno |
| `RUST_BACKUP_CARRIERS` | `--carriers` | `1` |
| `RUST_BACKUP_UDP` | `--udp` | `true` |
| `RUST_BACKUP_INSECURE` | `--insecure` | disattivo |
| `RUST_BACKUP_MAX_RATE` | `--max-rate` | illimitato |
| `RUST_BACKUP_YES` | `--yes` | disattivo |
| `RUST_BACKUP_CONFIRM_OVERWRITE` | `--confirm-overwrite` | nessuno |
| `RUST_BACKUP_CONFIG` | `--config` | — |

## Server di coordinamento

| Variabile | Flag equivalente | Default |
|-----------|------------------|---------|
| `RUST_BACKUP_BIND_ADDR` | `--bind-addr` | `0.0.0.0` |
| `RUST_BACKUP_CONTROL_PORT` | `--control-port` | `7835` |
| `RUST_BACKUP_SECRET` | `--secret` | nessuno |
| `RUST_BACKUP_SECRET_FILE` | `--secret-file` | nessuno |
| `RUST_BACKUP_TLS_CERT` | `--tls-cert` | nessuno |
| `RUST_BACKUP_TLS_KEY` | `--tls-key` | nessuno |
| `RUST_BACKUP_MAX_CONNS` | `--max-conns` | `256` |
| `RUST_BACKUP_RELAY_MAX_RATE` | `--relay-max-rate` | illimitato |
| `RUST_BACKUP_UDP` | `--udp` | `true` |

## Sessioni (`run`)

| Variabile | Flag equivalente | Default |
|-----------|------------------|---------|
| `RUST_BACKUP_CONFIG` | `--config` | — |
| `RUST_BACKUP_PARALLEL_TARGETS` | `--parallel-targets` | `1` |
| `RUST_BACKUP_FAIL_FAST` | `--fail-fast` | disattivo |

## Parametri dei moduli

| Variabile | Flag equivalente | Moduli che la usano |
|-----------|------------------|---------------------|
| `RUST_BACKUP_HOST` | `--host` | postgres, mongodb |
| `RUST_BACKUP_PORT` | `--port` | postgres, mongodb |
| `RUST_BACKUP_USER` | `--user` | postgres, mongodb |
| `RUST_BACKUP_PASSWORD` | `--password` | postgres, mongodb |
| `RUST_BACKUP_DATABASE` | `--database` | postgres, mongodb |
| `RUST_BACKUP_SSLMODE` | `--sslmode` | postgres |
| `RUST_BACKUP_ADMIN` | `--admin` | postgres (destinazione) |
| `RUST_BACKUP_URI` | `--uri` | mongodb |
| `RUST_BACKUP_AUTH_DB` | `--auth-db` | mongodb |
| `RUST_BACKUP_ROOT` | `--root` | filesystem |
| `RUST_BACKUP_NO_PRESERVE_OWNERSHIP` | `--no-preserve-ownership` | filesystem (destinazione) |
| `RUST_BACKUP_ALLOW_ATIME_UPDATES` | `--allow-atime-updates` | filesystem (sorgente) |
| `RUST_BACKUP_FOLLOW_SYMLINKS` | `--follow-symlinks` | filesystem (rifiutato) |
| `RUST_BACKUP_PRESERVE_XATTR` | `--preserve-xattr` | filesystem (rifiutato) |
| `RUST_BACKUP_BUCKET` | `--bucket` | s3 |
| `RUST_BACKUP_ENDPOINT` | `--endpoint` | s3 |
| `RUST_BACKUP_REGION` | `--region` | s3 |
| `RUST_BACKUP_PREFIX` | `--prefix` | s3 |
| `RUST_BACKUP_ACCESS_KEY` | `--access-key` | s3 |
| `RUST_BACKUP_SECRET_KEY` | `--secret-key` | s3 |
| `RUST_BACKUP_PATH_STYLE` | `--path-style` | s3 |
| `RUST_BACKUP_LISTING_ONLY` | `--listing-only` | s3 (sorgente) |
| `RUST_BACKUP_OVERWRITE` | `--overwrite` | tutti i moduli (destinazione) |
| `RUST_BACKUP_EXTENSION_VERSION` | `--extension-version` | postgres (destinazione) |
| `RUST_BACKUP_HOT_BACKUP` | `--hot-backup` | tutti i moduli (sorgente e destinazione) |
| `RUST_BACKUP_AUDIT_JOBS` | `--audit-jobs` | postgres, mongodb, filesystem (sorgente) |
| `RUST_BACKUP_VERIFY_JOBS` | `--verify-jobs` | postgres (destinazione) |
| `RUST_BACKUP_MAINTENANCE_WORK_MEM` | `--maintenance-work-mem` | postgres (destinazione) |
| `RUST_BACKUP_WORK_MEM` | `--work-mem` | postgres (destinazione) |
| `RUST_BACKUP_OMIT_COLUMN` | `--omit-column` | postgres (sorgente); più colonne separate da virgola |
| `RUST_BACKUP_ACCEPT_OMITTED_COLUMNS` | `--accept-omitted-columns` | postgres (destinazione) |
| `RUST_BACKUP_KEEP_UNCERTIFIED` | `--keep-uncertified` | postgres (destinazione) |
| `RUST_BACKUP_DANGEROUS_SKIP_VERIFY` | `--dangerous-skip-verify` | tutti i moduli (destinazione); **pericoloso**: ripristino best effort, mai verificato ([dettagli](README.md#ripristino-best-effort---dangerous-skip-verify)). Sulla sorgente è ignorata, con un `WARN` |

I parametri senza flag dedicato (`sslrootcert`, `allow_unsupported_objects`,
`allow_skipped_namespaces`, `create_bucket`, `preserve_ownership`) **non** hanno
una variabile d'ambiente: si passano con `-P chiave=valore` o nello YAML.

## Come si scrivono i booleani

Le variabili booleane accettano tutte le grafie consuete, senza distinzione fra
maiuscole e minuscole:

```text
true / false     1 / 0     yes / no     y / n     on / off
```

Serve proprio perché `RUST_BACKUP_YES=1` è la forma che si scrive naturalmente
in una unit systemd o in un job di CI.

## Variabili senza flag corrispondente

| Variabile | Default | Significato |
|-----------|---------|-------------|
| `RUST_LOG` | `info` | filtro dei log in sintassi `tracing`, per esempio `rb_transport=debug,info`. Senza, il livello (`info`, `debug` con `-v`, `trace` con `-vv`) vale per tutti i crate di rust-backup — moduli compresi — e le dipendenze restano silenziose. Ha la precedenza su `-v` |
| `RUST_BACKUP_PLAN_TIMEOUT` | `600` (secondi) | attesa dello scambio del piano con il peer. Non limita l'operatore al prompt di conferma se entrambi i lati sono 1.3.2 o successivi. `0` o testo non numerico ricadono sul default |
| `RUST_BACKUP_VERIFY_TIMEOUT` | `86400` (secondi) | attesa, lato sorgente, della verifica per rilettura della destinazione. Deliberatamente separata dal tempo di trasferimento: la rilettura è una seconda lettura completa |
| `RUST_BACKUP_IO_IDLE_TIMEOUT` | `600` (secondi) | tempo massimo **senza un solo byte di avanzamento** su una singola lettura o scrittura del payload. Non è il tempo di trasferimento: la finestra di controllo di flusso resta piena per tutto il tempo in cui la destinazione applica quello che ha già ricevuto (una parte multipart S3, un lotto `insert_many`, un `COPY` in attesa di un lock), ed è esattamente ciò che la contropressione deve permettere. Serve solo a far fallire un peer bloccato davvero; la liveness del canale è già provata dall'heartbeat di controllo (20 s) e dal reaper del server di coordinamento (60 s). `0` o testo non numerico ricadono sul default |
| `RUST_BACKUP_S3_RESPONSE_TIMEOUT` | `120` (secondi) | modulo `s3`, entrambi i lati: attesa massima del primo byte della risposta a una richiesta S3. Una pagina dell'elenco senza risposta viene chiesta di nuovo da capo dall'ultima chiave ricevuta, e dalla 1.9.1 ogni richiesta per la stessa pagina aspetta il doppio della precedente (4 richieste in tutto: 2, 4, 8 e 16 minuti con il default, poi l'esecuzione fallisce); le altre richieste falliscono come timeout e l'SDK le ripete; gli upload (`PutObject`, `UploadPart`) ne sono esclusi. Dalla 1.9.0, vedi [S3: richieste senza risposta](06-s3.md#richieste-senza-risposta-dalla-190). `0` o testo non numerico ricadono sul default |
| `RUST_BACKUP_S3_LIST_CONCURRENCY` | `16` | modulo `s3`, entrambi i lati: richieste `ListObjectsV2` che un elenco tiene in volo all'inizio (da 1 a 256; fino alla 1.9.0 erano 32 fisse). Ogni pagina che il server lascia senza risposta le dimezza, fino a una. Abbassarle per un server che rallenta sotto il carico dell'elenco. Dalla 1.9.1, vedi [S3: richieste senza risposta](06-s3.md#richieste-senza-risposta-dalla-190). `0`, valori oltre 256 o testo non numerico ricadono sul default |
| `RUST_BACKUP_STUN_SERVERS` | `stun.l.google.com:19302,stun.cloudflare.com:3478` | catena STUN per il percorso diretto UDP, separata da virgole; vengono usate le prime quattro voci. `RUST_BACKUP_STUN_SERVER` (singolare) è ancora accettata e usata solo se la plurale è assente |
| `BORE_PROXY_BUFFER_SIZE` | `256 KiB` | dimensione del buffer di splice del relay; accetta suffissi (`512k`, `1MiB`) ed è limitata fra 4 KiB e 16 MiB. Eredità del trasporto `bore` |

Per il modulo `s3`, quando `--access-key`/`--secret-key` non sono impostate,
valgono le variabili standard della catena AWS (`AWS_ACCESS_KEY_ID`,
`AWS_SECRET_ACCESS_KEY`, `AWS_SESSION_TOKEN`, `AWS_PROFILE`, ruolo dell'istanza).

`RUST_BACKUP_S3_TEST_FAIL_AFTER_PART`,
`RUST_BACKUP_PG_TEST_EXPECTED_ROWS_DELTA`,
`RUST_BACKUP_PG_TEST_AUDIT_CHUNK_BYTES` e
`RUST_BACKUP_MONGO_TEST_AUDIT_SPLIT_BYTES` sono agganci di test usati dagli
script e2e: non fanno parte della superficie di configurazione supportata. Il
secondo altera di proposito, sulla sola sorgente, il numero di righe scritto nel
piano, così l'e2e può dimostrare che la destinazione rifiuta davvero un
ripristino incompleto. Il terzo e il quarto abbassano la dimensione oltre la
quale l'audit divide una tabella PostgreSQL in intervalli di blocchi o una
collection MongoDB in intervalli di `_id` (256 MiB in entrambi i casi), così le
fixture piccole percorrono lo stesso codice di una tabella grande; il terzo,
sulla destinazione, fa lo stesso per la rilettura di verifica PostgreSQL.

## Usarle bene

**systemd** — le variabili stanno in un file con permessi stretti, non nella
riga `ExecStart` (che è leggibile da tutti):

```ini
[Service]
EnvironmentFile=/etc/rust-backup/backup.env      # chmod 600
ExecStart=/usr/local/bin/rust-backup postgres source
```

```bash
# /etc/rust-backup/backup.env
RUST_BACKUP_TO=https://coordinatore.example:7835
RUST_BACKUP_CHANNEL=pg-prod
RUST_BACKUP_SECRET_FILE=/etc/rust-backup/coordination.secret
RUST_BACKUP_HOST=pg-source.internal
RUST_BACKUP_USER=backup_readonly
RUST_BACKUP_PASSWORD=…
RUST_BACKUP_DATABASE=app
RUST_BACKUP_SSLMODE=require
```

**Docker** — `-e VARIABILE=valore` o `--env-file`; il segreto del trasporto
resta un file montato in sola lettura.

**Attenzione a variabili dimenticate nella shell.** `RUST_BACKUP_DATABASE`
esportata e poi scordata cambia il comportamento del comando successivo senza
che si veda nella riga digitata: nei dubbi, `env | grep RUST_BACKUP`.

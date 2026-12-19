# Kit di deploy con Docker Compose

Tre compose, uno per ruolo, ciascuno pensato per girare **sul proprio host**:

| Cartella | Host | Cosa fa |
|----------|------|---------|
| [`server/`](server/compose.yml) | un host raggiungibile da entrambi i lati | il coordinatore: accoppia sorgente e destinazione sullo stesso canale e fa da relay quando il percorso diretto UDP/QUIC non c'è |
| [`source/`](source/compose.yml) | l'host della sorgente | `postgres`, `mongodb`, `filesystem`, `s3` in ruolo **source**: leggono in sola lettura e trasmettono |
| [`destination/`](destination/compose.yml) | l'host della destinazione | gli stessi quattro moduli in ruolo **destination**: ripristinano e verificano rileggendo |

```text
  host sorgente                      host server                    host destinazione
 ┌──────────────────┐            ┌──────────────────┐            ┌──────────────────┐
 │ source/postgres  │──canale──▶ │                  │ ◀──canale──│ destination/...  │
 │ source/mongodb   │   (TCP)    │   coordinator    │   (TCP)    │                  │
 │ source/filesystem│            │   :7835 tcp+udp  │            │                  │
 │ source/s3        │◀ ─ ─ ─ ─ ─ percorso diretto UDP/QUIC, se riesce ─ ─ ─ ─ ─ ─ ─▶│
 └──────────────────┘            └──────────────────┘            └──────────────────┘
```

Ogni modulo è un servizio a sé con il proprio canale: si usa solo ciò che serve.
Nessun dato passa dal disco di un host: tutto viaggia in streaming.

`deploy/coordination/` è un'altra cosa: l'override TLS e il segreto del
[`compose.yml`](../compose.yml) alla radice della repository.

## Prerequisiti

- Linux con Docker Engine e **Compose ≥ 2.24** (`env_file` con `required: false`).
- Sorgente e destinazione usano la rete dell'host (`network_mode: host`): dentro
  i container `127.0.0.1` è l'host, e il percorso diretto UDP non attraversa il
  NAT di Docker.
- **La stessa release su tutti e tre gli host.** Una destinazione PostgreSQL
  può rifiutare il piano di un'altra release (`catalog_rendering`). `RB_IMAGE`
  è fissata a `ghcr.io/manprint/rust-backup:1.9.1`: conviene fissare sempre una
  versione, perché `latest` segue il ramo `main` e si sposta con esso. Per
  un'immagine costruita in proprio: `docker build -t rust-backup:local .` dalla
  radice, poi `RB_IMAGE=rust-backup:local` sui tre host.

## Due tipi di file di configurazione

Ogni cartella ha dei modelli `*.example` da copiare e compilare:

- **`.env`**: impostazioni del *compose* (immagine, indirizzo del coordinatore,
  file del segreto, canali, percorsi dell'host). Le variabili `RB_*` esistono
  solo qui.
- **`<modulo>.env`** (`server.env` sul server): impostazioni del *programma*,
  con i nomi `RUST_BACKUP_*` di
  [10 — Variabili d'ambiente](../docs/usage/10-variabili-ambiente.md). Qui va
  qualunque altra variabile del programma.

Una riga lasciata commentata vale come **non impostata**. Una riga vuota
(`RUST_BACKUP_DATABASE=`) invece passa una stringa vuota, che il programma non
tratta come assente: commentare, non svuotare.

I file compilati (`.env`, `*.env`, `*.secret`, `server/tls/*`) sono già in
`.gitignore`. Contengono password: `chmod 600`.

## 1. Server

```bash
cd deploy/server
cp .env.example .env                # RB_PORT, RB_SECRET_FILE
cp server.env.example server.env    # facoltativo: TLS, --max-conns, log
openssl rand -base64 48 > coordination.secret
sudo chown 65532:65532 coordination.secret && sudo chmod 400 coordination.secret
docker compose up -d
docker compose ps                   # healthy
```

- Aprire nel firewall `RB_PORT` in **TCP e UDP**, con lo stesso numero: i client
  usano la porta di `RB_SERVER` per entrambi. Senza UDP si perde solo il
  percorso diretto, il relay continua a funzionare.
- Il segreto va copiato **identico** sugli altri due host.
- **Proprietà dei file montati.** Compose (fuori da Swarm) monta segreti e
  certificati con proprietario e permessi dell'host e ignora `uid`/`mode`. I
  container non-root girano come UID 65532, da cui il `chown`.

### TLS

Senza TLS i dati che passano dal relay viaggiano **in chiaro**. Con il TLS:

1. Procurarsi un certificato di una **CA pubblica** (per esempio Let's Encrypt)
   per il nome con cui i client raggiungono il server. I client si fidano solo
   delle CA pubbliche incorporate nel binario (bundle Mozilla): un certificato
   autofirmato o di una CA privata viene rifiutato con `invalid peer
   certificate`.
2. Copiare la catena completa in `server/tls/tls.crt` e la chiave in
   `server/tls/tls.key`, leggibili dall'UID 65532.
3. In `server.env` togliere il commento a `RUST_BACKUP_TLS_CERT` e
   `RUST_BACKUP_TLS_KEY`, poi `docker compose up -d`.
4. Sui client: `RB_SERVER=https://nome-del-certificato:7835`.

`RUST_BACKUP_INSECURE=true` in un `<modulo>.env` salta la verifica del
certificato: solo per prove isolate.

## 2. Sorgente

```bash
cd deploy/source
cp .env.example .env                  # coordinatore, segreto, canali, moduli
cp postgres.env.example postgres.env  # un file per ogni modulo usato
cp ../server/coordination.secret .    # stesso segreto, sempre UID 65532
```

Nel `.env`:

- `RB_SERVER`, `RB_SECRET_FILE` e i canali `RB_CHANNEL_*` devono coincidere con
  quelli della destinazione. Un canale porta un solo trasferimento alla volta.
- `COMPOSE_PROFILES` elenca i moduli che `docker compose up` avvia.
- `RB_FS_ROOT` è il percorso **assoluto** della directory da copiare. Viene
  montata in sola lettura **allo stesso percorso**, così piano e log nominano la
  directory vera. Se non esiste il container non parte: non viene creata vuota.

Privilegi minimi per ogni backend:

- **PostgreSQL**: il ruolo in sola lettura di `postgres.env.example` (ricetta
  completa in [IMMUTABILITY.md](../docs/IMMUTABILITY.md)). Le tabelle con
  row-level security richiedono il proprietario, un superutente o `BYPASSRLS`.
- **MongoDB**: ruolo `read` sui database copiati, più `viewUser`/`viewRole`.
- **S3**: `s3:ListBucket` e `s3:GetObject`.

`RUST_BACKUP_DATABASE` è attivo per default. Commentandolo si copia **l'intero
cluster**. Quella copia include il database `postgres`, che esiste su ogni
server, quindi la destinazione deve usare un `--overwrite` confermato.

## 3. Destinazione

```bash
cd deploy/destination
cp .env.example .env
cp postgres.env.example postgres.env
cp ../server/coordination.secret .
```

- `RB_YES=true` accetta il piano senza prompt (`docker compose up` non ha un
  terminale). **Non conferma mai un overwrite.**
- `RB_FS_ROOT` dev'essere una directory **esistente e vuota**, montata allo
  stesso percorso dell'host.
- `RB_S3_CREATE_BUCKET=true` crea il bucket se manca.
- PostgreSQL vuole una connessione amministrativa (`RUST_BACKUP_ADMIN=true`).
  MongoDB vuole un utente che crea ed elimina collection e indici.

### Sovrascrivere una destinazione

Senza `--overwrite` una destinazione che contiene già i dati viene rifiutata al
preflight. Per sovrascrivere, in `<modulo>.env`:

```bash
RUST_BACKUP_OVERWRITE=true
RUST_BACKUP_CONFIRM_OVERWRITE=127.0.0.1:5432   # il nome della destinazione
```

Il nome da scrivere è quello che la conferma mostra:

| Modulo | Nome |
|--------|------|
| PostgreSQL | `host:porta` come in `postgres.env` |
| MongoDB | gli host `host:porta` della URI, separati da virgola, nell'ordine della URI (il nome SRV per `mongodb+srv`) |
| filesystem | `RB_FS_ROOT`, esattamente come nel `.env` |
| S3 | il bucket |

- Un nome diverso, o nessun nome senza terminale, ferma il modulo con exit `2`
  **prima** di aprire il trasporto: niente viene toccato.
- In alternativa si conferma a mano. `docker compose run --rm <modulo>` alloca
  un terminale: la destinazione mostra il riquadro *OVERWRITE — CONFIRM THE
  DESTINATION* (destinazione, sorgente, esito del preflight) e chiede di
  digitare il nome. Qualunque altra risposta annulla (exit `4` su entrambi i
  lati).

Dettagli: [02 — Trasporto](../docs/usage/02-trasporto.md#conferma-delloverwrite---overwrite).

### Ripristino best effort (pericoloso)

Quando una copia verificata non è ottenibile (per esempio una destinazione
PostgreSQL più vecchia della sorgente), in `<modulo>.env`:

```bash
RUST_BACKUP_DANGEROUS_SKIP_VERIFY=true
```

La destinazione ripristina tutto ciò che può, registra ogni fallimento e
prosegue, non rimuove nulla di ciò che ha scritto e non rilegge niente: il
modulo esce `0` con `status="unverified"` e un rapporto di ciò che è fallito.
**Non è una copia certificata.** Le guardie (un database, una collection o un
oggetto che esistono già, una root non vuota) rifiutano comunque il piano
senza `RUST_BACKUP_OVERWRITE`. La sorgente non cambia: va bene la stessa di
sempre, dalla 1.9.0. Dettagli:
[Ripristino best effort](../docs/usage/README.md#ripristino-best-effort---dangerous-skip-verify).

## Esecuzione

```bash
# un modulo: l'exit code è quello di rust-backup
docker compose run --rm postgres

# tutti i moduli di COMPOSE_PROFILES, in parallelo
docker compose up
docker compose ps -a          # exit code di ciascuno
```

- **`docker compose up` esce con 0 anche se un modulo fallisce.** Per script e
  cron usare `docker compose run --rm <modulo>`, uno per modulo.
  `--abort-on-container-failure` restituisce il codice giusto, ma interrompe
  gli altri trasferimenti.
- L'ordine di avvio non conta: ogni lato aspetta l'altro, fino a 10 minuti.
- Codici d'uscita: [11 — Codici di uscita](../docs/usage/11-codici-uscita.md).
  Un modulo è riuscito quando il log riporta `BACKUP VERIFIED` (sorgente) e
  `RESTORE VERIFIED` (destinazione).

Esempio cron, ogni notte alle 2, sorgente PostgreSQL:

```cron
0 2 * * * cd /opt/rust-backup/source && docker compose run --rm postgres >>/var/log/rust-backup-postgres.log 2>&1
```

La destinazione corrispondente va avviata nella stessa finestra di 10 minuti.

## Sicurezza dei container

Tutti i servizi girano con root filesystem in sola lettura, `cap_drop: ALL` e
`no-new-privileges`. PostgreSQL, MongoDB e S3 girano come utente non-root
65532 e senza capability. Il modulo filesystem richiede root, ma solo con le
capability indispensabili. Ognuna è stata tolta a turno su un albero con
proprietari estranei, setuid/setgid, device, hard link e file `0000`:

| Lato | Capability | Senza |
|------|------------|-------|
| sorgente | `DAC_READ_SEARCH` | non legge file e directory altrui, né il segreto |
| sorgente | `FOWNER` | `O_NOATIME` negato sulle voci altrui: analisi rifiutata, oppure gli atime della sorgente si spostano con `--allow-atime-updates` |
| destinazione | `CHOWN` | il preflight rifiuta il ripristino di uid/gid |
| destinazione | `DAC_OVERRIDE` | non scrive dentro le directory ripristinate in sola lettura |
| destinazione | `FOWNER` | `EPERM` su permessi e date delle voci di altri utenti |
| destinazione | `FSETID` | il bit setgid di un gruppo estraneo va perso: la verifica fallisce |
| destinazione | `MKNOD` | il preflight rifiuta i device node |

`RUST_BACKUP_NO_PRESERVE_OWNERSHIP=true` rinuncia al ripristino di uid/gid: i
file restano di root.

## Errori frequenti

| Sintomo | Causa e rimedio |
|---------|-----------------|
| `required variable RB_SERVER is missing a value` | manca il `.env`, o `RB_SERVER` non è impostata |
| `failed to read secret file /run/secrets/coordination: Permission denied` | il segreto non è leggibile dall'UID 65532: `chown 65532:65532` |
| `bind source path does not exist: /RB_FS_ROOT-is-not-set` | `RB_FS_ROOT` non è impostata nel `.env`, oppure la directory non esiste |
| `invalid peer certificate` | il certificato del server non è di una CA pubblica, o il suo nome non è quello di `RB_SERVER` |
| `--overwrite without a terminal to confirm it` | manca `RUST_BACKUP_CONFIRM_OVERWRITE`, oppure usare `docker compose run` e digitarlo |
| `'postgres' already exists (use --overwrite to replace)` | copia dell'intero cluster: impostare `RUST_BACKUP_DATABASE` sulla sorgente, oppure confermare l'overwrite sulla destinazione |
| `destination root must be absent or empty` | `RB_FS_ROOT` della destinazione contiene già dei file: svuotarla, o confermare l'overwrite |
| il percorso diretto non si stabilisce | UDP chiuso tra gli host o sul server: il trasferimento prosegue sul relay |

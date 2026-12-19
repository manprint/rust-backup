# 09 — Docker e Docker Compose

L'immagine contiene **lo stesso binario** della distribuzione nativa: serve sia
come server di coordinamento sia come client sorgente/destinazione. È
pubblicata per `linux/amd64` e `linux/arm64`.

## Caso minimal

```bash
docker run --rm -p 7835:7835/tcp -p 7835:7835/udp ghcr.io/manprint/rust-backup:latest
```

Il comando predefinito dell'immagine è già il server di coordinamento su
`0.0.0.0:7835`. Per usarla come client basta appendere i soliti argomenti:

```bash
docker run --rm --network host ghcr.io/manprint/rust-backup:latest \
  filesystem source --to 127.0.0.1:7835 --channel demo --root /source
```

## Come è fatta l'immagine

| Caratteristica | Valore |
|----------------|--------|
| Registro | `ghcr.io/manprint/rust-backup` |
| Entrypoint | `rust-backup` (gli argomenti del `docker run` sono quelli della CLI) |
| Comando predefinito | `server --bind-addr 0.0.0.0 --control-port 7835` |
| Utente | non-root, UID/GID `65532` |
| Porte dichiarate | `7835/tcp`, `7835/udp` |
| Healthcheck | verifica che la porta 7835 risponda |
| Base | `debian:bookworm-slim` con sole `ca-certificates` e `netcat-openbsd` |

Tag disponibili:

| Tag | Contenuto |
|-----|-----------|
| `latest` | ultimo commit del ramo `main` |
| `dev` | ultimo commit del ramo `dev` |
| `1.9.0`, `1.9` | rilascio corrispondente al tag `v1.9.0` (`1.9` segue l'ultimo 1.9.x) |
| `v1.9.0` | il tag Git così com'è |
| `sha-<commit>` | build di un commit specifico |

In produzione fissare una versione (`1.9.0`): `latest` e `dev` si spostano con
i rispettivi rami. Sorgente e destinazione devono girare la stessa release.

```bash
docker pull ghcr.io/manprint/rust-backup:latest
docker run --rm ghcr.io/manprint/rust-backup:latest --version
```

## Server con Docker Compose

Il file [compose.yml](../../compose.yml) della repository avvia il coordinatore
con filesystem in sola lettura, `cap_drop: ALL`, `no-new-privileges` e il
segreto montato come Docker secret.

```bash
openssl rand -base64 48 > deploy/coordination/coordination.secret
chmod 600 deploy/coordination/coordination.secret

docker compose pull
docker compose up -d coordinator
docker compose ps
docker compose logs -f coordinator
```

Variabili lette da `compose.yml`:

| Variabile | Default | Effetto |
|-----------|---------|---------|
| `RUST_BACKUP_IMAGE` | `ghcr.io/manprint/rust-backup:latest` | immagine da eseguire |
| `RUST_BACKUP_CONTROL_PORT` | `7835` | **solo la porta TCP pubblicata sull'host.** Dentro il container il server ascolta sempre su 7835, perché il `command` passa `--control-port 7835` letterale. I client si collegano alla porta pubblicata |
| `RUST_BACKUP_UDP_PORT` | `7835` | porta UDP pubblicata sull'host, stesso significato di sola mappatura |
| `RUST_BACKUP_MAX_CONNS` | `256` | passata come `--max-conns`: questa cambia davvero il comportamento del server |
| `RUST_BACKUP_RELAY_MAX_RATE` | `0` | passata come `--relay-max-rate` (MB/s decimali, `0` = illimitato): tetto globale al traffico relayato; il percorso diretto non è mai limitato |
| `RUST_BACKUP_UDP` | `true` | passata come `--udp` |
| `RUST_BACKUP_SECRET_FILE` | `./deploy/coordination/coordination.secret` | percorso host del file montato come Docker secret |
| `RUST_BACKUP_VERSION` | `dev` | build arg inciso nell'immagine (solo con `docker compose build`) |
| `RUST_BACKUP_VCS_REF` | `local` | build arg inciso nell'immagine (solo con `docker compose build`) |

Esempio di override:

```bash
RUST_BACKUP_IMAGE=ghcr.io/manprint/rust-backup:dev \
RUST_BACKUP_CONTROL_PORT=17835 \
RUST_BACKUP_UDP_PORT=17835 \
RUST_BACKUP_MAX_CONNS=1024 \
docker compose up -d
```

### TLS

Mettere `tls.crt` e `tls.key` in `deploy/coordination/tls/` e applicare
l'override:

```bash
docker compose -f compose.yml -f deploy/coordination/compose.tls.yml up -d
```

I client useranno `--to https://coordinatore.example:7835`. Un reverse proxy può
terminare il TLS del TCP, ma la porta UDP 7835 deve arrivare direttamente al
coordinatore se il percorso QUIC è abilitato.

## Kit di deploy: server, sorgente, destinazione

[`deploy/`](../../deploy/README.md) contiene tre compose, ciascuno per il
proprio host:

- `deploy/server/compose.yml`: il coordinatore;
- `deploy/source/compose.yml`: i quattro moduli in ruolo sorgente (`postgres`,
  `mongodb`, `filesystem`, `s3`), un servizio e un canale per modulo;
- `deploy/destination/compose.yml`: gli stessi moduli in ruolo destinazione.

Ogni cartella ha due tipi di modello da copiare. `.env.example` contiene le
impostazioni del compose: immagine, coordinatore, segreto, canali, percorsi
dell'host. I file `<modulo>.env.example` contengono le variabili
`RUST_BACKUP_*` del programma, dove si commenta ciò che non serve: una
variabile vuota non vale come assente.

Regole del kit:

- sorgente e destinazione usano la rete dell'host;
- la directory del modulo filesystem è montata **allo stesso percorso**
  dell'host, così piano e conferma dell'overwrite nominano la directory vera;
- il modulo filesystem gira come root, ma con le sole capability necessarie
  (sorgente `DAC_READ_SEARCH`, `FOWNER`; destinazione `CHOWN`, `DAC_OVERRIDE`,
  `FOWNER`, `FSETID`, `MKNOD`);
- gli altri moduli girano come UID 65532 senza capability.

```bash
cd deploy/destination
docker compose run --rm postgres   # un modulo: exit code di rust-backup
docker compose up                  # i moduli di COMPOSE_PROFILES
```

`docker compose up` esce con `0` anche quando un modulo fallisce: negli script
usare `docker compose run --rm <modulo>`. Anche quel `0` va letto: con
`RUST_BACKUP_DANGEROUS_SKIP_VERIFY=true` in `<modulo>.env` il ripristino è best
effort e la copia **non è verificata** (`status="unverified"`; vedi
[Ripristino best effort](README.md#ripristino-best-effort---dangerous-skip-verify)).
La guida completa (TLS, privilegi, conferma dell'overwrite, ripristino best
effort, errori frequenti) è in [deploy/README.md](../../deploy/README.md).

## Client in container: le tre cose da ricordare

1. **Rete.** `--network host` è il modo più semplice perché il client raggiunga
   sia il coordinatore sia i backend locali. In alternativa vanno pubblicate o
   instradate esplicitamente le porte.
2. **Dati.** Il container vede solo ciò che gli si monta: la sorgente in sola
   lettura, la destinazione in scrittura. Il valore di `--root` è il percorso
   **dentro** il container: montare allo stesso percorso dell'host
   (`-v /srv/data:/srv/data:ro`), così piano e conferma dell'overwrite
   nominano la directory vera.
3. **Segreti.** Password e chiavi si passano con `-e VARIABILE=...` (o
   `--env-file`), il segreto del trasporto come file montato in sola lettura.

### Filesystem: privilegi in container

L'immagine gira come UID 65532. Su un albero di altri utenti la sorgente non
potrebbe leggere tutto né aprire i file con `O_NOATIME`, e si fermerebbe per
non alterarne l'access time. La destinazione non potrebbe assegnare uid/gid
arbitrari. Entrambi i lati girano quindi come root, con le sole capability
necessarie:

```bash
IMAGE=ghcr.io/manprint/rust-backup:1.9.0
SECRET=/etc/rust-backup/coordination.secret

# sorgente: leggere tutto (DAC_READ_SEARCH) senza toccare l'atime (FOWNER)
docker run --rm --network host --user 0:0 \
  --cap-drop ALL --cap-add DAC_READ_SEARCH --cap-add FOWNER \
  -v "$SECRET:/run/secrets/coordinator:ro" \
  -v /srv/data:/srv/data:ro \
  "$IMAGE" filesystem source --to 127.0.0.1:7835 --channel fs-prod \
  --secret-file /run/secrets/coordinator --carriers 4 --root /srv/data

# destinazione: uid/gid esatti, setuid/setgid e device node
docker run --rm --network host --user 0:0 \
  --cap-drop ALL --cap-add CHOWN --cap-add DAC_OVERRIDE --cap-add FOWNER \
  --cap-add FSETID --cap-add MKNOD \
  -v "$SECRET:/run/secrets/coordinator:ro" \
  -v /srv/restore:/srv/restore \
  "$IMAGE" filesystem destination --to 127.0.0.1:7835 --channel fs-prod \
  --secret-file /run/secrets/coordinator --carriers 4 --root /srv/restore --yes
```

Ogni capability è stata verificata togliendola: senza, la copia fallisce o non
è fedele.

In alternativa, restare non-root e accettare il contratto ridotto con
`--no-preserve-ownership`.

### Database e oggetti

```bash
# PostgreSQL
docker run --rm --network host \
  -e RUST_BACKUP_PASSWORD="$SOURCE_PG_PASSWORD" \
  "$IMAGE" postgres source --to 127.0.0.1:7835 --channel pg \
  --host 127.0.0.1 --user backup_readonly --database app

# MongoDB
docker run --rm --network host \
  -e RUST_BACKUP_URI="mongodb://backup_readonly:pw@127.0.0.1:27017/?authSource=admin" \
  "$IMAGE" mongodb source --to 127.0.0.1:7835 --channel mg --database app

# S3 / MinIO
docker run --rm --network host \
  -e RUST_BACKUP_ACCESS_KEY=minioadmin -e RUST_BACKUP_SECRET_KEY="$MINIO_PASSWORD" \
  "$IMAGE" s3 source --to 127.0.0.1:7835 --channel s3 \
  --endpoint http://127.0.0.1:9000 --path-style --bucket sorgente
```

### Sessioni YAML in container

```bash
docker run --rm --network host \
  -v /secure/path/sessione.yml:/etc/rust-backup/sessione.yml:ro \
  -v /srv/data:/srv/data:ro \
  "$IMAGE" run --config /etc/rust-backup/sessione.yml
```

I percorsi dentro il file devono essere quelli visti dal container.

## Errori frequenti

| Sintomo | Causa e rimedio |
|---------|-----------------|
| il client non raggiunge il coordinatore | manca `--network host` o la porta non è pubblicata; dentro un container `127.0.0.1` è il container stesso |
| `--root` punta a una directory vuota | il volume non è montato, o è montato in un percorso diverso da quello passato a `--root` |
| preflight `ownership` fallito sulla destinazione | container non-root: usare `--user 0:0` con le capability sopra, oppure `--no-preserve-ownership` |
| la sorgente filesystem si ferma con `cannot open … without updating its access time` | container non-root su un albero di altri utenti: `--user 0:0` con `DAC_READ_SEARCH` e `FOWNER`, oppure `--allow-atime-updates` |
| permission denied sul file del segreto | il file montato deve essere leggibile dall'UID 65532 (o dall'utente scelto con `--user`) |
| il percorso diretto QUIC non si stabilisce | la porta UDP non è pubblicata; il trasferimento prosegue comunque sul relay |

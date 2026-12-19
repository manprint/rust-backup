# Guida d'uso di `rust-backup`

Questa cartella è **l'unica fonte di verità** per l'utilizzo di `rust-backup`.
Ogni funzionalità ha il suo file, ogni file inizia con il **caso minimal** —
il minimo indispensabile per far girare quella modalità — e prosegue con tutte
le modalità operative, tutti i flag e il significato di ogni flag.

I documenti in `docs/modules/` descrivono la *fedeltà* di ciascun modulo (cosa
viene copiato, cosa viene rifiutato); i documenti in `docs/plans/` sono storia
di progetto. Per l'uso quotidiano vale quello che c'è qui.

## Caso minimal (giro completo in tre comandi)

Tre processi, una macchina sola, nessun segreto, nessun TLS: serve solo a
vedere il meccanismo funzionare.

```bash
# 1) server di coordinamento (terminale 1)
rust-backup server

# 2) sorgente: legge /srv/data in sola lettura e attende il destinatario (terminale 2)
rust-backup filesystem source --to 127.0.0.1:7835 --channel demo --root /srv/data

# 3) destinazione: ripristina in /srv/restore senza chiedere conferma (terminale 3)
rust-backup filesystem destination --to 127.0.0.1:7835 --channel demo --root /srv/restore --yes
```

Il trasferimento è finito bene solo se compaiono entrambe queste righe, con lo
stesso BLAKE3, e l'exit code è `0`:

```text
BACKUP VERIFIED: source unchanged; destination read-back matches   items=2 bytes=100005 blake3=64a7…
RESTORE VERIFIED: persisted destination matches source             items=2 bytes=100005 blake3=64a7…
done: items 2/2  97.66 KiB/97.66 KiB  (100.0%)  8.86 KiB/s average, 11s in total  status="verified"
```

Il caso minimal presume che `/srv/data` sia dell'utente che esegue la
sorgente: su file di altri utenti la sorgente si ferma invece di alterarne
l'access time, e servono root o `--allow-atime-updates` (vedi
[05 — Access time](05-filesystem.md#access-time-e-o_noatime)).

## Indice

| Documento | Contenuto |
|-----------|-----------|
| [01 — Server di coordinamento](01-server.md) | avvio del server, TLS, `--max-conns`, systemd, container |
| [02 — Trasporto](02-trasporto.md) | flag comuni a tutti i moduli: `--to`, `--channel`, secret, carriers, UDP/QUIC, rate limit |
| [03 — PostgreSQL](03-postgres.md) | backup/restore cluster PostgreSQL 10+ |
| [04 — MongoDB](04-mongodb.md) | backup/restore MongoDB 4–9 |
| [05 — Filesystem](05-filesystem.md) | backup/restore alberi POSIX, permessi e ownership |
| [06 — S3 / MinIO](06-s3.md) | backup/restore bucket S3-compatibili |
| [07 — Sessioni YAML](07-sessioni-yaml.md) | `rust-backup run --config`, schema completo del file |
| [08 — Dry-run `plan`](08-plan.md) | analisi della sorgente senza trasferire nulla |
| [09 — Docker e Compose](09-docker.md) | uso dell'immagine per server e client; kit di deploy in [`deploy/`](../../deploy/README.md) |
| [10 — Variabili d'ambiente](10-variabili-ambiente.md) | mappa completa flag ⇄ variabile, e le variabili senza flag |
| [11 — Codici di uscita e diagnostica](11-codici-uscita.md) | significato degli exit code ed errori frequenti |

## Come funziona, in due paragrafi

`rust-backup` non produce un archivio. Mette in comunicazione **due processi** —
una *sorgente* (sola lettura) e una *destinazione* (scrittura) — attraverso un
**server di coordinamento** che li fa incontrare su un `--channel` e poi fa da
relay TCP; se la rete lo permette i due lati si promuovono a un percorso diretto
UDP/QUIC e il relay resta come fallback. Nessun dato tocca il disco come file
temporaneo: i chunk (≤ 1 MiB) vanno da backend a socket a backend, e la
destinazione lenta rallenta direttamente la lettura della sorgente.

La sorgente analizza il backend e produce un **piano autosufficiente**; la
destinazione lo valida (preflight), chiede conferma (o la salta con `--yes`;
un `--overwrite` si conferma invece solo scrivendo il nome della destinazione),
applica, poi **rilegge dal backend** ciò che ha scritto e ricalcola i BLAKE3 per
oggetto e del payload completo. Solo quando la destinazione ha dimostrato la
rilettura e la sorgente ha ridimostrato la propria immutabilità l'exit code è
`0`. Qualsiasi altra cosa è un fallimento con exit code diverso da zero — mai
un "backup parziale certificato". L'unica eccezione la chiede esplicitamente
l'operatore della destinazione con `--dangerous-skip-verify`: un ripristino
*best effort*, mai verificato, che chiude con `0` e `status="unverified"`
(vedi [Ripristino best effort](#ripristino-best-effort---dangerous-skip-verify)).

## I tre comandi e le due parti

```text
rust-backup server [OPZIONI]                        il servizio di rendezvous/relay
rust-backup <modulo> source      [PARAMETRI]        lato sorgente (sola lettura)
rust-backup <modulo> destination [PARAMETRI]        lato destinazione (ripristino)
rust-backup run --config sessione.yml               più target in una sessione
rust-backup plan <modulo> [PARAMETRI]               dry-run: stampa solo il piano
```

`<modulo>` ∈ `postgres` | `mongodb` | `filesystem` | `s3`.

Regole operative che valgono sempre:

- **Sorgente e destinazione devono concordare su `--to`, `--channel` e secret.**
  Canali diversi non si incontrano; secret diversi falliscono l'autenticazione.
- **Si avvia prima la sorgente**: registra il canale e attende. La destinazione
  che arriva su un canale libero attende a sua volta, ma tenere l'ordine rende i
  log leggibili.
- **Un canale ospita un trasferimento alla volta.** Per più trasferimenti in
  parallelo servono `--channel` diversi.
- **La sorgente non viene mai modificata.** È l'invariante centrale del
  programma: la sua impronta viene verificata prima e dopo ogni esecuzione,
  comprese quelle fallite, e una deriva chiude con exit code `6`. Due casi
  non hanno la seconda impronta. `--hot-backup` (tutti i moduli, su richiesta
  esplicita di entrambi i lati) copia una sorgente in linea senza audit: gli
  elementi cambiati durante la lettura (S3, filesystem) vengono saltati e
  contati invece di far fallire la copia.
  Un'interruzione con `SIGINT`/`SIGTERM` chiude subito: quella corsa non
  certifica nulla, nemmeno l'immutabilità della sorgente.
  `--dangerous-skip-verify` non cambia nulla di tutto questo: riguarda solo la
  destinazione, e la sorgente resta in sola lettura e sottoposta all'audit.
- **Solo `status="verified"` è una copia certificata.** Un exit code `0` con
  `status="unverified"` (solo con `--dangerous-skip-verify`) dice che la corsa
  è arrivata alla fine, non che la copia è completa né corretta.

## Precedenza della configurazione

Dalla più forte alla più debole: **CLI > variabili d'ambiente > YAML**.

Ogni flag ha la sua variabile `RUST_BACKUP_<NOME_IN_MAIUSCOLO>` (`--auth-db` →
`RUST_BACKUP_AUTH_DB`). Le uniche eccezioni sono `-v/--verbose`, `-P/--param` e
`--no-udp`. Un flag non passato "cade" sulla variabile d'ambiente e poi sul
valore YAML di `--config`; solo se manca ovunque vale il default interno.
Vale per i comandi di modulo e per `plan`. `rust-backup run --config` invece
legge i target **solo dal file**: le variabili dei target non si applicano.
Dettagli in [10 — Variabili d'ambiente](10-variabili-ambiente.md).

## Le credenziali vanno nell'ambiente, non nella riga di comando

Su Linux `/proc/<pid>/cmdline` è leggibile da chiunque, mentre
`/proc/<pid>/environ` è leggibile solo dal proprietario del processo. Password,
URI MongoDB e chiavi S3 passate come flag restano visibili a ogni utente locale
per tutta la durata del trasferimento.

```bash
# NO
rust-backup postgres source … --password 'S3gr3t0'

# SÌ
RUST_BACKUP_PASSWORD='S3gr3t0' rust-backup postgres source …
```

Per il segreto del trasporto esiste anche `--secret-file`, che è la forma
preferibile: il file viene letto, ripulito dal newline finale e rifiutato se
vuoto.

## Interruzione di un'esecuzione

`SIGINT` (Ctrl-C) e `SIGTERM` interrompono in modo pulito: l'elemento in scrittura
sulla destinazione viene rimosso (per postgres e mongodb: i database e le
collection creati dal ripristino, con attesa massima di 30 s; un secondo segnale
esce subito), nessuna riga `VERIFIED` viene stampata e il comando esce con errore.
Un ripristino best effort (`--dangerous-skip-verify`) si ferma allo stesso modo
ma **non rimuove nulla** di ciò che ha scritto: lo dice nel messaggio finale
(`removed nothing it wrote: the destination keeps an INCOMPLETE copy`) e stampa
il rapporto dei fallimenti (`run STOPPED`). Sul lato
sorgente l'esecuzione si chiude subito, senza ricalcolare l'impronta: una corsa
interrotta non certifica l'immutabilità della sorgente. `SIGKILL` non lascia eseguire nessuna pulizia; in quel
caso la destinazione "sporca" viene rifiutata alla corsa successiva (per il
filesystem: la root di destinazione deve essere assente o vuota).

## Verbosità e log

I log vanno su **stderr** (`stdout` resta libero per la stampa del piano di
`plan`). `-v` porta il livello a `debug`, `-vv` a `trace`; `RUST_LOG` ha la
precedenza su entrambi e accetta la sintassi dei filtri `tracing`
(`RUST_LOG=rb_transport=debug,info`). Per tutta l'esecuzione, ogni 5 secondi,
viene emessa una riga di avanzamento che inizia con la **fase** in corso e
termina con da quanto tempo vi si trova (`… 1m45s in this stage`):

| fase | lato | cosa riporta |
|---|---|---|
| `connecting:` | entrambi | collegamento al coordinatore; sulla destinazione nomina il passo: `opening the plan stream to the source`, poi `plan stream open; waiting for the source's plan` (la sorgente lo invia dopo audit e analisi) |
| `audit:` | sorgente | impronta per il controllo di immutabilità (prima e dopo la copia; mai con `--hot-backup`) |
| `analyze:` | sorgente | lettura della sorgente e costruzione del piano |
| `handshake:` | sorgente | due passi distinti: `plan ready; waiting for the destination to connect to the channel and open the plan stream` (la destinazione non si è ancora agganciata; in un'esecuzione a segmenti: `run laid out (N segments); waiting for the destination to connect to the channel and open the plan stream of segment k/N`, perché lì il piano di ogni segmento si costruisce solo dopo che la destinazione si è agganciata; per S3, dalla 1.7.0, `segment k/? is cut from the source as it is listed; waiting for the destination …`) e `plan sent; waiting for the destination's preflight checks and decision`. Ognuno dei due attende al massimo `RUST_BACKUP_PLAN_TIMEOUT` (600 s), poi il target fallisce con il motivo |
| `preflight:` | destinazione | controlli del piano sulla destinazione |
| `confirm:` | destinazione | il prompt di conferma è aperto (`Proceed with restore? [yes/no]`, o il nome della destinazione da scrivere per un overwrite): nessun'altra riga di avanzamento finché l'operatore non risponde, per non coprire la domanda. La sorgente intanto mostra `destination: confirm: …` |
| `transfer:` | entrambi | `items 42/1462  878.80 KiB/~1.41 GiB  (0.1%)  25.11 KiB/s`: il totale con `~` è la **stima** del piano (PostgreSQL la calcola dalle dimensioni su disco, spesso maggiori del flusso reale), la velocità è quella degli ultimi 5 secondi. In un'esecuzione S3 a segmenti progressiva, prima dell'ultimo segmento i totali sono quelli noti finora e finiscono con `+` (`items 61234/100000+`), e il segmento è `[segment k/?]` |
| `finalize:` | destinazione | lavoro dopo i dati, per i moduli che lo hanno: su PostgreSQL indici, vincoli e `REFRESH` delle viste materializzate, `step 120/7800` |
| `verify:` | destinazione | rilettura di quanto scritto: prima il confronto del catalogo, poi `items 384/1462  170.45 MiB/1.03 GiB  (16.4%)` sui byte effettivi. Con `--dangerous-skip-verify` non c'è rilettura: la fase dura un istante |
| `waiting:` | sorgente | payload inviato, in attesa del verdetto della destinazione; la riga riporta anche la fase della destinazione: `waiting: payload sent (2 items, 952.72 MiB), 7s in this stage; destination: verify: reading the restored tables back, items 0/2  619.00 MiB/952.72 MiB  (65.0%) …` |

Alla fine della fase `transfer:` il totale stimato viene sostituito da quello
reale. L'ultima riga dice `done:` (con la velocità media e la durata totale) o
`failed during <fase> after <durata>: <motivo>`. Il campo `status=` vale
`verified`, `unverified` (ripristino best effort arrivato alla fine) o `failed`. L'etichetta di ogni riga nomina
modulo, ruolo e canale (`target_label=filesystem/Source channel=fiera-fs`).

L'aggancio lascia una riga `INFO` per ogni passo, così un canale che non si
aggancia dice dove si è fermato:

```text
registered as the source of the channel; the destination can connect now channel=fiera-fs   (sorgente)
connected to the coordinator; waiting for the source of the channel to register (up to 10 minutes)   (destinazione)
the source of the channel is registered; pairing with it                     (destinazione)
stream to the source opened through the coordinator relay                    (destinazione)
waiting for the destination to open the plan stream                          (sorgente)
stream from the destination accepted through the coordinator relay          (sorgente)
destination connected; sending the plan                                      (sorgente)
```

In una sessione `run` con più target falliti, il messaggio finale li elenca
**tutti**, uno per riga (`N target(s) failed:` seguito da `  - target 2
(filesystem/Destination): …`); il codice di uscita resta quello del più grave.
Il coordinatore registra a livello `WARN` perché un flusso inoltrato si è
chiuso (`relayed stream ended: …`).

Un preflight fallito nomina i controlli falliti su **entrambi** i peer, per
esempio sulla destinazione `preflight failed: database:synclinic: 'synclinic'
already exists (use --overwrite to replace)` e sulla sorgente `plan rejected:
destination preflight failed: database:synclinic: …`.

## Ripristino best effort (`--dangerous-skip-verify`)

> **Pericoloso.** La destinazione **non verifica nulla** e non si ferma sugli
> errori: la copia può essere incompleta e incoerente, e nessuna riga lo
> certifica. Serve quando una copia certificata non è ottenibile (una
> destinazione più vecchia della sorgente, oggetti che la destinazione rifiuta,
> permessi parziali) e una copia *il più completa possibile* vale più di
> nessuna copia. Non è una modalità veloce di backup: per quella non esiste
> scorciatoia alla verifica.

`--dangerous-skip-verify[=bool]` (variabile `RUST_BACKUP_DANGEROUS_SKIP_VERIFY`,
nel YAML `dangerous_skip_verify: true` fra i parametri della destinazione) vale
per tutti e quattro i moduli ed è un parametro **della sola destinazione**: la
decide chi riceve. Passato alla sorgente viene ignorato, con un `WARN` che lo
dice.

```bash
rust-backup postgres destination --to coord:7835 --channel prod-pg \
  --host 127.0.0.1 --user postgres --admin --yes --dangerous-skip-verify
```

| | Ripristino normale | Con `--dangerous-skip-verify` |
|---|---|---|
| Controllo di preflight fallito | rifiuta il piano (exit `3`) | registrato, il ripristino prosegue — tranne le *guardie* qui sotto |
| Errore durante il ripristino (un'istruzione, un documento, un file, un oggetto che la destinazione rifiuta) | ferma il ripristino | registrato in una riga `ERROR`, il ripristino prosegue con il passo o l'elemento successivo |
| Ripristino non certificato | i database, le collection e il file parziale creati dalla corsa vengono rimossi | **nulla** di ciò che la corsa ha scritto viene rimosso: né a fine corsa, né dopo un errore, né su interruzione |
| Rilettura | la destinazione rilegge tutto e ricalcola i BLAKE3 | nessuna rilettura |
| Esito | `RESTORE VERIFIED`, exit `0`, `status="verified"` | `RESTORE COMPLETED — NOT VERIFIED`, rapporto dei fallimenti, exit `0`, `status="unverified"` |

Cosa **non** cambia:

- **La sorgente.** Resta in sola lettura, con le stesse connessioni e gli stessi
  privilegi, e viene sottoposta all'audit di immutabilità prima e dopo come in
  ogni altra corsa: una sorgente cambiata chiude comunque con exit `6`. L'unica
  concessione è verso un elemento che la sorgente non riesce a leggere (un file
  illeggibile in un backup a caldo, un oggetto S3 sparito): invece di fermarsi lo
  salta e lo dice, e la destinazione lo registra.
- **Le guardie.** I controlli che proteggono ciò che la destinazione contiene
  già rifiutano il piano anche in best effort, prima di scrivere un solo byte
  (exit `3`): un database esistente (PostgreSQL), una collection esistente o un
  namespace di sistema (MongoDB), una root non vuota (filesystem), un bucket
  assente, una policy o un oggetto già presenti (S3). Solo `--overwrite`
  (confermato) li autorizza, e cancella esattamente ciò che ha sempre
  cancellato, prima del primo byte del payload.
- **I fallimenti che impediscono di proseguire.** Il canale verso la sorgente
  perso (sorgente caduta, rete), il backend di destinazione che non risponde più
  (connessione persa dove il modulo non può riaprirla), l'interruzione
  dell'operatore: la corsa si ferma con exit diverso da zero, stampa
  `best-effort restore (--dangerous-skip-verify) STOPPED` e il rapporto con
  `run STOPPED`, e **tiene** tutto ciò che ha scritto.

Un piano a caldo (`--hot-backup` sulla sorgente) è accettato anche senza
`--hot-backup` sulla destinazione: il ripristino è comunque best effort.

### Cosa stampa

Prima della conferma la destinazione elenca i controlli falliti con `(going on:
--dangerous-skip-verify)` e avverte:

```text
WARN FAILED: destination major 13 vs source major 16 (need destination ≥ source) (going on: --dangerous-skip-verify) check=server_version
WARN DANGEROUS: --dangerous-skip-verify: this restore is best effort. Each failure is recorded and gone past, nothing it writes is removed, nothing is read back, and the copy will be reported NOT VERIFIED; the source stays read only
```

Ogni fallimento compare subito in una riga `ERROR`, e di nuovo nel rapporto
finale:

```text
ERROR best-effort restore (--dangerous-skip-verify), going on: apply DDL: CREATE TABLE "public"."ranges" (…): ERROR 42704: type "int4multirange" does not exist
WARN RESTORE COMPLETED — NOT VERIFIED (--dangerous-skip-verify): restored best effort, nothing was read back items=4 bytes=4195868 skipped=0 failures=12
==========================================================================
  BEST-EFFORT RESTORE REPORT (--dangerous-skip-verify): run completed, NOT VERIFIED
==========================================================================
  12 failure(s) recorded; the restore went on past each of them, and kept
  everything it wrote. What failed:
     1. preflight check server_version: destination major 13 vs source major 16 (need destination ≥ source)
     …
     7. table "public"."ranges": [Apply] the table is not on the destination as the plan has it: …
     …
==========================================================================
done: items 4/4  4.00 MiB/4.00 MiB  (100.0%)  10.02 MiB/s average, 0s in total  status="unverified"
```

La sorgente avverte all'inizio e riceve il rapporto della destinazione:

```text
WARN the destination restores best effort (--dangerous-skip-verify): it reads nothing back and goes on past every failure; the copy will NOT be verified. The source is read only, and audited as in any other run
WARN BACKUP COMPLETED — NOT VERIFIED: source unchanged; the destination restored best effort (--dangerous-skip-verify) and read nothing back items=4 bytes=4195868 skipped=0 failures=12
WARN failed: apply DDL: CREATE TABLE "public"."ranges" (…): ERROR 42704: type "int4multirange" does not exist
done: items 4/4  4.00 MiB/4.00 MiB  (100.0%)  2.85 MiB/s average, 1s in total  status="unverified"
```

Il rapporto della destinazione elenca fino a 1000 fallimenti (gli altri sono
contati, e ognuno ha avuto la sua riga `ERROR` quando è avvenuto); la sorgente
ne riceve fino a 100. Cosa registra ciascun modulo: [PostgreSQL](03-postgres.md#ripristino-best-effort---dangerous-skip-verify),
[MongoDB](04-mongodb.md#ripristino-best-effort---dangerous-skip-verify),
[filesystem](05-filesystem.md#ripristino-best-effort---dangerous-skip-verify),
[S3](06-s3.md#ripristino-best-effort---dangerous-skip-verify).

### Compatibilità e sessioni

- Serve una **sorgente 1.9.0 o successiva**: una più vecchia riporterebbe la
  copia come verificata, e la destinazione rifiuta il piano (exit `4`: `this
  destination restores best effort (--dangerous-skip-verify), which the source
  does not support`). Una destinazione più vecchia non conosce il flag (exit
  `2`).
- In una sessione `rust-backup run` il target best effort arrivato alla fine
  conta come riuscito (non scatta `fail_fast`) e il riepilogo lo mostra come
  `done, NOT VERIFIED (--dangerous-skip-verify: see its report)`.
- `--keep-uncertified` (PostgreSQL) non serve: in best effort nulla viene
  rimosso comunque.

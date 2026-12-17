# 02 — Trasporto: i flag comuni a tutti i moduli

Tutto quello che sta in questa pagina vale identico per `postgres`, `mongodb`,
`filesystem` e `s3`, sia sul lato `source` sia sul lato `destination`. I
parametri specifici del backend sono nelle pagine dei singoli moduli.

## Caso minimal

Il minimo indispensabile del trasporto sono **due** flag, uguali sui due lati:

```bash
rust-backup <modulo> source      --to 127.0.0.1:7835 --channel demo  [PARAMETRI MODULO]
rust-backup <modulo> destination --to 127.0.0.1:7835 --channel demo  [PARAMETRI MODULO] --yes
```

Se il server è stato avviato con un segreto, diventano tre:
`--secret-file /run/secrets/rb`.

## Tutti i flag di trasporto

| Flag | Variabile | Default | A cosa serve |
|------|-----------|---------|--------------|
| `--to <host:porta>` | `RUST_BACKUP_TO` | — (obbligatorio) | indirizzo del server di coordinamento. Un prefisso `https://` attiva il TLS lato client, `http://` lo esclude esplicitamente. Indicare sempre la porta |
| `--channel <id>` | `RUST_BACKUP_CHANNEL` | — (obbligatorio) | identificativo del rendezvous. Sorgente e destinazione si incontrano solo se è identico. Un canale = un trasferimento alla volta |
| `--secret <stringa>` | `RUST_BACKUP_SECRET` | nessuno | segreto condiviso HMAC; deve coincidere con quello del server. Da preferire in variabile d'ambiente o file |
| `--secret-file <file>` | `RUST_BACKUP_SECRET_FILE` | nessuno | stesso segreto letto da file (newline finale ignorato, file vuoto = errore). Esclusivo rispetto a `--secret` |
| `--carriers <n>` | `RUST_BACKUP_CARRIERS` | `1` | numero di flussi dati paralleli **richiesti**, intervallo `1..=32`. Il valore effettivo è negoziato (vedi sotto) |
| `--udp[=true\|false]` | `RUST_BACKUP_UDP` | `true` | tenta il percorso diretto UDP/QUIC; in caso di fallimento si usa il relay senza interrompere nulla |
| `--no-udp` | — | — | negazione esplicita di `--udp`: forza il solo relay. **Vince su `--udp` e sulla variabile d'ambiente** |
| `--insecure` | `RUST_BACKUP_INSECURE` | disattivo | salta la verifica del certificato TLS. Solo per test isolati: annulla la protezione contro un coordinatore ostile |
| `--max-rate <byte/s>` | `RUST_BACKUP_MAX_RATE` | illimitato | tetto aggregato al payload prodotto dalla sorgente. `0` o assente = nessun limite. Si imposta sul lato sorgente, dove i dati vengono generati |
| `--yes` *(solo destinazione)* | `RUST_BACKUP_YES` | disattivo | accetta automaticamente il piano, senza prompt interattivo. Indispensabile in cron, systemd e CI. **Non conferma mai un `--overwrite`** |
| `--confirm-overwrite <nome>` *(solo destinazione)* | `RUST_BACKUP_CONFIRM_OVERWRITE` | nessuno | conferma in anticipo un `--overwrite` nominando la destinazione che verrà sovrascritta, esattamente come la mostra la conferma: `host:porta` (PostgreSQL, MongoDB), il bucket (S3), la radice (filesystem). Un nome diverso blocca l'esecuzione prima di connettersi. Vedi [Conferma dell'overwrite](#conferma-delloverwrite---overwrite) |
| `--config <file.yml>` | `RUST_BACKUP_CONFIG` | — | file YAML usato come **strato sottostante**: i valori non passati da CLI/ambiente vengono presi da lì |
| `-P`, `--param chiave=valore` | — | — | parametro di modulo senza flag dedicato; ripetibile; vince sui flag tipizzati |
| `-v`, `-vv` | — | `info` | verbosità dei log |
| `-h`, `--help` | — | — | elenco dei flag della specifica combinazione modulo/ruolo |

Errori tipici di configurazione (exit code `2`):

```text
configuration error: --to is required (or set it in --config)
configuration error: --channel is required (or set it in --config)
configuration error: --secret and --secret-file are mutually exclusive
configuration error: secret file /run/secrets/rb is empty
configuration error: carriers=64 is outside the supported range 1..=32
```

## Carriers: richiesti ≠ negoziati

`--carriers` chiede *n* flussi dati paralleli. Il valore effettivo è il minimo
fra ciò che chiede l'operatore, ciò che il modulo sa ricostruire e ciò che
accetta la destinazione:

| Modulo | Massimo supportato | Perché |
|--------|--------------------|--------|
| `filesystem` | 32 | file indipendenti, ricostruibili in qualunque ordine |
| `postgres` | 1 | un `COPY` è legato a una connessione |
| `mongodb` | 1 | il restore usa un accumulatore di batch ordinato |
| `s3` | 1 | il multipart segue l'ordine stretto del piano |

Chiedere `--carriers 8` su PostgreSQL non è un errore: il valore viene ridotto e
la riduzione viene registrata nel log. Il numero realmente in uso compare su
entrambi i peer:

```text
module supports fewer data carriers than requested  requested=8 carriers=1
negotiated data plane carriers=4
```

Un elemento viaggia **sempre su un solo carrier** (niente striping interno): è la
regola che rende impossibile il riordino dei chunk.

## Percorso diretto UDP/QUIC e fallback

1. I due peer si registrano sul canale e aprono subito il relay TCP: il canale è
   utilizzabile da subito.
2. In parallelo tentano il hole-punching UDP (scoperta dell'indirizzo pubblico
   via STUN, vedi `RUST_BACKUP_STUN_SERVERS`) e, se riesce, promuovono i carrier
   a QUIC diretto.
3. Se il percorso diretto non si stabilisce o cade, quel carrier torna al relay
   già caldo. Il trasferimento non si interrompe e UDP non decide mai se il
   canale è vivo.

Per forzare il solo relay (NAT esotici, policy di rete, test riproducibili):
`--no-udp` su entrambi i lati, oppure `--udp=false` sul server.

Se la rete blocca l'UDP verso i server STUN pubblici, il client lo segnala con un
solo `WARN` per server (`STUN reflexive discovery failed`); i tentativi
successivi, ripetuti a ogni rinnovo dei candidati, finiscono a livello debug. È
innocuo: sulla stessa rete bastano i candidati locali, altrimenti resta il
relay.

## TLS lato client

Non c'è un flag: decide lo schema di `--to`.

```bash
# in chiaro
--to coordinatore.example:7835
# TLS verificato sulle CA pubbliche incorporate nel binario (bundle Mozilla, non
# lo store del sistema); il nome deve combaciare col certificato
--to https://coordinatore.example:7835
# TLS senza verifica del certificato — SOLO test
--to https://10.0.0.7:7835 --insecure
```

## Limitare la banda

```bash
# 20 MB/s aggregati di payload
rust-backup filesystem source --to coord:7835 --channel fs --root /srv/data --max-rate 20000000
```

Il limite agisce sul payload applicativo, non sull'overhead di trasporto, ed è
aggregato su tutti i carrier. Poiché la catena è a controspinta
(*backpressure*), rallentare la sorgente rallenta anche la lettura dal backend:
è il modo corretto di non saturare né la rete né il disco di origine.

## Conferma del piano (`--yes`)

Senza `--yes`, la destinazione stampa il piano ricevuto e l'esito del preflight e
attende `yes` (o `y`, maiuscole indifferenti) su stdin. Rispondere qualunque
altra cosa, o avere lo stdin chiuso, significa rifiutare: exit code `4`, nessuna
modifica applicata.

```text
Backup plan  module=filesystem  mode=Copy1to1  created=2026-09-15T19:00:51Z
  filesystem tree /srv/data (3 entries)
  items: 2   estimated: 97.66 KiB   integrity: blake3
Proceed with restore? [yes/no]
```

In esecuzioni non interattive serve `--yes` (o `auto_accept: true` nello YAML).
Senza, cron, systemd e `docker run` senza `-i` hanno lo stdin chiuso, quindi il
piano viene rifiutato (exit code `4`).

Mentre il prompt è aperto (questo e quello dell'overwrite, più sotto) la
destinazione è nella fase `confirm:` e **non stampa righe di avanzamento**, così
la domanda resta l'ultima cosa sullo schermo. L'operatore ha tutto il tempo che
serve: dalla 1.3.2, con **entrambi i lati 1.3.2 o successivi**, la destinazione
tiene viva l'attesa della sorgente, che lo mostra:

```text
handshake: plan sent; waiting for the destination's decision; destination: confirm: waiting for the operator to type the destination's name at the prompt (--confirm-overwrite confirms it ahead of time), 2m10s in this stage
```

Se uno dei due lati è più vecchio, la sorgente aspetta la decisione al massimo
`RUST_BACKUP_PLAN_TIMEOUT` (600 s) e poi rinuncia (exit code `7`); una
destinazione 1.3.2 se ne accorge, chiude il prompt e lo dice (`the source stopped
waiting while the plan awaited the operator's decision …`, exit code `7`), senza
aver toccato nulla. Per non dipendere da nessuno davanti al terminale: `--yes`
e, per un overwrite, `--confirm-overwrite`.

## Conferma dell'overwrite (`--overwrite`)

`--overwrite` cancella o sostituisce dati sulla destinazione: database
PostgreSQL eliminati e ricreati, collezioni MongoDB eliminate, oggetti S3
rimossi o sostituiti, il contenuto della radice filesystem cancellato. Un errore
di puntamento — host, porta, bucket o directory sbagliati, fino al caso peggiore
di una destinazione che punta alla sorgente — è irreversibile. Per questo un
overwrite si conferma **scrivendo il nome della destinazione**, e `--yes` (o
`auto_accept: true`) non basta mai.

Il nome da scrivere è quello della destinazione così come è configurata:

| Modulo | Nome da confermare | Esempio |
|--------|--------------------|---------|
| `postgres` | `host:porta` | `pg-dest.internal:5432` |
| `mongodb` | gli host, `host:porta` separati da virgola (o il nome SRV) | `mongo-a:27017,mongo-b:27017` |
| `s3` | il bucket | `backup-collaudo` |
| `filesystem` | la radice, esattamente come passata a `--root` | `/srv/restore` |

**Interattivo.** Con un terminale, dopo il preflight la destinazione mostra un
riquadro con tutto ciò che serve a verificare i puntamenti: la destinazione che
verrà toccata (modulo, server o bucket o radice, utente, e cosa fa l'overwrite
su quel backend), la sorgente da cui arrivano i dati (come la descrive il piano)
e ciò che il preflight ha trovato sulla destinazione. Poi chiede di scrivere il
nome. Qualunque altra risposta — `yes` compreso — annulla: exit code `4`,
nessuna modifica.

```text
==========================================================================
  OVERWRITE — CONFIRM THE DESTINATION
==========================================================================
  This restore runs with --overwrite: it DELETES or REPLACES data on the
  destination below, as its effect line says. Check that these are the
  server, account and location you mean to overwrite.

  DESTINATION  (will be overwritten)
    module  filesystem
    root    /srv/restore
    effect  every entry already under the root is DELETED before the first payload byte, then the source tree is restored in its place

  SOURCE  (what it will be replaced with, as the source describes it)
    filesystem tree /srv/data (3 entries)
    2 item(s), about 12 B, plan created 2026-12-08T18:29:47Z

  FOUND ON THE DESTINATION  (preflight)
    - destination-empty: --overwrite: the 1 existing entries in /srv/restore will be deleted before the first payload byte
    - estimated-bytes: 12 bytes to restore
==========================================================================
Type the destination to overwrite it — /srv/restore — or anything else to abort:
```

**Non interattivo** (cron, systemd, CI, `run` senza terminale). La conferma si
dà in anticipo con `--confirm-overwrite <nome>` (oppure
`RUST_BACKUP_CONFIRM_OVERWRITE`, oppure `confirm_overwrite:` nel target YAML).
Il nome viene confrontato con la destinazione **prima di aprire il trasporto**:

- se coincide, il riquadro finisce comunque nel log (livello `WARN`) con la riga
  `overwrite of <nome> confirmed ahead of time by --confirm-overwrite`;
- se non coincide, l'esecuzione si ferma subito (exit code `2`) senza toccare
  nulla;
- se manca e non c'è un terminale, idem (exit code `2`): il messaggio indica il
  nome esatto da passare.

```text
configuration error: --confirm-overwrite names "/srv/restor", but this run would overwrite "/srv/restore": check the destination parameters (nothing was touched)
configuration error: --overwrite without a terminal to confirm it: check that "/srv/restore" is the destination you mean to overwrite, then pass --confirm-overwrite="/srv/restore" (RUST_BACKUP_CONFIRM_OVERWRITE, or confirm_overwrite in the session file); --yes does not confirm an overwrite (nothing was touched)
```

La conferma riguarda solo l'overwrite: senza `--yes` il piano va comunque
accettato con il prompt `yes/no`, e uno stdin chiuso vale come rifiuto. Senza
`--overwrite`, `--confirm-overwrite` non ha effetto. Il confronto è esatto
(maiuscole comprese), ignorando solo gli spazi ai lati.

La sorgente vede il rifiuto come `plan rejected: rejected by operator: the
overwrite was not confirmed` (exit code `4`).

## Booleani a tre stati

`--overwrite`, `--admin`, `--path-style`, `--listing-only`, `--follow-symlinks`,
`--no-preserve-ownership` e `--preserve-xattr` hanno tre stati: **non passato**,
**vero**, **falso**.

```bash
--overwrite            # vero
--overwrite=false      # falso esplicito: annulla un overwrite: true nello YAML
# --overwrite false    # ERRORE: il valore va attaccato con '=' 
```

Il valore separato da spazio è rifiutato di proposito, perché si "mangerebbe"
l'argomento successivo. Un booleano entra nella configurazione solo se è stato
effettivamente passato: per questo un `false` esplicito riesce a sovrascrivere un
`true` che arriva dallo YAML.

## `-P chiave=valore`

Serve per i parametri di modulo che non hanno un flag dedicato
(`sslrootcert`, `create_bucket`, `allow_unsupported_objects`,
`allow_skipped_namespaces`, `preserve_ownership`, …) ed è ripetibile.

Il tipo del valore si deduce dalla forma:

| Scritto così | Interpretato come |
|--------------|-------------------|
| `-P create_bucket=true` | booleano |
| `-P port=6000` | numero |
| `-P prefix=archivio/` | stringa |
| `-P 'password="123456"'` | stringa (le virgolette forzano il tipo) |
| `-P 'database="007"'` | stringa `007`, non il numero 7 |

Un `-P` vince sul flag tipizzato corrispondente e sullo YAML.

## Controllo di raggiungibilità del backend

Sorgente e destinazione, appena avviate e **prima di aprire il trasporto**,
controllano che il proprio backend sia raggiungibile con i parametri
configurati. Se non lo è il comando fallisce subito (exit `7`, fase `Connect`):
il canale non viene registrato, il peer non viene atteso e nulla è trasferito.

| Modulo | Sorgente | Destinazione |
|--------|----------|--------------|
| `postgres` | una connessione in sola lettura al database iniziale | una connessione al database iniziale |
| `mongodb` | una connessione in sola lettura, con lettura della versione | una connessione, con lettura della versione |
| `s3` | una richiesta di elenco da una chiave sul bucket (endpoint, credenziali, bucket) | `HeadBucket`; un bucket assente è accettato solo con `create_bucket` |
| `filesystem` | la root esiste ed è una directory | la root è una directory, oppure è assente sotto una directory esistente |

Il controllo non scrive nulla e non sostituisce il preflight, che resta completo
e arriva con il piano. Serve a non scoprire un endpoint sbagliato della
destinazione solo dopo che la sorgente ha analizzato per minuti:

```text
checking that the destination s3 backend is reachable
[Connect] the destination s3 backend is not reachable with the configured parameters (checked before the transport opened: nothing was transferred): [Connect] check destination S3 bucket "rizzola": dispatch failure: … Connection refused …
```

## Timeout

| Variabile | Default | Significato |
|-----------|---------|-------------|
| `RUST_BACKUP_PLAN_TIMEOUT` | `600` s | attesa dello scambio del piano con il peer, su entrambi i lati: la sorgente attende al massimo questo tempo che la destinazione apra il flusso del piano, poi la sua decisione. Se la controparte non si presenta entro questo tempo, il comando fallisce con il motivo. Con entrambi i lati 1.3.2 o successivi, una destinazione ferma al prompt di conferma tiene viva l'attesa: l'operatore non ha limite di tempo |
| `RUST_BACKUP_VERIFY_TIMEOUT` | `86400` s | attesa, lato sorgente, della verifica per rilettura fatta dalla destinazione. È separato dal tempo di trasferimento perché la rilettura è una seconda lettura completa del backend |

Su dataset molto grandi il valore da alzare è quasi sempre il secondo.

## Cosa cercare nei log

```text
negotiated data plane carriers=1            carrier effettivi concordati
destination read-back verification started  la destinazione sta rileggendo ciò che ha scritto
BACKUP VERIFIED: source unchanged; destination read-back matches
RESTORE VERIFIED: persisted destination matches source
done: items 2/2  97.66 KiB/97.66 KiB  (100.0%)  8.86 KiB/s average, 11s in total  status="verified"
```

Le due righe `VERIFIED` riportano lo **stesso** BLAKE3 del payload completo: se i
digest differiscono o una delle due righe manca, il trasferimento non è
certificato, qualunque cosa dica il resto dell'output.

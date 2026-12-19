# 04 — MongoDB

Copia **logica** di database MongoDB con driver Rust puro: `mongodump` e
`mongorestore` non vengono usati. Versioni supportate: **MongoDB 4–9**, comprese
le coppie cross-major (per esempio 4→8 o 8→9) verificate in CI.

## Caso minimal

MongoDB in ascolto su `localhost:27017` senza autenticazione (i default del
modulo sono già questi):

```bash
rust-backup mongodb source      --to 127.0.0.1:7835 --channel mg
rust-backup mongodb destination --to 127.0.0.1:7835 --channel mg --yes
```

Senza `--database` vengono copiati **tutti i database non di sistema**.

## Caso tipico in produzione

L'URI contiene le credenziali: si passa come variabile d'ambiente, mai come
flag.

```bash
RUST_BACKUP_URI="mongodb://backup_readonly:${MONGO_SOURCE_PASSWORD}@mongo-source.internal:27017/?authSource=admin&tls=true" \
rust-backup mongodb source \
  --to https://coordinatore.example:7835 --channel mongo-prod --secret-file /run/secrets/rb \
  --database app --auth-db admin

RUST_BACKUP_URI="mongodb://root:${MONGO_DEST_PASSWORD}@mongo-destination.internal:27017/?authSource=admin&tls=true" \
rust-backup mongodb destination \
  --to https://coordinatore.example:7835 --channel mongo-prod --secret-file /run/secrets/rb \
  --database app --auth-db admin --yes
```

## Parametri del modulo

| Flag | Variabile | Default | Lato | A cosa serve |
|------|-----------|---------|------|--------------|
| `--uri <uri>` | `RUST_BACKUP_URI` | nessuno | entrambi | URI di connessione completo. **Se presente, host/porta/utente/password discreti vengono ignorati.** È l'unica via per opzioni avanzate (`tls=true`, replica set, `readPreference`, …) |
| `--host <host>` | `RUST_BACKUP_HOST` | `localhost` | entrambi | host, usato solo se `--uri` non è impostato |
| `--port <n>` | `RUST_BACKUP_PORT` | `27017` | entrambi | porta, usata solo se `--uri` non è impostato |
| `--user <nome>` | `RUST_BACKUP_USER` | nessuno | entrambi | utente, usato solo senza `--uri` |
| `--password <pw>` | `RUST_BACKUP_PASSWORD` | nessuna | entrambi | password, usata solo senza `--uri`. Passarla come variabile d'ambiente |
| `--database <nome>` | `RUST_BACKUP_DATABASE` | nessuno | entrambi | limita la copia a un solo database. Se assente: tutti i database non di sistema |
| `--auth-db <nome>` | `RUST_BACKUP_AUTH_DB` | nessuno | entrambi | database di autenticazione (di norma `admin`). È anche il database su cui vengono eseguiti i comandi di cluster (`buildInfo`, `usersInfo`); in mancanza si usa il database di destinazione della copia, altrimenti `admin` |
| `--overwrite[=bool]` | `RUST_BACKUP_OVERWRITE` | falso | destinazione | autorizza il ripristino su collection già esistenti, eliminandole prima. Va confermato con gli host (vedi `--overwrite` più sotto) |
| `--audit-jobs <n>` | `RUST_BACKUP_AUDIT_JOBS` | `4` | sorgente | letture parallele dell'audit di immutabilità (1–64). Vedi [Quanto costa l'audit](#quanto-costa-laudit---audit-jobs) |
| `--hot-backup[=bool]` | `RUST_BACKUP_HOT_BACKUP` | falso | entrambi | backup **a caldo** di un database che resta in linea: niente audit di immutabilità, ogni collection copiata come la legge il suo cursore; la destinazione deve passarlo anch'essa. Vedi [Backup a caldo](#backup-a-caldo---hot-backup) |
| `--dangerous-skip-verify[=bool]` | `RUST_BACKUP_DANGEROUS_SKIP_VERIFY` | falso | destinazione | **pericoloso**: ripristino *best effort*, mai verificato. Ogni documento, collection, indice o controllo di preflight che fallisce viene registrato e il ripristino prosegue; nulla di ciò che ha scritto viene rimosso; alla fine un rapporto elenca cosa è fallito, exit `0` con `status="unverified"`. La sorgente resta in sola lettura e sottoposta all'audit. Vedi [Ripristino best effort](#ripristino-best-effort---dangerous-skip-verify) |
| `-P allow_skipped_namespaces=true` | — | falso | sorgente | accetta una copia parziale che omette i namespace non riproducibili (viste, collection time-series) |

Valgono inoltre tutti i flag di trasporto di [02 — Trasporto](02-trasporto.md).
`--carriers` viene sempre ridotto a **1**: il restore usa un accumulatore di
batch ordinato.

## Cosa viene copiato

Database, opzioni delle collection, indici e documenti BSON. Il dettaglio
dell'ordine di ripristino e delle garanzie è in
[docs/modules/MONGODB.md](../modules/MONGODB.md).

Il database di destinazione può già contenere altre collection, viste comprese:
non vengono toccate né contate nella verifica. Solo una collection con lo stesso
nome di una del piano richiede `--overwrite`.

**Utenti e ruoli non vengono ricreati**: `usersInfo` non espone le credenziali,
quindi ricrearli produrrebbe utenti senza password. Vanno gestiti a parte.

## Viste e time-series

Viste e collection time-series non vengono copiate. Di default l'analisi
**fallisce** invece di certificare come "1:1" una copia che le ha ignorate. Per
procedere consapevolmente:

```bash
rust-backup mongodb source … -P allow_skipped_namespaces=true
```

I namespace omessi vengono elencati nei log.

## Backup a caldo (`--hot-backup`)

Di norma la sorgente deve restare **ferma**: all'inizio e alla fine si calcola
un'impronta di ogni collection (catalogo, numero di documenti, hash del
contenuto) e, se differiscono, la copia fallisce con codice `6`. Con
un'applicazione in linea le scritture non si fermano mai e la copia fallisce
sempre.

`--hot-backup`, su **entrambi** i lati, copia un database che resta in linea:

```bash
rust-backup mongodb source      … --database app --hot-backup
rust-backup mongodb destination … --database app --yes --hot-backup
```

**Cosa fa.** L'audit di immutabilità non viene eseguito (né prima né dopo).
Ogni collection è letta da **un solo cursore** in ordine di `_id`: ogni
documento compare una volta sola, nello stato in cui il cursore lo trova.
MongoDB non offre uno snapshot condiviso fra collection, quindi:

- un documento scritto durante la copia **può esserci o no**;
- le collection **non** sono coerenti fra loro (come `mongodump` senza
  la cattura dell'oplog): un riferimento da una collection all'altra può puntare a un
  documento non ancora (o non più) copiato;
- catalogo e indici sono quelli letti all'analisi: una collection creata dopo
  non è nella copia.

Nessun elemento viene saltato. La verifica della destinazione resta **severa
come a freddo**: rilegge ogni collection e la confronta con i byte e il digest
BLAKE3 che la sorgente ha inviato. Le protezioni di sola lettura restano tutte
attive. Una collection eliminata o rinominata mentre il suo cursore la legge
interrompe la copia: ripetere.

**Cosa stampa.** Al posto delle righe consuete:

```text
WARN hot backup: the source stays online and is not audited for immutability; the destination is verified against what the source read
BACKUP VERIFIED (hot backup): destination read-back matches what the source read; the online source was not audited
RESTORE VERIFIED (hot backup): persisted destination matches what the online source sent
```

Il piano mostra `mode=HotSnapshot`. Una destinazione avviata senza
`--hot-backup` lo rifiuta in preflight (codice `3`) con `… pass --hot-backup to
the destination to accept a copy of an online source`, prima di scrivere
qualsiasi cosa; una build precedente alla 1.3.0 non riconosce il piano.

Per una copia **1:1** fermare l'applicazione e lanciare la copia senza
`--hot-backup`: solo allora l'audit prova che la sorgente non è cambiata.

## Quanto costa l'audit (`--audit-jobs`)

L'audit che dimostra la sorgente intatta legge **ogni documento** prima del
trasferimento e di nuovo dopo. Per accorciarlo:

- l'impronta di una collection è la somma dei BLAKE3 dei suoi documenti: non
  dipende dall'ordine di lettura, quindi la collection viene letta nell'ordine
  in cui è memorizzata (una scansione, senza percorrere l'indice `_id`);
- le collection vengono lette da `--audit-jobs` letture in parallelo (default
  `4`), le più grandi per prime, e una collection oltre 256 MiB viene divisa in
  intervalli di `_id` (punti di taglio presi con `$sample`, intervalli con
  `min`/`max` sull'indice `_id`);
- le collection *capped* restano lette in ordine naturale da una sola lettura:
  il loro ordine è parte dello stato e l'impronta lo include;
- l'analisi riusa il catalogo dell'audit appena fatto invece di rileggerlo.

Ogni lettura parallela è un cursore in più sul server (il driver ne apre fino
a 10 per host senza `maxPoolSize` nell'URI). La barra di avanzamento mostra le
letture fatte e i byte stimati.

## `--overwrite`: cosa distrugge e quando

Le collection di destinazione vengono eliminate **prima** che arrivi il primo
documento. Un'esecuzione fallita a metà quindi non lascia il contenuto
precedente: il modulo rimuove anche ciò che aveva creato. Se i dati precedenti
devono sopravvivere a un tentativo fallito, ripristinare su un nome nuovo e
commutare dopo.

L'overwrite va **confermato con gli host della destinazione**: `host:porta` da
`--host`/`--port`, oppure gli host della `--uri` nella forma `host:porta`
separati da virgola (`mongo-a:27017,mongo-b:27017`; la porta assente vale
`27017`), oppure il nome SRV di una URI `mongodb+srv://`. Il riquadro di
conferma mostra anche utente e database di autenticazione effettivamente usati
(con una URI, quelli della URI); la password non fa parte del nome e non viene
mai mostrata. Si conferma al
terminale o in anticipo con `--confirm-overwrite`; `--yes` da solo non basta.
Dettagli in [Conferma dell'overwrite](02-trasporto.md#conferma-delloverwrite---overwrite).

## Ripristino best effort (`--dangerous-skip-verify`)

Con `--dangerous-skip-verify` (o `dangerous_skip_verify: true` nel YAML) la
destinazione inserisce tutto ciò che il server accetta e registra il resto,
senza fermarsi e senza rileggere nulla. Le regole comuni a tutti i moduli —
guardie, esito, rapporto, compatibilità — sono in
[Ripristino best effort](README.md#ripristino-best-effort---dangerous-skip-verify).

```bash
RUST_BACKUP_URI="mongodb://root:…@mongo-destination.internal:27017/?authSource=admin" \
rust-backup mongodb destination --to coord:7835 --channel mongo-prod --database app \
  --yes --dangerous-skip-verify
```

- **Preflight.** I controlli falliti vengono registrati e il ripristino
  prosegue, tranne le guardie: una collection che esiste già
  (`collection:<db.collection>`, a meno di `--overwrite`), un namespace di
  sistema (`namespaces`) e un piano i cui elementi non corrispondono alle sue
  collection (`plan_items`) rifiutano il piano (exit `3`).
- **Collection.** Una collection che il server non crea (opzioni, validatore,
  collation che la destinazione non conosce) è registrata (`create collection
  app.people`); i suoi documenti vengono comunque inviati, e il server li
  inserisce in una collection creata con le opzioni predefinite, o li rifiuta.
- **Documenti.** Gli inserimenti restano ordinati. Un documento che il server
  rifiuta (un validatore, una chiave duplicata, un limite di dimensione) costa
  solo se stesso: è registrato con il suo `_id` e l'inserimento riprende dal
  documento successivo dello stesso batch.

  ```text
  document _id=10 into appdb.people: Document failed validation (121)
  ```

  Un flusso che non si decodifica più è registrato come `collection
  appdb.blobs`: i documenti già inseriti restano, il resto di quella collection
  viene scartato e si passa alla successiva.
- **Indici.** Ogni indice va da solo: quello che non si costruisce è
  registrato (`index <nome> on app.people`) e gli altri vengono costruiti. Gli
  indici TTL vengono creati alla fine, come in ogni ripristino.
- **Nessuna rilettura** e **nulla viene rimosso**: le collection create dalla
  corsa restano, a fine corsa, dopo un errore e su interruzione.

## Privilegi

- **Sorgente**: il ruolo `read` su ogni database copiato, che copre i comandi
  di catalogo (`listCollections`, `listIndexes`). Se il piano deve registrare
  anche gli utenti del database servono in più `viewUser` e `viewRole` su quel
  database (best-effort). Le ricette complete, con il motivo di ogni privilegio,
  sono in [docs/IMMUTABILITY.md](../IMMUTABILITY.md).
- **Destinazione**: creazione ed eliminazione di collection e indici sui database
  di destinazione.

## TLS

Il modulo non ha un flag TLS: si attiva nell'URI.

```bash
RUST_BACKUP_URI="mongodb://utente:pw@host:27017/?authSource=admin&tls=true" rust-backup mongodb source …
```

Con host/porta discreti la connessione è in chiaro, a meno che non sia la policy
del server a imporre altro.

## Anteprima senza trasferire nulla

```bash
RUST_BACKUP_URI="mongodb://backup_readonly:pw@mongo-source.internal:27017/?authSource=admin" \
rust-backup plan mongodb --database app --auth-db admin
```

## In container

```bash
docker run --rm --network host \
  -e RUST_BACKUP_URI="mongodb://backup_readonly:${MONGO_SOURCE_PASSWORD}@127.0.0.1:27017/?authSource=admin" \
  ghcr.io/manprint/rust-backup:latest \
  mongodb source --to 127.0.0.1:7835 --channel mongo-prod --database app

docker run --rm --network host \
  -e RUST_BACKUP_URI="mongodb://root:${MONGO_DEST_PASSWORD}@127.0.0.1:37017/?authSource=admin" \
  ghcr.io/manprint/rust-backup:latest \
  mongodb destination --to 127.0.0.1:7835 --channel mongo-prod --database app --yes
```

## In sessione YAML

```yaml
parallel_targets: 2
targets:
  - module: mongodb
    role: source
    transport: { to: coordinatore.example:7835, channel: mongo-prod, secret: CAMBIAMI }
    params:
      uri: "mongodb://backup_readonly:CAMBIAMI@mongo-source.internal:27017/?authSource=admin"
      database: app
      auth_db: admin

  - module: mongodb
    role: destination
    transport: { to: coordinatore.example:7835, channel: mongo-prod, secret: CAMBIAMI }
    params:
      uri: "mongodb://root:CAMBIAMI@mongo-destination.internal:27017/?authSource=admin"
      database: app
      auth_db: admin
      overwrite: false
    auto_accept: true
```

Modello pronto: [examples/mongodb-session.yml](../../examples/mongodb-session.yml).

## Errori frequenti

| Sintomo | Causa e rimedio |
|---------|-----------------|
| exit `2` | URI malformato o parametri incoerenti; ricordare che con `--uri` i campi discreti vengono ignorati |
| exit `3`, collection già presente | serve `--overwrite` o una destinazione pulita |
| analisi rifiutata per viste/time-series | `-P allow_skipped_namespaces=true` se la copia parziale è accettabile |
| autenticazione fallita | `--auth-db admin` mancante, oppure `authSource` assente nell'URI |
| exit `5` | la rilettura non coincide: il ripristino non è valido |
| exit `6` | la sorgente è stata modificata durante la copia: fermare le scritture e ripetere, oppure `--hot-backup` su entrambi i lati ([Backup a caldo](#backup-a-caldo---hot-backup)) |
| exit `3`, `pass --hot-backup to the destination` | la sorgente ha fatto un backup a caldo: aggiungere `--hot-backup` anche alla destinazione |

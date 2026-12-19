# 03 — PostgreSQL

Copia **logica** di un cluster PostgreSQL da una sorgente in sola lettura a una
destinazione, con driver Rust puro: `pg_dump` e `pg_restore` non vengono usati e
non devono essere installati. Versioni supportate: **PostgreSQL 10 e superiori**
(il minimo è imposto dal codice; la matrice di CI copre 10–19, comprese le
coppie cross-major come 10→18, 14→17 o 18→19).

> **Destinazione PostgreSQL 19.** PostgreSQL 19 distribuisce `btree_gist` solo
> nella versione 1.9: se la sorgente è di una major precedente e usa
> `btree_gist`, il preflight rifiuta il piano finché alla destinazione non si
> passa `--extension-version default` (la sostituzione viene riportata come
> `deviation` nella riga `RESTORE VERIFIED`).

## Caso minimal

Server di coordinamento già avviato, niente TLS, niente segreto:

```bash
# sorgente (utente in SOLA LETTURA)
RUST_BACKUP_PASSWORD='…' rust-backup postgres source \
  --to 127.0.0.1:7835 --channel pg \
  --host pg-sorgente --user backup_readonly --database app

# destinazione (utente amministrativo)
RUST_BACKUP_PASSWORD='…' rust-backup postgres destination \
  --to 127.0.0.1:7835 --channel pg \
  --host pg-destinazione --user postgres --admin --yes
```

Con `--database` viene copiato quel database, più i ruoli del cluster con le
loro appartenenze. Senza `--database` viene copiato **l'intero cluster**: tutti
i database connettibili e non-template, più i ruoli, i privilegi e le
proprietà. Fra questi c'è il database `postgres`, che esiste su ogni server:
una copia dell'intero cluster va quindi ripristinata con `--overwrite`,
confermato con `--confirm-overwrite pg-destinazione:5432`, altrimenti il
preflight la rifiuta con `'postgres' already exists (use --overwrite to
replace)`. Senza `--port` si usa 5432, senza `--sslmode` si usa `prefer`.

## Caso tipico in produzione

```bash
# sorgente
RUST_BACKUP_PASSWORD="$SOURCE_PG_PASSWORD" rust-backup postgres source \
  --to https://coordinatore.example:7835 --channel pg-prod \
  --secret-file /run/secrets/rb \
  --host pg-source.internal --port 5432 --user backup_readonly \
  --database app --sslmode require

# destinazione
RUST_BACKUP_PASSWORD="$DEST_PG_PASSWORD" rust-backup postgres destination \
  --to https://coordinatore.example:7835 --channel pg-prod \
  --secret-file /run/secrets/rb \
  --host pg-destination.internal --port 5432 --user postgres \
  --database postgres --sslmode require --admin --yes
```

## Parametri del modulo

| Flag | Variabile | Default | Lato | A cosa serve |
|------|-----------|---------|------|--------------|
| `--host <host>` | `RUST_BACKUP_HOST` | — (obbligatorio) | entrambi | host PostgreSQL |
| `--port <n>` | `RUST_BACKUP_PORT` | `5432` | entrambi | porta |
| `--user <nome>` | `RUST_BACKUP_USER` | — (obbligatorio) | entrambi | utente di connessione |
| `--password <pw>` | `RUST_BACKUP_PASSWORD` | nessuna | entrambi | password. **Usare la variabile d'ambiente**, non il flag |
| `--database <nome>` | `RUST_BACKUP_DATABASE` | nessuno | entrambi | sorgente: limita la copia a quel database (se assente: tutto il cluster). È anche il database di aggancio per l'introspezione globale; in mancanza si usa `postgres` |
| `--sslmode <modo>` | `RUST_BACKUP_SSLMODE` | `prefer` | entrambi | `disable`, `allow`, `prefer`, `require`, `verify-ca`, `verify-full`. `prefer`/`allow` cifrano se il server lo consente ma **non** ne verificano l'identità; da `require` in su catena e hostname sono verificati |
| `--admin[=bool]` | `RUST_BACKUP_ADMIN` | falso | destinazione | dichiara che la connessione è amministrativa: serve per creare ruoli, database e applicare le proprietà |
| `--overwrite[=bool]` | `RUST_BACKUP_OVERWRITE` | falso | destinazione | autorizza il ripristino sopra database già esistenti. Senza, il preflight fallisce. Va confermato con `host:porta` (vedi `--overwrite` più sotto) |
| `--hot-backup[=bool]` | `RUST_BACKUP_HOT_BACKUP` | falso | entrambi | backup **a caldo** di una sorgente che resta in linea: la sorgente legge ogni database da un solo snapshot e non viene sottoposta all'audit di immutabilità; la destinazione deve passarlo anch'essa per accettare il piano. Vedi [Backup a caldo](#backup-a-caldo---hot-backup) |
| `--audit-jobs <n>` | `RUST_BACKUP_AUDIT_JOBS` | `4` | sorgente | connessioni per database con cui l'audit di immutabilità legge le tabelle (1–64). Vedi [Quanto costa l'audit](#quanto-costa-laudit---audit-jobs) |
| `--extension-version <source\|default>` | `RUST_BACKUP_EXTENSION_VERSION` | `source` | destinazione | quale versione installare per ogni estensione della sorgente. `source`: esattamente quella della sorgente, e il preflight rifiuta il piano se la destinazione non ce l'ha. `default`: la versione predefinita della destinazione, registrata come `deviation:` nella riga `RESTORE VERIFIED` |
| `--verify-jobs <n>` | `RUST_BACKUP_VERIFY_JOBS` | `4` | destinazione | connessioni per database con cui la verifica rilegge le tabelle ripristinate (1–64). Vedi [Velocità del ripristino](#velocità-del-ripristino-e-della-verifica) |
| `--maintenance-work-mem <dim>` | `RUST_BACKUP_MAINTENANCE_WORK_MEM` | `512MB` | destinazione | `maintenance_work_mem` delle sessioni di ripristino: la memoria in cui ogni `CREATE INDEX` ordina. `server` lascia il valore del server |
| `--work-mem <dim>` | `RUST_BACKUP_WORK_MEM` | `64MB` | destinazione | `work_mem` delle sessioni di ripristino, usato dalla validazione delle chiavi esterne e dai `REFRESH MATERIALIZED VIEW`. `server` lascia il valore del server |
| `--omit-column <[db.]schema.tabella.colonna>` | `RUST_BACKUP_OMIT_COLUMN` | nessuna | sorgente | copia la colonna come `NULL`: i suoi valori restano sulla sorgente. Ripetibile, o più colonne separate da virgola. Vedi [Copiare senza alcune colonne](#copiare-senza-alcune-colonne---omit-column) |
| `--accept-omitted-columns[=bool]` | `RUST_BACKUP_ACCEPT_OMITTED_COLUMNS` | falso | destinazione | accetta un piano in cui la sorgente ha omesso delle colonne: vengono ripristinate `NULL` e riportate come `deviation:`. Senza, il preflight rifiuta il piano, anche con `--yes` |
| `--keep-uncertified[=bool]` | `RUST_BACKUP_KEEP_UNCERTIFIED` | falso | destinazione | se il ripristino non viene certificato (verifica fallita, sorgente cambiata, trasferimento interrotto) **non** elimina i database che aveva creato: restano, ciascuno nominato in una riga `ERROR`, e l'esecuzione fallisce comunque. Vedi [Ripristino non certificato](#ripristino-non-certificato---keep-uncertified) |
| `--dangerous-skip-verify[=bool]` | `RUST_BACKUP_DANGEROUS_SKIP_VERIFY` | falso | destinazione | **pericoloso**: ripristino *best effort*, mai verificato. Ogni istruzione, tabella o controllo di preflight che fallisce viene registrato e il ripristino prosegue; nulla di ciò che ha scritto viene rimosso; alla fine un rapporto elenca cosa è fallito, exit `0` con `status="unverified"`. La sorgente resta in sola lettura e sottoposta all'audit. Vedi [Ripristino best effort](#ripristino-best-effort---dangerous-skip-verify) |
| `-P sslrootcert=<file.pem>` | — | nessuno | entrambi | CA privata per `require`/`verify-ca`/`verify-full` |
| `-P allow_unsupported_objects=true` | — | falso | sorgente | accetta una copia *consapevolmente parziale* di un cluster che contiene oggetti non riproducibili (vedi sotto) |

Valgono inoltre tutti i flag di trasporto di [02 — Trasporto](02-trasporto.md).
`--carriers` viene sempre ridotto a **1**: un `COPY` è legato a una connessione.

## Cosa viene copiato

Ruoli e appartenenze, database (con encoding/collation/locale provider),
schemi, tabelle (dati inclusi, via `COPY` binario), vincoli, indici, sequenze
con il loro valore corrente, estensioni, proprietà e privilegi. L'ordine di
ripristino è derivato dalle dipendenze, non da una lista fissa.

Le tabelle di configurazione delle estensioni (quelle registrate con
`pg_extension_config_dump`, per esempio `spatial_ref_sys` di PostGIS) sono
copiate come i dati che sono: l'estensione viene ricreata con `CREATE
EXTENSION`, poi la destinazione svuota esattamente l'ambito registrato
dall'estensione (`DELETE` con la sua condizione, `TRUNCATE` se non ne ha
registrata una) e vi carica le righe della sorgente. Le righe inserite da
`CREATE EXTENSION` vengono quindi sostituite, non sommate a quelle di origine.

Le funzioni di un'estensione modificate dopo l'installazione (il caso tipico è
`ALTER FUNCTION unaccent(text) IMMUTABLE`, necessario per indicizzare
`unaccent(colonna)`) sono riallineate: il piano porta gli attributi di ogni
funzione delle estensioni e la destinazione, subito dopo `CREATE EXTENSION`,
esegue un `ALTER FUNCTION` per ogni differenza (volatilità, `STRICT`,
`SECURITY DEFINER`, `LEAKPROOF`, `PARALLEL`, `COST`, `ROWS`, `SET`). Una
funzione il cui corpo è stato ridefinito sulla sorgente, o aggiunta a mano
all'estensione, non è riproducibile: il ripristino si ferma lì, prima del
caricamento dei dati. Dettagli in
[docs/modules/POSTGRES.md](../modules/POSTGRES.md#extension-functions-altered-on-the-source).

Durante l'analisi la sorgente conta le righe di ogni elemento del piano e di
ogni vista materializzata popolata (le righe delle tabelle vengono dall'audit
appena fatto, che le ha già contate leggendole: vedi sotto). La destinazione confronta quei numeri con
quelli che ha davvero scritto (`COPY`) o prodotto (`REFRESH`): una differenza è
un errore di integrità e il ripristino fallisce. I digest BLAKE3 dimostrano che
i byte arrivati sono quelli inviati; il conteggio dimostra che non ne sono
rimasti indietro.

Le **password dei ruoli non vengono mai lette né ripristinate**: dopo il restore i
ruoli esistono ma vanno riconfigurati con le credenziali.

### Ruoli già presenti sulla destinazione

I ruoli sono del cluster, non di un database: la destinazione ne ha quasi
sempre qualcuno del piano già prima del ripristino. Il caso tipico è il
container avviato per il restore,

```bash
docker run -d -p 5432:5432 -e POSTGRES_USER=odoo -e POSTGRES_PASSWORD=odoo \
  -e POSTGRES_DB=postgres postgres:13
```

in cui `odoo` è il **superutente di bootstrap** (creato da `initdb`, con tutti
gli attributi, `REPLICATION` e `BYPASSRLS` compresi) ed è l'utente con cui gira
il ripristino; il `odoo` della sorgente, creato con `createuser -s odoo`, è
superutente ma senza `REPLICATION` né `BYPASSRLS`. Fino alla 1.8.0 il ruolo
esistente restava com'era e la verifica falliva, dopo l'intero trasferimento,
con `catalog.roles["odoo"].replication source=false destination=true`.

Ora la destinazione legge i ruoli del piano che esistono già e dà a ciascuno
lo stato della sorgente: attributi (`ALTER ROLE … WITH`), impostazioni
(`ALTER ROLE … RESET ALL` e poi quelle della sorgente), commento e
appartenenze ai ruoli del piano (revocate quelle che la sorgente non ha,
concesse o corrette quelle che ha). Le password non vengono toccate. Il
preflight elenca, prima della conferma, ogni ruolo esistente e cosa riceverà:

```text
INFO rb_core::session: 'odoo' exists (the cluster's bootstrap superuser, the account running the restore) — will be given the source's NOREPLICATION, NOBYPASSRLS check=role:odoo
```

Restano invece **come sono** sulla destinazione, perché toglierli
renderebbe il cluster inutilizzabile:

- per l'utente che esegue il ripristino e per il superutente di bootstrap:
  `SUPERUSER`, `LOGIN` e l'assenza di scadenza (`VALID UNTIL`) — il ripristino
  perderebbe i privilegi a metà, o il container il suo unico amministratore
  (PostgreSQL 16+ rifiuta comunque di declassare il superutente di bootstrap);
- per un utente di ripristino **non** superutente, anche ciò su cui il
  ripristino si appoggia: `CREATEDB`, `CREATEROLE`, `INHERIT`, `BYPASSRLS`,
  nessun `CONNECTION LIMIT`, e le sue appartenenze.

Ognuna di queste eccezioni, e ogni modifica che il server rifiuta, **non fa
fallire il ripristino**: è annunciata nel preflight (`check=role_kept`), scritta
come `WARN` e riportata come `deviation:` nella riga `RESTORE VERIFIED` e in
`BACKUP VERIFIED`, ed è accettata dalla verifica solo per quel campo di quel
ruolo; tutto il resto del ruolo viene comunque confrontato. Esempio, con un
`odoo` sorgente non superutente:

```text
deviation: role "odoo" keeps SUPERUSER (source: NOSUPERUSER): it is the account running the restore and the cluster's bootstrap superuser, which must stay a superuser — the restore would lose its privileges halfway, or the cluster its administrator
```

Un ruolo che il ripristino **crea** non ha eccezioni: deve rileggersi
esattamente come sulla sorgente.

Il contratto completo, con il dettaglio di partizionamento, ereditarietà,
`reg*`, ACL e determinismo della rilettura, è in
[docs/modules/POSTGRES.md](../modules/POSTGRES.md).

## Lock, timeout e connessioni

La sorgente apre **una connessione al database bootstrap più una per ogni
database copiato**, riusate da tutte le fasi (impronta, analisi, conteggi,
`COPY`). Durante l'audit di immutabilità, se `--audit-jobs` è maggiore di 1,
apre in più fino a `--audit-jobs` − 1 connessioni verso il database che sta
leggendo (la connessione del database fa da prima), e le chiude a fine audit:
con il default, al massimo 3 connessioni in più, da considerare in
`max_connections` e nell'eventuale `CONNECTION LIMIT` del ruolo.

Le sessioni di ripristino della destinazione fissano all'avvio, con opzioni
che prevalgono su ogni `ALTER DATABASE/ROLE … SET`, le impostazioni che il
ripristino stesso copia dalla sorgente e che lo fermerebbero:
`default_transaction_read_only=off`, `statement_timeout=0`, `lock_timeout=0`,
`idle_in_transaction_session_timeout=0`, `role=none` e, da PostgreSQL 17,
`transaction_timeout=0`. Un database sorgente con `ALTER DATABASE … SET
default_transaction_read_only = on`, o un ruolo sorgente con cui coincide
l'utente di ripristino e che ha un `lock_timeout` o un `role` impostati, non
blocca quindi più il caricamento. La rilettura di verifica gira anch'essa con
`role=none` e senza `transaction_timeout`. Le sessioni della sorgente non
cambiano: restano in sola lettura con le loro impostazioni di sempre.

### Quanto costa l'audit (`--audit-jobs`)

L'audit che dimostra la sorgente intatta legge **ogni riga di ogni tabella**
(un `md5` per riga, calcolato dal server) prima del trasferimento e di nuovo
dopo. Su un database di centinaia di GB è la parte più lunga prima del primo
byte. Per accorciarla:

- le tabelle vengono lette da `--audit-jobs` connessioni in parallelo (default
  `4`), le più grandi per prime;
- da PostgreSQL 14 una tabella oltre 256 MiB viene divisa in intervalli di
  blocchi (`ctid`, una *TID range scan* per intervallo), così anche una sola
  tabella enorme usa tutte le connessioni. Le tabelle partizionate vengono
  divise allo stesso modo, partizione per partizione. Su PostgreSQL 10–13 il
  parallelismo è solo fra tabelle;
- l'impronta è una somma delle righe, quindi il risultato è **identico** a
  quello di una lettura sequenziale: cambia solo il tempo;
- l'analisi riusa catalogo e conteggi dell'audit appena fatto invece di
  rileggere il catalogo e fare un `count(*)` di ogni tabella.

Misura (PostgreSQL 16, tabella da 1,28 GB in cache, server con 16 core):
11,5 s con la 1.0.2, 11,4 s con `--audit-jobs 1`, 4,2 s con 4, 2,5 s con 8. Ogni connessione in più
occupa un core del server per la durata dell'audit: su una sorgente di
produzione si alza il valore verso il numero di core quando il server può
permetterselo. La barra di avanzamento mostra le letture fatte e i byte stimati
(`audit: checksumming every row (…), 12/240 done …`).

Le sessioni di sorgente hanno `lock_timeout=30s`: se qualcun altro tiene una
tabella in `ACCESS EXCLUSIVE`, la copia fallisce entro trenta secondi con il
messaggio del server (`canceling statement due to lock timeout`) e il nome
della relazione, invece di restare in attesa. Non c'è invece alcun
`statement_timeout`: una `COPY` di una tabella grande dura legittimamente a
lungo. Sulla destinazione nessuno dei due è impostato, perché DDL e `REFRESH
MATERIALIZED VIEW` prendono lock e tempo di proposito.

Rimedio: rilasciare il lock (o attendere la fine della manutenzione) e
rieseguire; la copia riparte da zero, nulla è stato scritto sulla destinazione.

### Velocità del ripristino e della verifica

Su un cluster grande la destinazione passa più tempo a costruire indici e
vincoli (la fase `finalize`) e a rileggere le tabelle (la fase `verify`) che a
ricevere i dati. Dalla 1.7.1 le sessioni di ripristino della destinazione:

- **confermano in modo asincrono** (`synchronous_commit=off`). Ognuna delle
  migliaia di istruzioni del ripristino (`COMMENT`, `GRANT`, `ALTER … OWNER`,
  vincoli) è una transazione, e con il commit sincrono ciascuna aspettava il
  `fsync` del WAL: circa 9 ms l'una, minuti in totale su un disco già occupato
  dal ripristino stesso. Alla fine del ripristino, prima della verifica, un
  solo commit sincrono porta su disco tutto il WAL del cluster
  (`pg_logical_emit_message`, che non tocca né tabelle né catalogo). Se il
  ruolo non può chiamarla la copia prosegue con un avviso: il WAL writer del
  server scrive comunque i commit asincroni entro pochi decimi di secondo;
- ordinano in più memoria: `maintenance_work_mem` a `512MB` (default di
  PostgreSQL: 64 MB) per gli indici, `work_mem` a `64MB` (default: 4 MB) per le
  chiavi esterne e le viste materializzate. Sono **massimi** per singola
  operazione, non memoria riservata; con `--maintenance-work-mem` e
  `--work-mem` si adattano alla RAM della destinazione, `server` lascia i
  valori del server. Sono impostazioni della sola sessione: la configurazione
  del server non viene toccata.

La verifica rilegge le tabelle con `--verify-jobs` connessioni per database
(default `4`), le più grandi per prime; da PostgreSQL 14 una tabella oltre
256 MiB viene divisa in intervalli di blocchi come nell'audit della sorgente,
così anche una sola tabella enorme usa tutte le connessioni. L'impegno sulle
righe è una somma, quindi le parti si ricompongono nello stesso valore di una
lettura unica: cambia solo il tempo. Le connessioni sono della sola lettura e
raggiungono solo la destinazione; vanno contate nel suo `max_connections`.

Alla fine di ogni trasferimento entrambi i lati scrivono **dove è andato il
tempo**, così si vede quale lato frena prima di toccare altro:

```text
# sorgente
transfer time 26m01s: reading the source 3m10s (12%), waiting for the destination and the network 1m02s (4%), held back by --max-rate 21m49s (84%)  bound_by="max-rate"
# destinazione
restore time 1h09m: preparing 41s, receiving 26m03s (waiting for the source and the network 20m11s (77%), writing to the destination 5m52s (23%)), finishing after the last byte 42m10s  bound_by="source and network"
```

`bound_by` nomina la quota maggiore. Sulla sorgente: `source reads` (la
sorgente legge più lentamente di quanto rete e destinazione assorbano),
`destination and network` o `max-rate`. Sulla destinazione, per la finestra di
ricezione: `source and network` o `destination writes`. `finishing after the
last byte` è il lavoro dopo l'ultimo byte (per PostgreSQL indici, vincoli,
viste materializzate). Valgono per tutti i moduli; in una copia a segmenti
compaiono una volta per segmento, con il campo `segment`.

## Cosa stampa la verifica

Alla fine la destinazione stampa la riga formale di verifica e, solo per
PostgreSQL, le righe che dicono **che cosa** ha dimostrato:

```text
RESTORE VERIFIED: persisted destination matches source  items=51 bytes=212265935 blake3=0a91dd66…
rows verified: 103590 from tables, 1137 from materialized views, 104727 rows
constraints: 32 (validated 30, not valid 2)
deviation: extension rbtest restored at version 1.1 (source 1.0)
```

- `rows verified:` — righe scritte con `COPY` (tabelle e tabelle di
  configurazione delle estensioni), righe prodotte da `REFRESH MATERIALIZED
  VIEW` e totale. Sono le stesse righe contate sulla sorgente durante l'analisi:
  se non coincidono il ripristino fallisce con codice `5` invece di certificare
  una copia parziale.
- `constraints:` — vincoli riletti dal catalogo della destinazione e confrontati
  con quelli della sorgente; `not valid` conta quelli `NOT VALID`, che restano
  tali (una destinazione che li avesse validati avrebbe dovuto rifiutare righe
  che la sorgente contiene legittimamente).
- `deviation:` — compare solo quando qualcosa è stato ricostruito in modo
  dichiaratamente non identico: con `--extension-version default` e per ogni
  colonna omessa con `--omit-column`. Una copia con deviazioni termina con
  `completion="completed with warnings"`.

Le stesse informazioni escono anche come campi strutturati dell'evento
`PostgreSQL destination read-back verified`, per chi raccoglie i log.

## Copiare senza alcune colonne (`--omit-column`)

Un ambiente di collaudo raramente ha bisogno di tutti i byte della produzione.
Spesso una sola colonna di documenti (per esempio i PDF di
`muk_dms_file.content_binary` in Odoo) pesa quanto il resto del cluster,
mentre all'applicazione servono le altre colonne della stessa tabella.
`--omit-column` copia quella colonna come `NULL`:

```bash
# sorgente: i PDF restano sulla sorgente
rust-backup postgres source ... --database rizzola \
  --omit-column public.muk_dms_file.content_binary

# destinazione: deve accettare esplicitamente una copia senza quelle colonne
rust-backup postgres destination ... --admin --yes --accept-omitted-columns
```

In una sessione YAML:

```yaml
  - module: postgres
    role: source
    params:
      database: rizzola
      omit_columns:
        - public.muk_dms_file.content_binary
  - module: postgres
    role: destination
    params:
      accept_omitted_columns: true
```

Come funziona:

- **Nome della colonna.** Si scrive `schema.tabella.colonna`, che vale per ogni
  database del piano che ha quella tabella, oppure `database.schema.tabella.colonna`.
  - I nomi si leggono come in SQL: senza virgolette diventano minuscoli; un
    nome con maiuscole o con un punto va tra virgolette doppie
    (`'"Schema"."Tabella".colonna'`).
  - `--omit-column` è ripetibile e accetta più colonne separate da virgola,
    come `RUST_BACKUP_OMIT_COLUMN`.
  - Dato da riga di comando o da variabile d'ambiente, l'elenco **sostituisce**
    quello del YAML.
- **Colonna o tabella assente: nessun effetto.** La copia procede intera e la
  sorgente lo scrive nel log:
  `omit_columns entry … names no column of the databases in this plan; nothing is omitted for it`.
  Così un errore di battitura si vede.
- **Cosa resta sulla sorgente.** Durante l'analisi la sorgente legge la tabella
  una volta per misurare la colonna. Legge solo le intestazioni dei valori:
  non tocca TOAST, non ordina e non scrive file temporanei. Poi scrive nel log:
  `omitting column rizzola.public.muk_dms_file.content_binary: 775550 value(s), 6.53 GiB, stay on the source`.
  - Il piano mostra la tabella come `partial_table`, con la stima dei byte
    già ridotta, e il riepilogo dice quante colonne sono omesse.
  - I valori non escono mai dalla sorgente: il `COPY` legge `NULL` al loro
    posto.
- **La destinazione deve acconsentire.** Senza `--accept-omitted-columns` il
  preflight fallisce (check `omitted_columns`) e non viene scritto nulla, anche
  con `--yes`.
  - Una destinazione precedente alla 1.8.0 non conosce il tipo di elemento e
    rifiuta il piano al preflight con
    `unknown postgres item kind partial_table`, senza scrivere nulla.
- **La verifica lo dimostra, non lo assume.**
  - La rilettura legge la colonna così come è stata ripristinata, non il
    `NULL` inviato dalla sorgente.
  - Un conteggio sulla destinazione controlla che nessuna riga vi contenga un
    valore.
  - Ogni colonna omessa compare come `deviation:` nella riga
    `RESTORE VERIFIED`, su entrambi i lati:
    ```text
    deviation: column rizzola.public.muk_dms_file.content_binary omitted by the source (omit_columns): restored as NULL, 775550 value(s), 6.53 GiB, not copied
    ```
- **L'audit di immutabilità non cambia.** Legge l'intera tabella, colonne
  omesse comprese: la garanzia che la sorgente sia rimasta intatta è la stessa.

Si può omettere solo una colonna da cui non dipende nient'altro. L'analisi
rifiuta, spiegando il motivo, una colonna che:

- è `NOT NULL`, chiave primaria compresa;
- è generata;
- appartiene a una tabella partizionata o a una partizione;
- è usata da un indice, da un vincolo (`UNIQUE`, `CHECK`, chiave esterna), da
  una vista materializzata, da una colonna generata o da una sequenza.

Il motivo è che la destinazione ricostruirebbe quegli oggetti da `NULL`, oppure
il ripristino fallirebbe. Una vista semplice e il `DEFAULT` della colonna
stessa non contano. Esempio di rifiuto:

```text
[Analyze] omit_columns: column rizzola.public.muk_dms_file.checksum cannot be omitted: index public.muk_dms_file_checksum_index depend(s) on it, ...
```

Cosa considerare prima di usarlo:

- In destinazione la colonna esiste ma è vuota. L'applicazione vede i record
  senza contenuto: per Odoo anteprima e download dei documenti non
  funzionano.
- Le colonne derivate dal contenuto, come `checksum` e `size`, restano quelle
  della sorgente.
- Omettere una colonna **non anonimizza**: le altre colonne contengono ancora
  i dati di produzione.

## Backup a caldo (`--hot-backup`)

Di norma la sorgente deve restare **ferma** per tutta la copia: all'inizio e
alla fine calcola un'impronta del cluster (catalogo, stato delle sequenze e un
hash di ogni riga) e, se le due differiscono, fallisce con codice `6`. Con
un'applicazione in linea, per esempio Odoo, le scritture non si fermano mai
(cron, code, sessioni, sequenze) e la copia fallisce sempre.

`--hot-backup` copia una sorgente che resta in linea:

```bash
# sorgente: l'applicazione continua a lavorare
RUST_BACKUP_PASSWORD='…' rust-backup postgres source \
  --to coordinatore:7835 --channel pg --secret-file ./secret.txt \
  --host pg-sorgente --user backup_readonly --database app --hot-backup

# destinazione: anche qui serve --hot-backup, altrimenti il piano è rifiutato
RUST_BACKUP_PASSWORD='…' rust-backup postgres destination \
  --to coordinatore:7835 --channel pg --secret-file ./secret.txt \
  --host pg-destinazione --user postgres --admin --yes --hot-backup
```

**Cosa fa.** Ogni connessione della sorgente apre una sola transazione
`REPEATABLE READ, READ ONLY` prima della prima lettura e la tiene fino alla fine
dell'esecuzione, come fa `pg_dump`. Catalogo, valori delle sequenze, conteggi
delle righe e ogni `COPY` vedono quindi **lo stesso istante** del database,
anche mentre l'applicazione scrive. Ne segue che:

- le righe ripristinate rispettano le foreign key (una tabella figlia non può
  essere stata letta dopo che la madre ha ricevuto righe nuove);
- nessuna sequenza riparte da un valore già usato da una riga copiata;
- la verifica della destinazione resta **severa come a freddo** (catalogo,
  conteggi, rilettura con BLAKE3), ma rispetto allo snapshot, non alla sorgente
  come sarà alla fine.

**Cosa si accetta passando il flag.**

- La sorgente **non** viene sottoposta all'audit di immutabilità: le scritture
  dell'applicazione durante la copia sono attese. Le protezioni del programma
  restano tutte attive (ruolo e sessione in sola lettura, allowlist delle
  istruzioni, transazione `READ ONLY`).
- La destinazione è la copia dello snapshot preso all'inizio dell'analisi: ciò
  che l'applicazione scrive dopo quell'istante **non** è nel backup.
- Senza `--database` (intero cluster) lo snapshot è **per database**:
  PostgreSQL non permette di condividerne uno fra database diversi. Ogni
  database è coerente al suo interno, non rispetto agli altri (come
  `pg_dumpall`).

**Effetti sulla sorgente durante la copia.**

- La transazione aperta trattiene il vacuum: le versioni morte delle righe
  prodotte nel frattempo non vengono ripulite finché il backup non termina.
  Per un backup di qualche ora è normale; su un database con moltissime
  scritture conviene farlo nelle ore meno cariche.
- La transazione tiene un lock `ACCESS SHARE` su ogni tabella già letta fino
  alla fine: un `ALTER TABLE`, `DROP`, `TRUNCATE`, `VACUUM FULL` o `REINDEX` su
  quelle tabelle **attende** la fine del backup, e le query che arrivano dopo di
  lui su quella tabella attendono a loro volta. Non aggiornare i moduli
  dell'applicazione (per Odoo: `-u`/installazioni) durante un backup a caldo.
- Se la connessione che tiene lo snapshot cade, la copia si ferma con
  `hot backup: the connection holding the snapshot of database '…' was lost;
  restart the backup` invece di proseguire su uno snapshot diverso.

**Cosa stampa.** Al posto delle righe consuete compaiono:

```text
WARN hot backup: the source stays online and is not audited for immutability; the destination is verified against what the source read
BACKUP VERIFIED (hot backup): destination read-back matches what the source read; the online source was not audited
RESTORE VERIFIED (hot backup): persisted destination matches what the online source sent
```

Il piano mostra `mode=HotSnapshot`. Una destinazione avviata senza
`--hot-backup` lo rifiuta in preflight (codice `3`) con `the source ran as a hot
backup (online, not audited for immutability); pass --hot-backup to the
destination to accept a copy of an online source`, prima di scrivere qualsiasi
cosa. Una build precedente a questa funzione non riconosce il piano e lo
rifiuta.

PostgreSQL è l'unico modulo con uno snapshot: con `--hot-backup` non salta mai
un elemento. Gli altri moduli accettano lo stesso flag con garanzie diverse
(copia elemento per elemento, gli elementi cambiati durante la lettura saltati):
vedi [MongoDB](04-mongodb.md#backup-a-caldo---hot-backup),
[filesystem](05-filesystem.md#backup-a-caldo---hot-backup) e
[S3](06-s3.md#backup-a-caldo---hot-backup).

## Oggetti che fanno fallire l'analisi (di proposito)

L'analisi si **rifiuta** di procedere se il cluster contiene oggetti che questa
build non sa ricostruire. I più frequenti:

- trigger e policy RLS;
- tipi, operatori, cast, collation e oggetti di text search definiti
  dall'utente;
- aggregati, foreign table e large object;
- ACL di colonna o di default (`ALTER DEFAULT PRIVILEGES`);
- colonne `reg*` (da PostgreSQL 19 anche `regdatabase`), publication e subscription di replica logica, event trigger;
- identificatori che contengono un punto;
- impostazioni di tabella o colonna che il modello non porta: `REPLICA
  IDENTITY`, `CLUSTER ON`, `STORAGE`/`COMPRESSION`, statistiche estese.

L'elenco completo è in
[docs/modules/POSTGRES.md](../modules/POSTGRES.md#objects-this-build-refuses-to-copy-silently).
Gli oggetti che appartengono a un'estensione sono esclusi dal controllo: li
ricrea `CREATE EXTENSION`.

Il motivo è che quegli oggetti non entrerebbero nel piano, e la rilettura —
che confronta lo *stesso* modello sui due lati — non potrebbe accorgersi della
loro assenza: il risultato sarebbe una copia certificata "1:1" di un cluster che
ha silenziosamente perso, per esempio, tutte le policy RLS.

Per accettare comunque una copia parziale:

```bash
rust-backup postgres source … -P allow_unsupported_objects=true
```

Il parametro è della sola sorgente: la destinazione non va configurata, e la
sua rilettura del catalogo non ripete il rifiuto (fino alla 1.3.5 lo ripeteva, e
un identificatore con un punto accettato dalla sorgente faceva fallire la
destinazione in verifica, a copia finita).

L'esecuzione elenca allora nei log esattamente ciò che lascia indietro:

```text
WARN rb_postgres::introspect: allow_unsupported_objects is set: this backup is NOT a 1:1 copy unsupported=…
```

### Come leggere il messaggio

```text
[Analyze] this build cannot reproduce the following objects, and the catalog read-back cannot detect their absence either, so the run would report a verified copy of a cluster that had lost them: default privileges (ALTER DEFAULT PRIVILEGES) (2): synclinic.odoo:S, synclinic.odoo:r. Set allow_unsupported_objects=true to accept a knowingly partial copy.
```

- Ogni classe di oggetti compare come `<classe> (<totale>): <nome>, <nome>, …`,
  con al massimo cinque nomi seguiti da `and N more`. Classi diverse sono
  separate da `;`.
- Il controllo gira **un database alla volta** e si ferma al primo che contiene
  oggetti non supportati. Il messaggio non nomina il database: con `--database`
  è quello indicato; senza, dopo averlo risolto l'esecuzione successiva può
  fermarsi sul database seguente.
- Il rifiuto avviene in analisi, prima di qualunque trasferimento: esce con
  codice `1` e la destinazione non riceve nulla.
- Lo stesso rifiuto compare con `rust-backup plan postgres …`: è il modo più
  rapido per controllare un cluster senza avviare la destinazione.

### Caso frequente: `ALTER DEFAULT PRIVILEGES`

Le regole `ALTER DEFAULT PRIVILEGES` non riguardano gli oggetti che esistono
già: stabiliscono quali `GRANT` riceveranno in automatico le tabelle, le
sequenze o le funzioni che un ruolo **creerà in futuro**. Servono tipicamente a
dare a un secondo ruolo (reporting, sola lettura) l'accesso a ciò che
l'applicazione crea da sé. Questa build non le copia.

Ogni regola compare nel messaggio come `schema.ruolo:tipo`, senza `schema.`
quando la regola vale per tutti gli schemi del ruolo (`ALTER DEFAULT
PRIVILEGES FOR ROLE … GRANT …` senza `IN SCHEMA`). Il tipo è la lettera di
`pg_default_acl.defaclobjtype`:

| Lettera | Oggetti futuri |
|---------|----------------|
| `r` | tabelle e viste |
| `S` | sequenze |
| `f` | funzioni e procedure |
| `T` | tipi |
| `n` | schemi |

Nell'esempio sopra, `synclinic.odoo:r` e `synclinic.odoo:S` sono due regole
sulle tabelle e sulle sequenze che il ruolo `odoo` creerà nello schema
`synclinic`.

**Cosa si perde davvero.** I privilegi già concessi su tabelle e sequenze
esistenti vengono copiati come tutti gli altri, insieme ai dati e alle
proprietà. Si perde solo l'automatismo: sulla destinazione, un oggetto creato
dopo il restore (per esempio una tabella aggiunta da un aggiornamento
dell'applicazione) non riceve i `GRANT` che avrebbe ricevuto sulla sorgente.

**Come procedere.**

1. Leggere le regole sulla sorgente, collegati al database indicato
   (`pg_default_acl` è per database):

   ```sql
   \ddp
   -- oppure, senza psql:
   SELECT pg_get_userbyid(d.defaclrole) AS ruolo,
          n.nspname                     AS schema,
          d.defaclobjtype               AS tipo,
          d.defaclacl                   AS privilegi
   FROM pg_default_acl d
   LEFT JOIN pg_namespace n ON n.oid = d.defaclnamespace;
   ```

   `privilegi` è nel formato ACL di PostgreSQL: `{reporting=r/odoo}` significa
   "`reporting` riceve `SELECT`, concesso da `odoo`". Le lettere più comuni:
   `r` = `SELECT`, `a` = `INSERT`, `w` = `UPDATE`, `d` = `DELETE`,
   `D` = `TRUNCATE`, `x` = `REFERENCES`, `t` = `TRIGGER`, `U` = `USAGE`,
   `X` = `EXECUTE`, `C` = `CREATE`.

2. Eseguire il backup accettando la copia parziale:

   ```bash
   rust-backup postgres source … -P allow_unsupported_objects=true
   ```

3. Dopo il restore, ricreare le stesse regole sulla destinazione, collegati allo
   stesso database, con un superutente o un membro del ruolo proprietario della
   regola. Per l'esempio sopra, se `\ddp` avesse mostrato `{reporting=r/odoo}`
   su tabelle e `{reporting=rU/odoo}` su sequenze:

   ```sql
   ALTER DEFAULT PRIVILEGES FOR ROLE odoo IN SCHEMA synclinic
     GRANT SELECT ON TABLES TO reporting;
   ALTER DEFAULT PRIVILEGES FOR ROLE odoo IN SCHEMA synclinic
     GRANT SELECT, USAGE ON SEQUENCES TO reporting;
   ```

   Poi controllare che `\ddp` mostri sulla destinazione le stesse righe della
   sorgente. La verifica finale del programma copre ciò che ha copiato, non
   queste regole: ricrearle spetta all'operatore.

Se le regole sono obsolete, revocarle sulla sorgente (`ALTER DEFAULT
PRIVILEGES … REVOKE …`) fa passare l'analisi senza l'opzione. È però una
modifica al database di produzione, che il programma non fa mai da sé: la
decisione resta all'operatore.

## Privilegi

**Sorgente — utente in sola lettura.** Deve poter leggere i cataloghi e fare
`SELECT` sulle tabelle copiate **e sulle sequenze**: `pg_sequences.last_value` è
`NULL` sia per una sequenza mai usata sia per una che il ruolo non può leggere, e
`GRANT SELECT ON ALL TABLES` non copre le sequenze. Senza quel privilegio
l'analisi fallisce indicando la sequenza e il grant mancante.

```sql
CREATE ROLE backup_readonly LOGIN PASSWORD '…';
GRANT pg_read_all_data TO backup_readonly;          -- PostgreSQL 14+
-- Fino alla 13, per ogni database e schema coinvolti:
--   GRANT CONNECT ON DATABASE app TO backup_readonly;
--   GRANT USAGE ON SCHEMA public TO backup_readonly;
--   GRANT SELECT ON ALL TABLES    IN SCHEMA public TO backup_readonly;
--   GRANT SELECT ON ALL SEQUENCES IN SCHEMA public TO backup_readonly;
```

Se il ruolo usato sulla sorgente **può scrivere** (superutente, `CREATEDB`,
`CREATEROLE`, oppure un `GRANT INSERT`/`UPDATE`/`DELETE`/`TRUNCATE` su qualche
tabella), la corsa non viene rifiutata ma stampa una volta:

```text
WARN source role app_owner can write to the source; a read-only role is recommended, see docs/IMMUTABILITY.md
```

Il controllo vede solo gli attributi del ruolo e i `GRANT` diretti. Non
producono l'avviso:

- i privilegi ereditati da un gruppo;
- `pg_write_all_data`;
- quelli concessi a `PUBLIC`.

L'assenza dell'avviso quindi non dimostra che il ruolo sia in sola lettura.

La sorgente resta comunque protetta dal lato del programma — il codice sorgente
non compila una scrittura, ogni statement passa da una allowlist (di comandi e
di funzioni chiamabili) e la sessione è aperta con
`default_transaction_read_only=on` — ma un ruolo a soli privilegi di lettura è
la difesa che non dipende da questo programma.

**Codice piantato nel database sorgente.** Il proprietario di un database, senza
alcun privilegio sul ruolo di backup, può far eseguire il proprio codice a
quel ruolo: una funzione `public.md5(text)` più
`ALTER DATABASE app SET search_path = public, pg_catalog`, un `CREATE CAST`
dal tipo riga di una tabella a `text`, una policy RLS che chiama una sua
funzione. Quel codice, eseguito dentro la sessione di backup, potrebbe
riaprirla in scrittura (`set_config('default_transaction_read_only', 'off',
false)`). La sessione sorgente quindi parte con `search_path=pg_catalog,pg_temp`
e `row_security=off` nelle opzioni di avvio (che prevalgono su `ALTER DATABASE`
e `ALTER ROLE … SET`) e calcola l'impronta delle righe su `ROW(t.*)::text`, che
nessun cast utente può intercettare. Effetti visibili:

- le definizioni (viste, default, tipi) compaiono con lo schema esplicito,
  `public.clienti` invece di `clienti`; anche la destinazione rilegge così.
  Un piano di una release che rende le definizioni in modo diverso (per
  esempio una 0.2.x) viene rifiutato al preflight (`catalog_rendering`):
  **usare la stessa release sui due lati**;
- una tabella con una policy RLS che si applica al ruolo di backup fa
  **fallire** la corsa (`query would be affected by row-level security policy
  for table "…"`) invece di valutare la policy e copiare in silenzio solo le
  righe che lascia vedere. Per quelle tabelle serve un ruolo che la policy non
  tocca: il proprietario, un superutente o un ruolo `BYPASSRLS`
  (`pg_read_all_data` **non** basta).

Difesa aggiuntiva a costo zero, che il proprietario di un database non può
annullare:

```sql
ALTER ROLE backup_readonly SET search_path = pg_catalog;
```

**Destinazione — utente amministrativo.** Crea ruoli e database, applica
proprietà e privilegi: in pratica `CREATEROLE` + `CREATEDB`, e superutente se si
devono ripristinare ACL a livello di database.

## Spazio su disco della sorgente

La corsa non chiede alla sorgente **nessuno spazio temporaneo**: le tabelle
escono in ordine fisico (`COPY (SELECT … FROM t) TO STDOUT`, senza `ORDER BY`),
quindi PostgreSQL non ordina e non scrive file in `base/pgsql_tmp`, e il primo
byte di una tabella grande parte subito. La rilettura della destinazione non
confronta i byte (l'ordine delle righe sui due lati è diverso) ma un'impronta
delle righe indipendente dall'ordine: stesse righe, stessi byte, stessa
impronta.

Una release precedente ordinava ogni tabella sul testo dell'intera riga: su una
tabella di documenti (`bytea`) l'ordinamento riempiva il disco della sorgente
prima di inviare un byte (`could not write to file
"base/pgsql_tmp/…": No space left on device`). Le due release non si
riconoscono a vicenda: il preflight lo dice (`catalog_rendering`).

Due protezioni in più non dipendono dal fatto che le query del tool siano
scritte bene:

- **`work_mem=64MB`** nelle sessioni di sorgente. Le sole query che ordinano o
  aggregano sono quelle sul catalogo di sistema; con il `work_mem` del server
  (spesso 4 MB) un catalogo di migliaia di tabelle finiva già su disco. Un
  ordinamento prende solo la memoria che gli serve, quindi su un catalogo
  normale il valore non costa nulla.
- **`temp_file_limit=0`** nelle sessioni di sorgente, quando il ruolo può
  impostarlo: da quel momento il server **rifiuta** qualunque istruzione del
  backup che scriverebbe anche un solo byte di file temporaneo, invece di
  lasciarle riempire il disco. Il log della sorgente dice quale dei due casi
  vale:

  ```
  source sessions refuse temporary files (temp_file_limit = 0): ...
  source role rb_reader may not lower temp_file_limit; to have the server refuse every temporary file of a backup: ...
  ```

  Solo un superutente può abbassare `temp_file_limit`; da PostgreSQL 15 anche
  un ruolo che ne ha il permesso. Per un ruolo di sola lettura:

  ```sql
  GRANT SET ON PARAMETER temp_file_limit TO rb_reader;   -- PostgreSQL 15+
  ALTER ROLE rb_reader SET temp_file_limit = 0;           -- qualunque versione
  ```

  Il ruolo senza permesso non invia mai il `SET` (nessun `ERROR` nel log del
  server a ogni connessione). Il backup funziona comunque, perché nessuna sua
  istruzione ha bisogno di file temporanei; il permesso serve ad avere la
  garanzia applicata dal server.

`e2e/postgres_no_temp_files.sh` (T-PG-NOTEMP-LARGE) lo verifica dal vivo: una
tabella `bytea` da 256 MiB e mille tabelle, con `work_mem=64kB` sul server, un
backup a freddo e uno a caldo, e zero file temporanei contati da
`pg_stat_database`. La query ordinata della 1.5.2, nella stessa situazione,
viene fermata da `temp_file_limit`.

## `--overwrite`: cosa distrugge e quando

Con `--overwrite` la destinazione, **prima** che arrivi il primo byte di
payload, blocca le nuove connessioni ai database di destinazione, termina le
sessioni attive e li ricrea da zero.

Conseguenze da mettere in conto:

- non è un "riprova senza rischi": il contenuto precedente è già stato eliminato
  quando il trasferimento comincia;
- se il ripristino fallisce — a metà del caricamento o dopo, alla verifica — il
  modulo rimuove anche ciò che aveva creato, quindi il database resta
  **assente**, non a metà né non verificato (a meno di `--keep-uncertified`,
  vedi sotto);
- i **ruoli** creati da un'esecuzione fallita restano, e quelli che esistevano
  restano con gli attributi della sorgente: vanno sistemati a mano se il
  cluster deve tornare esattamente allo stato precedente.

Se il contenuto precedente deve sopravvivere a un tentativo fallito: fare prima
uno snapshot proprio, oppure ripristinare su un nome di database nuovo e
commutare dopo.

L'overwrite va **confermato con il nome del server**, `host:porta` così come
passati a `--host`/`--port` (per esempio `pg-dest.internal:5432`): al terminale,
scrivendolo dopo aver controllato il riquadro di conferma, oppure in anticipo
con `--confirm-overwrite pg-dest.internal:5432`. `--yes` da solo non basta: un
overwrite non confermato viene rifiutato prima di toccare il cluster. Dettagli in
[Conferma dell'overwrite](02-trasporto.md#conferma-delloverwrite---overwrite).

```bash
rust-backup postgres destination --to coord:7835 --channel pg --host pg-dest.internal \
  --user postgres --admin --yes --overwrite --confirm-overwrite pg-dest.internal:5432
```

## Ripristino non certificato (`--keep-uncertified`)

Un ripristino è certificato solo dalla riga `RESTORE VERIFIED`. Quando manca —
la rilettura non coincide (exit `5`), la sorgente è cambiata durante
l'esecuzione (exit `6`), il trasferimento si interrompe — la destinazione per
default **elimina i database che questa esecuzione aveva creato** (compresi
quelli ricreati da `--overwrite`): blocca le nuove connessioni
(`ALLOW_CONNECTIONS false`), termina le sessioni e li elimina (`DROP
DATABASE`). Un database che non ha creato non viene mai toccato.

Con `--keep-uncertified` (o `keep_uncertified: true` nel YAML) quei database
**restano**, aperti alle connessioni, per ispezionarli o per capire cosa non
torna. Ciascuno è nominato in una riga `ERROR`, e l'esecuzione fallisce
comunque con lo stesso codice:

```text
ERROR the restore was not certified; the database this run created is KEPT (--keep-uncertified) and holds a complete but UNVERIFIED copy — do not use it as a backup; drop it with DROP DATABASE when done inspecting it database=rizzola
ERROR restore failed; the partially restored database this run created is KEPT (--keep-uncertified) and holds an INCOMPLETE copy with no verification evidence — drop it with DROP DATABASE before retrying database=rizzola
```

La prima riga è il caso di una copia caricata per intero ma non verificata; la
seconda di un caricamento interrotto, quindi **incompleto**. In nessuno dei due
casi è un backup: va eliminato prima di riprovare (o si riprova con
`--overwrite`).

```bash
rust-backup postgres destination --to coord:7835 --channel pg --host pg-dest.internal \
  --user odoo --admin --yes --keep-uncertified
```

Il flag riguarda solo la destinazione; la sorgente non cambia comportamento.

## Ripristino best effort (`--dangerous-skip-verify`)

Con `--dangerous-skip-verify` (o `dangerous_skip_verify: true` nel YAML) la
destinazione ripristina tutto ciò che il server accetta e registra il resto,
senza fermarsi e senza rileggere nulla. Le regole comuni a tutti i moduli —
guardie, esito, rapporto, compatibilità — sono in
[Ripristino best effort](README.md#ripristino-best-effort---dangerous-skip-verify).
È la strada per una destinazione che non può ricevere una copia certificata,
per esempio un **server più vecchio della sorgente**:

```bash
# sorgente PostgreSQL 16, destinazione PostgreSQL 13
RUST_BACKUP_PASSWORD=… rust-backup postgres destination --to coord:7835 --channel pg \
  --host pg13.internal --user postgres --admin --yes --dangerous-skip-verify
```

Cosa succede, passo per passo:

- **Preflight.** I controlli falliti — versione del server più vecchia, una
  versione di estensione che la destinazione non ha, un locale che non può
  ricreare — vengono registrati (`preflight check server_version: …`) e il
  ripristino prosegue. La guardia `database:<nome>` no: un database che esiste
  già rifiuta il piano (exit `3`) a meno di `--overwrite`, che lo ricrea come
  sempre.
- **Ruoli e struttura.** Ogni istruzione (ruoli, tablespace, database, schemi,
  tipi, tabelle, funzioni, proprietà, privilegi) va da sola: quella che il
  server rifiuta è registrata con il suo testo e l'errore (`apply DDL: CREATE
  TABLE … : ERROR 42704: type "int4multirange" does not exist`) e si passa alla
  successiva. Gli oggetti che dipendono da uno rifiutato falliscono a loro
  volta e vengono registrati uno per uno. Un database che non può essere
  creato è registrato una volta (`connect to database … (none of its objects or
  tables is restored)`), con tutto ciò che conteneva.
- **Dati.** Prima del `COPY` ogni tabella viene cercata sulla destinazione con
  le colonne del piano; se non c'è (non è stata creata, o è diversa) è
  registrata (`table "public"."ranges": … the table is not on the destination
  as the plan has it`) e il suo flusso scartato. Un `COPY` che il server
  rifiuta a metà (una riga che viola un vincolo, un valore che il tipo non
  accetta) viene annullato **dal server**: quella tabella resta vuota, è
  registrata, e il caricamento passa alla successiva. Una connessione che il
  rifiuto lascia inutilizzabile, o che cade, viene riaperta; se non si riapre,
  è registrato che le tabelle rimanenti di quel database non vengono caricate.
- **Indici, vincoli, viste materializzate.** Ogni istruzione della fase
  `finalize:` va da sola come quelle della struttura: un indice o un vincolo
  che non si costruisce (per esempio `UNIQUE NULLS NOT DISTINCT` su un server
  prima del 15) è registrato e gli altri vengono costruiti.
- **Nessuna rilettura.** Le righe non vengono contate né confrontate, le viste
  materializzate non vengono contate, il catalogo non viene riletto: nella
  riga finale non ci sono `rows verified:` né `deviation:`.
- **Nulla viene rimosso.** I database creati dalla corsa restano, a fine corsa,
  dopo un errore e su interruzione; `--keep-uncertified` non serve. Quanto i
  dati di una tabella fossero completi lo dice solo il rapporto.

Cosa resta escluso anche in best effort: la sorgente (solo letture, audit come
sempre), e ciò che l'analisi della sorgente rifiuta (vedi
[Oggetti che fanno fallire l'analisi](#oggetti-che-fanno-fallire-lanalisi-di-proposito)):
quello si decide prima che esista un piano.

## TLS verso PostgreSQL

`require`, `verify-ca` e `verify-full` usano rustls e verificano **sempre** sia
la catena sia il nome host: si comportano tutti e tre come `verify-full`. È più
severo di libpq (dove `require` cifra senza verificare e `verify-ca` non
controlla il nome): un certificato self-signed o con hostname sbagliato viene
rifiutato in tutte e tre le modalità. Fallisce chiuso, mai aperto.

Le CA accettate sono quelle pubbliche incorporate nel binario (il bundle
Mozilla di `webpki-roots`) più quella passata con `sslrootcert`. Lo store del
sistema non viene letto: un server con una CA privata richiede sempre
`sslrootcert`.

Con una CA privata:

```bash
rust-backup postgres source … --sslmode verify-full -P sslrootcert=/run/secrets/postgres-ca.pem
```

## Anteprima senza trasferire nulla

```bash
RUST_BACKUP_PASSWORD='…' rust-backup plan postgres \
  --host pg-sorgente --user backup_readonly --database app
```

Apre la sorgente in sola lettura, stampa il piano su stdout e termina: nessun
trasporto, nessuna destinazione. Vedi [08 — Dry-run `plan`](08-plan.md).

## In container

```bash
docker run --rm --network host \
  -e RUST_BACKUP_PASSWORD="$SOURCE_PG_PASSWORD" \
  ghcr.io/manprint/rust-backup:latest postgres source \
  --to 127.0.0.1:7835 --channel pg-prod --secret-file /run/secrets/rb \
  --host 127.0.0.1 --port 5432 --user backup_readonly --database app

docker run --rm --network host \
  -e RUST_BACKUP_PASSWORD="$DEST_PG_PASSWORD" \
  ghcr.io/manprint/rust-backup:latest postgres destination \
  --to 127.0.0.1:7835 --channel pg-prod --secret-file /run/secrets/rb \
  --host 127.0.0.1 --port 55432 --user postgres --admin --yes
```

Il segreto va montato nel container (`-v /etc/rust-backup/coordination.secret:/run/secrets/rb:ro`);
vedi [09 — Docker e Compose](09-docker.md).

## In sessione YAML

```yaml
parallel_targets: 2
fail_fast: true
targets:
  - module: postgres
    role: source
    transport: &trasporto
      to: coordinatore.example:7835
      channel: pg-prod
      secret: CAMBIAMI
    params:
      host: pg-source.internal
      port: 5432
      user: backup_readonly
      password: CAMBIAMI
      database: app
      sslmode: require

  - module: postgres
    role: destination
    transport: *trasporto
    params:
      host: pg-destination.internal
      user: postgres
      password: CAMBIAMI
      sslmode: require
      admin: true
      overwrite: false
    auto_accept: true
```

Modello pronto: [examples/postgres-session.yml](../../examples/postgres-session.yml).
Schema completo in [07 — Sessioni YAML](07-sessioni-yaml.md).

## Errori frequenti

| Sintomo | Causa e rimedio |
|---------|-----------------|
| exit `2`, `configuration error` | manca `--host`/`--user` o un parametro non è del tipo atteso (attenzione ai numeri passati con `-P`: usare `-P 'password="123456"'`) |
| exit `3`, preflight: database già presente | serve `--overwrite`, oppure ripristinare su un cluster/nome pulito |
| exit `3`, privilegi insufficienti | l'utente di destinazione non è amministrativo: aggiungere `--admin` e i diritti `CREATEROLE`/`CREATEDB` |
| analisi rifiutata per una sequenza | manca `SELECT`/`USAGE` sulla sequenza indicata sul lato sorgente |
| analisi rifiutata per oggetti non supportati | vedi la sezione dedicata: valutare `-P allow_unsupported_objects=true` sapendo cosa si perde |
| `query would be affected by row-level security policy for table "…"` | la tabella ha una policy RLS che si applica al ruolo di backup, e la sorgente non la valuta mai (`row_security=off`): usare per quella tabella un ruolo che la policy non tocca — proprietario, superutente o `BYPASSRLS` |
| `I-IMMUT guard refused a statement on the source (… is outside the function allowlist)` | quasi sempre la condizione che un'estensione ha registrato con `pg_extension_config_dump` chiama una funzione: la sorgente non la esegue. Segnalare il caso (nome dell'estensione e condizione) |
| exit `3`, preflight `catalog_rendering` | sorgente e destinazione sono di release che rendono le definizioni in modo diverso (per esempio una 0.2.x e una 1.0): aggiornare entrambi i lati alla stessa release |
| analisi rifiutata per `default privileges (ALTER DEFAULT PRIVILEGES)` | regole sui privilegi degli oggetti *futuri*, quelli esistenti sono copiati: vedi [Caso frequente: `ALTER DEFAULT PRIVILEGES`](#caso-frequente-alter-default-privileges) |
| exit `6` | la sorgente è cambiata durante l'esecuzione: fermare la scrittura sul cluster di origine e ripetere, oppure — se la sorgente deve restare in linea — usare [`--hot-backup`](#backup-a-caldo---hot-backup) su entrambi i lati |
| exit `3`, `pass --hot-backup to the destination` | la sorgente ha fatto un backup a caldo: aggiungere `--hot-backup` anche alla destinazione |
| `temporary file size exceeds temp_file_limit (0kB)` (`rust-backup forbids temporary files on the source`) | un'istruzione del backup avrebbe scritto un file temporaneo sulla sorgente e il server l'ha fermata invece di riempire il disco (vedi [Spazio su disco della sorgente](#spazio-su-disco-della-sorgente)). Con le query attuali può succedere solo con un catalogo enorme, oltre i 64 MB di `work_mem` per una query sul catalogo: segnalarlo, con il messaggio completo |
| exit `5` | la rilettura della destinazione non coincide: **il ripristino non è valido**, non usarlo |
| exit `5`, `catalog.roles["odoo"].replication source=false destination=true` (o `bypassrls`) | release 1.8.0 o precedente con un ruolo già presente sulla destinazione (il superutente di un container `POSTGRES_USER=odoo`): aggiornare: dalla 1.8.1 il ruolo riceve gli attributi della sorgente. Vedi [Ruoli già presenti sulla destinazione](#ruoli-già-presenti-sulla-destinazione) |
| `deviation: role "…" keeps …` nella riga `RESTORE VERIFIED` | un ruolo che esisteva già sulla destinazione è rimasto diverso dalla sorgente in quel solo campo, di proposito o perché il server ha rifiutato la modifica: il ripristino è valido, la riga dice cosa e perché |
| exit `5`, `views[…].definition differs at character N` | la vista restaurata non si rende come la destinazione rende il testo della sorgente (ogni definizione viene ridisegnata sulla destinazione con una vista temporanea prima del confronto); il messaggio mostra le due parti attorno al primo carattere diverso e una riga `note:` elenca, con il motivo, ogni vista che non è stato possibile ridisegnare |
| exit `5`, `constraints[…].definition` o `indexes[…].definition differs at character N` | un vincolo `CHECK`/`EXCLUDE` o un indice restaurato non si rende come la destinazione rende il testo della sorgente. La differenza di sola resa (`ARRAY['a'::character varying]::text[]` contro `'a'::character varying::text`, tipica di Odoo) è assorbita dalla 1.3.6 con una tabella temporanea di prova; se l'errore resta, la riga `note:` dice se la prova è fallita e perché |

Tabella completa dei codici: [11 — Codici di uscita](11-codici-uscita.md).

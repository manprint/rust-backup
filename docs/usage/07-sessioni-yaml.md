# 07 — Sessioni YAML (`rust-backup run`)

Un file di sessione descrive **uno o più target** (lato sorgente, lato
destinazione, o entrambi) e li esegue con un solo comando. È la forma adatta a
cron, systemd timer e pipeline di CI.

## Caso minimal

Il file minimo eseguibile contiene un solo target:

```yaml
# sessione.yml
targets:
  - module: filesystem
    role: source
    transport:
      to: 127.0.0.1:7835
      channel: demo
    params:
      root: /srv/data
```

```bash
rust-backup run --config sessione.yml
```

Se nello **stesso** file stanno sorgente e destinazione dello stesso canale,
serve obbligatoriamente `parallel_targets: 2` (o più): i due lati devono girare
insieme per incontrarsi.

```yaml
parallel_targets: 2
targets:
  - module: filesystem
    role: source
    transport: { to: 127.0.0.1:7835, channel: demo }
    params: { root: /srv/data }
  - module: filesystem
    role: destination
    transport: { to: 127.0.0.1:7835, channel: demo }
    params: { root: /srv/restore }
    auto_accept: true
```

## Flag di `rust-backup run`

| Flag | Variabile | Default | A cosa serve |
|------|-----------|---------|--------------|
| `--config <file.yml>` | `RUST_BACKUP_CONFIG` | — (obbligatorio) | percorso del file di sessione |
| `--parallel-targets <n>` | `RUST_BACKUP_PARALLEL_TARGETS` | valore del file, altrimenti `1` | quanti target far girare contemporaneamente. Sovrascrive il valore del file; `1` significa esecuzione sequenziale nell'ordine scritto |
| `--fail-fast` | `RUST_BACKUP_FAIL_FAST` | valore del file, altrimenti falso | al primo target fallito smette di avviarne altri; quelli già in corso arrivano comunque in fondo |
| `-v`, `-vv` | — | `info` | verbosità |

## Schema completo del file

```yaml
# Numero massimo di target eseguiti contemporaneamente.
# 1 = sequenziale e deterministico. Serve >= 2 se il file contiene
# sorgente e destinazione dello stesso canale.
parallel_targets: 2

# Al primo fallimento non avvia altri target; quelli già avviati proseguono.
fail_fast: true

targets:
  - module: postgres          # postgres | mongodb | filesystem | s3
    role: source              # source | destination

    transport:
      to: coordinatore.example:7835   # obbligatorio (https:// per il TLS)
      channel: pg-prod                # obbligatorio, uguale sui due lati
      secret: CAMBIAMI                # opzionale, deve combaciare col server
      carriers: 1                     # default 1, intervallo 1..=32
      udp: true                       # default true
      insecure: false                 # default false, solo per test
      max_rate: 20000000              # opzionale, byte/s; assente o 0 = illimitato

    params:                    # parametri specifici del modulo (vedi le sue pagine)
      host: pg-source.internal
      port: 5432
      user: backup_readonly
      password: CAMBIAMI
      database: app
      sslmode: require
      # solo destinazione: source (default) | default
      extension_version: source
      # tutti i moduli, su entrambi i lati: backup a caldo di una sorgente in linea
      hot_backup: false
      # solo filesystem, solo sorgente: accetta l'aggiornamento dell'atime
      allow_atime_updates: false
      # postgres, mongodb, filesystem, solo sorgente: letture parallele
      # dell'audit di immutabilità (1..=64, default 4)
      audit_jobs: 4
      # solo postgres, solo destinazione: tiene i database di un ripristino
      # non certificato invece di eliminarli (l'esecuzione fallisce comunque)
      keep_uncertified: false
      # tutti i moduli, solo destinazione: PERICOLOSO — ripristino best effort,
      # mai verificato: ogni fallimento è registrato e si prosegue, nulla di
      # ciò che è scritto viene rimosso, un rapporto finale elenca i fallimenti;
      # il target finisce "done, NOT VERIFIED" e conta come riuscito
      dangerous_skip_verify: false

    auto_accept: false         # true = come --yes; ignorato sul lato sorgente
    # solo destinazione con overwrite: true — come --confirm-overwrite: il nome
    # della destinazione (host:porta, bucket, radice). auto_accept NON basta.
    confirm_overwrite: "pg-dest.internal:5432"

# Una sezione `server:` può esistere nel file, ma `run` la RIFIUTA:
# il coordinatore si avvia sempre con `rust-backup server`.
```

Campi obbligatori: `module`, `role`, `transport.to`, `transport.channel` e i
parametri obbligatori del modulo. Tutto il resto ha un default.

### Ancore YAML per non ripetere il trasporto

```yaml
parallel_targets: 2
targets:
  - module: postgres
    role: source
    transport: &trasporto
      to: coordinatore.example:7835
      channel: pg-prod
      secret: CAMBIAMI
    params: { host: pg-source.internal, user: backup_readonly, password: CAMBIAMI, database: app }
  - module: postgres
    role: destination
    transport: *trasporto
    params: { host: pg-dest.internal, user: postgres, password: CAMBIAMI, admin: true }
    auto_accept: true
```

## Esecuzione sequenziale o parallela

- `parallel_targets: 1` → i target partono **uno alla volta, nell'ordine
  scritto**. Utile quando ogni target è un lato solo (l'altro gira su un altro
  host) e si vuole un ordine deterministico.
- `parallel_targets: N > 1` → fino a N target contemporanei; appena uno finisce
  parte il successivo.
- Con `fail_fast: true` il primo errore blocca gli avvii successivi: i target
  ancora in coda non partono e sono elencati come `not started (fail_fast: an
  earlier target failed)`, nel riquadro di stato e nel messaggio finale
  (`fail_fast: N target(s) not started (target …)`). I target **già in corso
  non vengono mai interrotti**: arrivano in fondo, e un ripristino che stava
  andando bene viene certificato. Fermarli a metà lascerebbe solo copie
  parziali senza verifica — fino alla 1.8.0 un errore di PostgreSQL in
  verifica annullava anche il trasferimento S3 della stessa sessione.
- Senza `fail_fast` la sessione prova comunque tutti i target, anche in
  sequenza (`parallel_targets: 1`), e riepiloga alla fine.
- Un target che va in panico fallisce da solo, con il suo nome: gli altri
  proseguono.

Quando più target falliscono, la sessione esce con il codice del fallimento
**più grave**, nell'ordine: sorgente modificata (`6`) → integrità/apply/verify
(`5`) → preflight (`3`) → piano rifiutato (`4`) → connessione (`7`) →
configurazione (`2`) → altro (`1`). Il messaggio elenca tutti i target falliti,
uno per riga, ciascuno con il suo errore.

### Quando avviare la destinazione: stato dei piani

Con `parallel_targets: N > 1` la sessione lato sorgente dice quando **tutti** i
piani sono pronti, cioè quando ogni target sorgente ha finito audit e analisi ed
è in attesa della destinazione. La riga compare una volta sola:

```text
ALL SOURCE PLANS READY (3/3): start the destination now
```

Se un target sorgente fallisce prima di avere il piano, la riga diventa
`SOURCE PLANS SETTLED: 2/3 ready, 1 failed before its plan (see its error); the
destination can start for the ready ones`.

Ogni minuto, e subito dopo quella riga, la sessione stampa lo stato di ogni
target:

```text
session status: source plans ready 2/3
  target 0 postgres/Source channel=fiera: PLAN READY, waiting for the destination
  target 1 mongodb/Source channel=mongo-fiera: running (transfer)
  target 2 filesystem/Source channel=fiera-fs: preparing the plan (audit)
```

Gli stati possibili sono:
- `queued, starts when one of the N parallel slots frees`
- `preparing the plan (audit|analyze|connecting)`
- `PLAN READY, waiting for the destination`
- `running (<fase>)`
- `done (verified)`
- `done, NOT VERIFIED (--dangerous-skip-verify: see its report)`: ripristino
  best effort arrivato alla fine; conta come riuscito (non fa scattare
  `fail_fast`), ma non è una copia certificata
- `FAILED (see its error)`
- `not started (fail_fast: an earlier target failed)`

Se `parallel_targets` è minore del numero di target sorgente, all'avvio compare
un `WARN`: i piani non possono essere tutti pronti nello stesso momento, perché
un target in coda parte solo quando uno in corso finisce.

## Sorgente e destinazione su host diversi

È il caso normale in produzione: un file per host, ciascuno con il solo target
locale.

```yaml
# host-sorgente.yml
targets:
  - module: postgres
    role: source
    transport: { to: coordinatore.example:7835, channel: pg-prod, secret: CAMBIAMI }
    params: { host: localhost, user: backup_readonly, password: CAMBIAMI, database: app }
```

```yaml
# host-destinazione.yml
targets:
  - module: postgres
    role: destination
    transport: { to: coordinatore.example:7835, channel: pg-prod, secret: CAMBIAMI }
    params: { host: localhost, user: postgres, password: CAMBIAMI, admin: true }
    auto_accept: true
```

## Il file YAML come strato sottostante di un comando singolo

`--config` esiste anche sui comandi di modulo: il target che ha lo stesso
`module` e lo stesso `role` viene usato come base, e ciò che si passa da CLI o
da ambiente lo sovrascrive campo per campo.

```bash
# Prende tutto da sessione.yml ma cambia il canale e accetta il piano
rust-backup postgres destination --config sessione.yml --channel pg-collaudo --yes
```

Questo è il modo pulito per tenere le costanti in un file e variare solo il
poco che cambia fra un'esecuzione e l'altra.

## Sicurezza del file

Il file contiene segreti in chiaro (password dei backend, chiavi S3, segreto del
trasporto). Nei log e negli errori questi valori sono oscurati (`[REDACTED]`),
ma il file no:

```bash
cp examples/postgres-session.yml /secure/path/postgres-session.yml
chmod 600 /secure/path/postgres-session.yml
```

Tenerlo fuori dal controllo di versione, oppure generarlo da un secret manager
immediatamente prima dell'uso.

`rust-backup run` legge i target **solo dal file**: `RUST_BACKUP_PASSWORD`,
`RUST_BACKUP_SECRET_FILE` e le altre variabili dei target non vengono
applicate, e un campo obbligatorio assente dal file è un errore di
configurazione anche se la variabile è impostata. Per tenere i segreti fuori
dal file si esegue ogni target come comando di modulo con lo stesso file come
base: lì le variabili d'ambiente hanno la precedenza sul file.

```bash
RUST_BACKUP_PASSWORD="$PG_PASSWORD" \
RUST_BACKUP_SECRET_FILE=/run/secrets/rb \
  rust-backup postgres source --config sessione.yml
```

## Modelli pronti

- [examples/filesystem-session.yml](../../examples/filesystem-session.yml)
- [examples/postgres-session.yml](../../examples/postgres-session.yml)
- [examples/mongodb-session.yml](../../examples/mongodb-session.yml)
- [examples/s3-session.yml](../../examples/s3-session.yml)
- [examples/session.yml](../../examples/session.yml) — sessione mista

## Errori frequenti

| Sintomo | Causa e rimedio |
|---------|-----------------|
| `` `run --config` does not start `server:` `` | rimuovere la sezione `server:` e avviare il coordinatore a parte |
| `invalid module params: missing field …` | il campo manca dal file. Con `run` le variabili d'ambiente dei target non contano: va scritto nel file, oppure il target va eseguito come comando di modulo con `--config` |
| la sessione resta appesa | file con i due lati dello stesso canale e `parallel_targets: 1`: portarlo ad almeno 2 |
| la sorgente fallisce con `the coordination server no longer has this source registered` | il coordinatore ha rimosso la registrazione perché non riceveva heartbeat da 60 s (rete interrotta, processo bloccato) o perché è stato riavviato. Nel log del coordinatore c'è `control substream silent past deadline; reaping channel id=…`. Riavviare la sorgente |
| `YAML parse: …` (exit `2`) | errore di sintassi o campo con tipo sbagliato (per esempio `port` fra virgolette) |
| `unknown module 'xyz'` | `module` non è uno fra `postgres`, `mongodb`, `filesystem`, `s3` |
| la destinazione rifiuta il piano (exit `4`) o resta in attesa di conferma | manca `auto_accept: true` nel target: `run` non ha un `--yes` |
| `--overwrite without a terminal to confirm it` (exit `2`) | target con `overwrite: true` senza `confirm_overwrite`: verificare la destinazione e aggiungere `confirm_overwrite:` con il nome indicato nel messaggio. `auto_accept` non conferma un overwrite ([dettagli](02-trasporto.md#conferma-delloverwrite---overwrite)) |
| `--confirm-overwrite names "…", but this run would overwrite "…"` (exit `2`) | `confirm_overwrite` non corrisponde alla destinazione dei `params`: uno dei due puntamenti è sbagliato. Nulla è stato toccato |

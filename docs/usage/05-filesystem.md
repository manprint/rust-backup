# 05 — Filesystem (alberi di directory POSIX)

Copia 1:1 di un albero di directory dalla sorgente a una root di destinazione
**vuota**. Permessi, link e date sono preservati; l'ownership (uid/gid) è
preservata quando la destinazione ha i privilegi per farlo. È l'unico modulo che
sfrutta più carrier paralleli (fino a 32).

## Caso minimal

```bash
# sorgente: sola lettura; l'albero deve essere dell'utente che la esegue
# (per file di altri utenti: root, vedi "Access time e O_NOATIME")
rust-backup filesystem source --to 127.0.0.1:7835 --channel fs --root /srv/data

# destinazione: la root deve essere assente o vuota…
rust-backup filesystem destination --to 127.0.0.1:7835 --channel fs --root /srv/restore --yes

# …oppure --overwrite ne cancella il contenuto prima di ripristinare, confermato
# con la radice stessa (al terminale, o in anticipo con --confirm-overwrite)
rust-backup filesystem destination --to 127.0.0.1:7835 --channel fs --root /srv/restore --yes \
  --overwrite --confirm-overwrite /srv/restore
```

Se l'albero contiene file di utenti diversi da quello che esegue la
destinazione, questo caso minimal fallisce in preflight: servono i privilegi
(`sudo`) oppure la rinuncia esplicita all'ownership (vedi sotto).

## Caso tipico in produzione

```bash
# sorgente, 4 carrier paralleli
rust-backup filesystem source \
  --to https://coordinatore.example:7835 --channel fs-prod \
  --secret-file /etc/rust-backup/coordination.secret \
  --carriers 4 --root /srv/data

# destinazione: root/CAP_CHOWN per ripristinare uid/gid esatti
sudo rust-backup filesystem destination \
  --to https://coordinatore.example:7835 --channel fs-prod \
  --secret-file /etc/rust-backup/coordination.secret \
  --carriers 4 --root /srv/restore --yes
```

## Parametri del modulo

| Flag | Variabile | Default | Lato | A cosa serve |
|------|-----------|---------|------|--------------|
| `--root <percorso>` | `RUST_BACKUP_ROOT` | — (obbligatorio) | entrambi | sorgente: directory da copiare. Destinazione: directory in cui ripristinare, che deve essere **assente o vuota** |
| `--overwrite[=bool]` | `RUST_BACKUP_OVERWRITE` | falso | destinazione | se la root non è vuota, **cancella tutto il suo contenuto** dopo il preflight e prima del primo byte, poi ripristina. Va confermato con la radice. Vedi la sezione su `--overwrite` più sotto |
| `--no-preserve-ownership[=bool]` | `RUST_BACKUP_NO_PRESERVE_OWNERSHIP` | falso (cioè: ownership preservata) | destinazione | rinuncia esplicita al ripristino di uid/gid. I file diventano dell'utente che esegue il processo; contenuti, permessi, date e link restano verificati |
| `--allow-atime-updates[=bool]` | `RUST_BACKUP_ALLOW_ATIME_UPDATES` | falso | sorgente | accetta che la lettura aggiorni l'**access time** di file e directory. Serve solo quando il processo non è proprietario dei file o delle directory e non ha `CAP_FOWNER`: in quel caso `O_NOATIME` viene rifiutato dal kernel e senza questo flag la corsa termina prima di trasferire qualsiasi byte |
| `--audit-jobs <n>` | `RUST_BACKUP_AUDIT_JOBS` | `4` | sorgente | thread con cui l'audit di immutabilità legge e calcola l'hash dei file (1–64). Vedi [Costo dell'impronta](#costo-dellimpronta-e-limiti-di-perimetro) |
| `--hot-backup[=bool]` | `RUST_BACKUP_HOT_BACKUP` | falso | entrambi | backup **a caldo** di un albero che resta in uso: niente audit di immutabilità, i file cambiati mentre vengono letti sono saltati invece di far fallire la copia; la destinazione deve passarlo anch'essa. Vedi [Backup a caldo](#backup-a-caldo---hot-backup) |
| `--dangerous-skip-verify[=bool]` | `RUST_BACKUP_DANGEROUS_SKIP_VERIFY` | falso | destinazione | **pericoloso**: ripristino *best effort*, mai verificato. Ogni file, directory, link, metadato o controllo di preflight che fallisce viene registrato e il ripristino prosegue; nulla di ciò che ha scritto viene rimosso, nemmeno un file parziale; alla fine un rapporto elenca cosa è fallito, exit `0` con `status="unverified"`. La sorgente resta in sola lettura e sottoposta all'audit. Vedi [Ripristino best effort](#ripristino-best-effort---dangerous-skip-verify) |
| `--follow-symlinks[=bool]` | `RUST_BACKUP_FOLLOW_SYMLINKS` | falso | entrambi | **rifiutato da questa build**: seguire un link potrebbe uscire dalla root dichiarata e non preserverebbe il link come tale. I symlink vengono comunque copiati *come symlink* |
| `--preserve-xattr[=bool]` | `RUST_BACKUP_PRESERVE_XATTR` | falso | entrambi | **rifiutato da questa build**: gli attributi estesi saranno supportati quando esisterà un'implementazione sicura compatibile con `forbid(unsafe_code)` |
| `-P preserve_ownership=true\|false` | — | `true` | destinazione | stesso parametro di `--no-preserve-ownership`, ma con il nome positivo: è la forma usata nello YAML |

Valgono inoltre tutti i flag di trasporto di [02 — Trasporto](02-trasporto.md).
Qui `--carriers` è utile davvero: fino a **32**.

### Access time e `O_NOATIME`

La sorgente apre ogni file con `O_NOATIME`, ed elenca ogni directory attraverso
un descrittore aperto anch'esso con `O_NOATIME`: una copia non lascia traccia
nemmeno nell'access time. Le directory contano quanto i file: elencarle è una
lettura, e la sorgente lo fa tre volte per corsa (analisi, impronta prima e
dopo). Il kernel concede `O_NOATIME` solo al proprietario (o a chi ha
`CAP_FOWNER`): su un albero altrui la `open` risponde `EPERM` e la lettura
**cambierebbe** l'atime, cioè modificherebbe la sorgente. Senza il flag la corsa
si ferma subito, durante l'analisi o la prima impronta:

```text
[Analyze] cannot open /srv/data/file.bin without updating its access time
(O_NOATIME needs file ownership or CAP_FOWNER); run as the file owner or root,
or pass --allow-atime-updates to accept atime changes on the source
[Analyze] cannot list /srv/data/spool without updating its access time
(O_NOATIME needs ownership or CAP_FOWNER); run as the directory owner or root,
or pass --allow-atime-updates to accept atime changes on the source
```

Rimedi, in ordine di preferenza: eseguire come proprietario dei file o come
root, oppure passare `--allow-atime-updates` per accettare la modifica. Con il
flag la corsa prosegue e stampa una volta:

```text
WARN atime updates on the source accepted by --allow-atime-updates
```

Due limiti, documentati e non aggirabili dal programma:

- l'**access time dei symlink** si sposta comunque: leggere la destinazione di
  un link (`readlink`) aggiorna l'atime del link stesso e non esiste un
  equivalente di `O_NOATIME`. Se anche questo non deve cambiare, fare il backup
  attraverso un mount `noatime` (basta un bind mount in sola lettura con
  `noatime`);
- su **NFS** (e su alcuni filesystem FUSE) `O_NOATIME` è ignorato: l'atime lo
  decide il server. Anche lì serve un mount `noatime`.

### File speciali

L'albero non è fatto solo di file, directory e link. Cosa succede agli altri:

| Voce | Sorgente | Destinazione | Privilegio |
|------|----------|--------------|------------|
| FIFO (pipe con nome) | copiata come nodo, mai il suo contenuto | ricreata con modo e mtime | nessuno |
| device a caratteri / a blocchi | copiati con il loro numero di device | ricreati con `mknod` | **root o `CAP_MKNOD`** |
| socket unix | **rifiutata durante l'analisi** | — | — |

Un socket unix esiste solo finché un processo lo tiene aperto: ricrearne l'inode
darebbe un nodo morto senza nessuno in ascolto, cioè certificherebbe qualcosa
che la sorgente non ha. La corsa si ferma prima di trasferire qualsiasi byte:

```text
[Analyze] unsupported filesystem entry (a unix socket cannot be reproduced): /srv/data/app.sock
```

I device sono l'unica voce il cui ripristino richiede una capability propria. Se
manca, il **preflight** fallisce sul controllo `special_files`, prima di
scrivere qualsiasi cosa:

```text
restoring device nodes needs root or CAP_MKNOD (2 device entries in the plan)
```

Rimedio: eseguire la destinazione con `sudo` (o concederle `CAP_MKNOD`), oppure
escludere i device dall'albero copiato.

Passare `--follow-symlinks` o `--preserve-xattr` con valore vero fa terminare il
comando prima di leggere o scrivere qualsiasi cosa (exit code `7`). La sorgente
nomina il flag, la destinazione li nomina insieme:

```text
filesystem follow_symlinks is unsupported: it can escape the declared root              (sorgente)
filesystem preserve_xattr is not implemented by the safe std+nix backend               (sorgente)
filesystem follow_symlinks and preserve_xattr are not supported by this safe backend   (destinazione)
```

## Cosa viene preservato

| Attributo | Sorgente | Destinazione | Privilegi |
|-----------|----------|--------------|-----------|
| contenuto dei file | sempre | sempre | nessuno |
| permessi (rwx, setuid/setgid, sticky) | sempre | sempre | nessuno |
| mtime (anche nanosecondi e date precedenti al 1970) | sempre | sempre | nessuno |
| symlink e hardlink | sempre | ricreati | nessuno |
| **uid / gid** | sempre (registrati nel piano) | **solo se privilegiata** | root o `CAP_CHOWN` |
| xattr | non supportati | non supportati | — |

Dettagli e garanzie formali: [docs/modules/FILESYSTEM.md](../modules/FILESYSTEM.md).

Due comportamenti da conoscere:

- **La root di destinazione non viene ripristinata**: modo, proprietario e mtime
  della directory radice restano quelli con cui l'operatore l'ha creata. Vengono
  riprodotte solo le voci *interne*. Creare la root con i permessi desiderati
  prima dell'esecuzione.
- I file vengono creati privati (`0600`/`0700`) e allargati al loro modo finale
  solo dopo contenuto e ownership: non esiste una finestra in cui un file
  riservato è leggibile da tutti.

## Il caso `sudo` / ownership

Assegnare un `uid`/`gid` arbitrario è un'operazione privilegiata su Linux.

- **Con privilegi** (consigliato per backup di sistema): eseguire la
  destinazione con `sudo`. L'ownership viene ripristinata esattamente.
- **Senza privilegi**: se il piano contiene voci con uid/gid diversi da quelli
  del processo, il **preflight fallisce** con

  ```text
  exact uid/gid restore requires root or CAP_CHOWN; use --no-preserve-ownership
  to explicitly exclude ownership from the restore contract
  ```

  Si sceglie allora consapevolmente il contratto ridotto:

  ```bash
  rust-backup filesystem destination --to coord:7835 --channel fs \
    --root /srv/restore --no-preserve-ownership --yes
  ```

La **sorgente non scrive mai**: apre in sola lettura e con `O_NOATIME`, così
non tocca nemmeno gli access time. Il privilegio le serve per altro: su un
albero di altri utenti `O_NOATIME` richiede di esserne proprietario o di avere
`CAP_FOWNER`. Leggere file non leggibili all'utente richiede
`CAP_DAC_READ_SEARCH`. In pratica: root, oppure le due capability (vedi
[Access time e `O_NOATIME`](#access-time-e-o_noatime)).

## Controlli di preflight sulla destinazione

Prima di scrivere qualunque cosa, la destinazione verifica e stampa:

| Controllo | Significato |
|-----------|-------------|
| `destination-parent` | la directory che contiene la root esiste |
| `destination-empty` | la root è assente o vuota; con `--overwrite` passa anche se non lo è, e dice quante voci verranno cancellate |
| `ownership` | se il ripristino di uid/gid è richiesto, il processo può farlo |
| `special_files` | se il piano contiene device node, il processo ha root o `CAP_MKNOD` |
| `estimated-bytes` | quantità di dati da ripristinare |

## `--overwrite`: cosa cancella e quando

Senza `--overwrite` una root non vuota ferma il preflight (exit `3`):

```text
FAILED: destination root must be absent or empty; pass --overwrite to delete its existing entries first check=destination-empty
```

Con `--overwrite` il preflight lo annuncia (`--overwrite: the 12 existing
entries in /srv/restore will be deleted before the first payload byte`) e, dopo
l'accettazione del piano e **prima** del primo byte, la destinazione cancella
ogni voce contenuta nella root. Da sapere:

- la directory root **resta** (può essere un punto di mount): si cancella solo
  il suo contenuto;
- i link simbolici vengono rimossi, **mai seguiti**: ciò a cui puntano, fuori
  dalla root, non viene toccato;
- sono rifiutate una root che è un symlink, una root che non è una directory e
  `/`;
- le directory in sola lettura (per esempio quelle ricreate da un ripristino
  precedente di un albero con directory `0555`) vengono rese scrivibili dal
  proprietario, senza seguire symlink, e poi cancellate: anche senza root la
  pulizia non si ferma a metà;
- in un'esecuzione a segmenti la root viene svuotata una volta sola, prima del
  primo segmento;
- non è un "riprova senza rischi": il contenuto precedente è già cancellato
  quando il trasferimento comincia. Se il ripristino fallisce a metà, la root
  contiene un albero parziale non certificato; per ripetere basta rilanciare
  con `--overwrite`.

L'overwrite va **confermato con la radice**, esattamente come passata a
`--root` (`/srv/restore`, oppure il percorso relativo così come scritto): al
terminale o in anticipo con `--confirm-overwrite /srv/restore`. Il riquadro di
conferma mostra anche la directory reale in cui la radice si risolve quando
differisce (percorso relativo, symlink in un componente intermedio). `--yes` da
solo non basta. Dettagli in
[Conferma dell'overwrite](02-trasporto.md#conferma-delloverwrite---overwrite).

## Alberi grandi: esecuzione a segmenti

**Non c'è un limite al numero di voci.** Un albero con più di 100 000 voci
(file, directory, link, …) viene copiato in **un'unica esecuzione divisa in
segmenti**, senza nulla da configurare:

```text
the source is larger than one plan: the run is cut into 44 segments of at most 50000 items, each planned, transferred and verified in turn
```

Da qui la sorgente **aspetta la destinazione** prima di pianificare il primo
segmento (`[segment 1/44] handshake: run laid out (44 segments); waiting for the
destination …`): avviarla adesso. L'attesa dura al massimo
`RUST_BACKUP_PLAN_TIMEOUT` (600 s), poi la sorgente termina con codice `7`.

Come funziona:

1. **Una passata sui soli metadati** (nessun file viene aperto) percorre
   l'albero, ne calcola l'impronta — percorso, tipo, dimensione, permessi,
   proprietario, data di modifica, target dei link, inode, numero di link e
   **ctime** di ogni voce — e lo taglia in **intervalli di percorsi contigui**
   nell'ordine di visita (una directory, poi tutto ciò che contiene, poi la
   directory successiva), di al massimo 50 000 voci ciascuno (meno se i
   percorsi sono molto lunghi). Un albero fino a 100 000 voci resta un piano
   unico, come nelle versioni precedenti.
2. **Ogni segmento è un ciclo completo**, identico a un'esecuzione singola ma
   limitato al proprio intervallo: impronta completa del contenuto dei suoi
   file, piano, preflight, trasferimento, rilettura di verifica e di nuovo
   l'impronta. Un sottoalbero che non tocca l'intervallo non viene nemmeno
   elencato.
3. **Alla fine l'impronta dei metadati dell'intero albero viene ricalcolata**
   e confrontata con quella iniziale. Il ctime lo cambia il kernel a ogni
   scrittura sul contenuto o sui metadati di un file, e nessuna system call lo
   riporta indietro: una modifica in qualunque punto durante l'esecuzione —
   anche in un segmento già verificato, anche riscrivendo un file con la
   stessa dimensione e rimettendo la vecchia data di modifica — fa fallire
   l'esecuzione con `SOURCE-IMMUTABILITY VIOLATION` (exit code `6`).

Sulla destinazione:

- il primo segmento trova la root vuota (o la svuota con `--overwrite`); i
  successivi **non svuotano nulla** e rifiutano di partire se nel proprio
  intervallo c'è già qualcosa;
- un hard link punta sempre al primo percorso del suo inode in ordine di
  visita, quindi a un file dello stesso segmento o di uno precedente, già
  ripristinato;
- le directory che contengono voci di più segmenti (anche quelle in sola
  lettura, `0555`) vengono riaperte in scrittura per il segmento e ricevono di
  nuovo permessi, proprietario e data di modifica della sorgente subito dopo:
  alla fine l'albero è identico a quello di un'esecuzione singola.

Alla fine entrambi i lati stampano un solo `BACKUP VERIFIED` /
`RESTORE VERIFIED` con totali e numero di segmenti; il piano (e l'overwrite) si
conferma una volta sola. `rust-backup plan filesystem …` mostra il piano di
ogni segmento. **Entrambi i peer devono essere 1.2.0 o successivi**: una
destinazione più vecchia rifiuta il primo segmento prima di scrivere
qualsiasi cosa. Il limite è di 10 000 segmenti (500 milioni di voci) per
esecuzione.

Misura su un solo host (NVMe): 300 000 file (614 MB) in 21,8 s, 7 segmenti,
0,34 GB di memoria di picco per lato. La 1.1.0 rifiutava alberi oltre 200 000
voci.

## Backup a caldo (`--hot-backup`)

Di norma l'albero sorgente deve restare **fermo**: l'impronta presa all'inizio e
alla fine (contenuto dei file e metadati, ctime compreso) fa fallire con codice
`6` qualunque scrittura durante la copia. Per un albero che un'applicazione
continua a scrivere (per esempio il filestore di Odoo) la copia fallirebbe
sempre.

`--hot-backup`, su **entrambi** i lati, copia un albero che resta in uso:

```bash
rust-backup filesystem source      … --root /srv/odoo/filestore --hot-backup
rust-backup filesystem destination … --root /backup/filestore --yes --hot-backup
```

**Cosa fa.** Nessuna impronta, né prima né dopo, né per segmento. La scansione
costruisce il piano; ogni file viene poi letto **per intero** al momento del
trasferimento:

| Cosa succede al file dopo la scansione | Risultato |
|---|---|
| nulla | copiato |
| riscritto **alla stessa dimensione** | copiato come viene letto (il contenuto nuovo) |
| cresciuto o accorciato (anche durante la lettura) | **saltato** |
| rimosso, o sostituito da una directory, un link, … | **saltato** |
| creato dopo la scansione | non è nella copia |
| sparito *durante* la scansione | non entra nel piano |

Un file saltato **non** è nella copia: la destinazione scarta i byte già
arrivati e non crea nemmeno gli hard link che puntano a lui (anche in un
segmento successivo). Tutto il resto è verificato **severo come a freddo**:
ogni file ripristinato è riletto e confrontato con i byte e il digest BLAKE3
che la sorgente ha letto. Permessi, proprietario e date sono quelli della
scansione. La copia è coerente **file per file**, non come un istante unico
dell'albero.

Funziona anche con alberi grandi: i segmenti vengono pianificati uno alla
volta, ciascuno con una nuova scansione del proprio intervallo.

**Cosa stampa.** Ogni file saltato è nominato sulla sorgente (i primi 100; gli
altri a livello debug), e il totale compare su entrambi i lati; il codice resta
`0`:

```text
WARN hot backup: the source stays online and is not audited for immutability; every item is copied as it is when it is read, and one found changed or removed by then is skipped
WARN hot backup: skipped, not in the copy: file "d01/f00241" is 13487 bytes, not the 13200 it had when walked
WARN hot backup: skipped, not in the copy: file "d01/f00701" changed: [Transfer] /srv/odoo/filestore/d01/f00701: removed since the tree was walked
BACKUP VERIFIED (hot backup): destination read-back matches what the source read; the online source was not audited
RESTORE VERIFIED (hot backup): persisted destination matches what the online source sent
items skipped: 2 (changed or removed on the online source before they could be read whole; not in the copy)
```

Il piano mostra `mode=HotSnapshot`. Una destinazione avviata senza
`--hot-backup` lo rifiuta in preflight (codice `3`) prima di scrivere qualsiasi
cosa; una build precedente alla 1.3.0 non riconosce il piano.

Per una copia **1:1** fermare l'applicazione e lanciare la copia senza
`--hot-backup`: solo allora l'audit prova che l'albero non è cambiato.

## Ripristino best effort (`--dangerous-skip-verify`)

Con `--dangerous-skip-verify` (o `dangerous_skip_verify: true` nel YAML) la
destinazione scrive tutto ciò che il filesystem accetta e registra il resto,
senza fermarsi e senza rileggere nulla. Le regole comuni a tutti i moduli —
guardie, esito, rapporto, compatibilità — sono in
[Ripristino best effort](README.md#ripristino-best-effort---dangerous-skip-verify).

```bash
rust-backup filesystem destination --to coord:7835 --channel fs --root /srv/restore \
  --yes --dangerous-skip-verify
```

- **Preflight.** I controlli falliti (`ownership` senza privilegi, `special_files`
  senza `CAP_MKNOD`, …) vengono registrati e il ripristino prosegue. La guardia
  `destination-empty` no: una root non vuota rifiuta il piano (exit `3`) a meno
  di `--overwrite`, che la svuota come sempre.
- **Voci.** Una directory, un file, un link o un nodo speciale che non si può
  creare è registrato (`directory a/b`, `file a/b/c.txt`, `symlink …`) e si
  passa al successivo; una voce dentro una directory mancata fallisce a sua
  volta ed è registrata anch'essa. Un file la cui scrittura fallisce a metà (per
  esempio disco pieno) **resta** con i byte scritti, è registrato e il resto
  del suo flusso viene scartato.
- **Metadati.** Proprietario, permessi e date che non si applicano sono
  registrati per voce (`metadata of a/b/c.txt`). Un file mai creato non ha un
  secondo fallimento per i suoi metadati. Senza privilegi conviene
  `--no-preserve-ownership`: altrimenti ogni voce registra il suo `chown`
  rifiutato.
- **File illeggibili alla sorgente.** In un backup a caldo, un file che la
  sorgente non riesce ad aprire viene ceduto (`ItemSkipped`) invece di fermare
  la copia, solo verso una destinazione best effort, e la destinazione lo
  registra. In un backup a freddo l'audit della sorgente legge ogni file prima
  di iniziare e si ferma su un file illeggibile: è la sorgente, non la
  destinazione, e non cambia.
- **Nessuna rilettura** e **nulla viene rimosso**: né a fine corsa, né dopo un
  errore, né su interruzione — il file parziale incluso.

## Interruzioni

`SIGINT`/`SIGTERM` interrompono: il file attivo viene rimosso, nessuna riga
`VERIFIED` viene stampata, l'uscita è diversa da zero. I file già completati
restano su disco: un ripristino interrotto lascia un *albero* parziale, mai un
*file* parziale — e nulla di esso è certificato. Per ripetere, rilanciare con
`--overwrite` (o svuotare la root). Con `--dangerous-skip-verify` neppure il
file attivo viene rimosso: resta parziale, e il messaggio finale lo dice.

## Anteprima senza trasferire nulla

```bash
rust-backup plan filesystem --root /srv/data
```

```text
Backup plan  module=filesystem  mode=Copy1to1  created=2026-09-15T19:00:51Z
  filesystem tree /srv/data (3 entries)
  items: 2   estimated: 97.66 KiB   integrity: blake3
    [  1] file       a.txt                                    5 B
    [  2] file       sub/bin.dat                              97.66 KiB
```

## In container

`--network host` permette al client di raggiungere il coordinatore sull'host.
I dati vanno montati **allo stesso percorso** dell'host, la sorgente in sola
lettura: così piano e conferma dell'overwrite nominano la directory vera.

L'immagine gira come UID 65532, che su un albero di altri utenti non può né
leggere tutto né usare `O_NOATIME`. Entrambi i lati girano quindi come root,
con le sole capability necessarie:

```bash
IMAGE=ghcr.io/manprint/rust-backup:1.9.0
SECRET="/etc/rust-backup/coordination.secret"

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

Il segreto montato deve essere leggibile dall'utente del container. Il kit
[`deploy/`](../../deploy/README.md) applica le stesse regole con Docker
Compose.

## In sessione YAML

```yaml
parallel_targets: 2
targets:
  - module: filesystem
    role: source
    transport: { to: coordinatore.example:7835, channel: fs-home, secret: CAMBIAMI, carriers: 4 }
    params:
      root: /srv/home
      preserve_ownership: true

  - module: filesystem
    role: destination
    transport: { to: coordinatore.example:7835, channel: fs-home, secret: CAMBIAMI, carriers: 4 }
    params:
      root: /restore/home
      preserve_ownership: true
    auto_accept: true
```

Modello pronto: [examples/filesystem-session.yml](../../examples/filesystem-session.yml).

## Costo dell'impronta e limiti di perimetro

L'impronta che dimostra che la sorgente non è cambiata contiene il **contenuto
completo** di ogni file, e viene calcolata due volte: prima del trasferimento e
dopo. Una copia legge quindi l'albero sorgente **tre volte** (impronta, stream,
impronta). Su alberi grandi è il costo dominante della corsa; è il prezzo della
riga `BACKUP VERIFIED: source unchanged`, perché un'impronta sui soli metadati
certificherebbe anche un albero riscritto sul posto.

Per accorciarla, l'impronta legge i file con `--audit-jobs` thread (default
`4`) e divide un file oltre 256 MiB in segmenti letti da thread diversi, così
anche un unico file enorme usa tutti i thread. Su dischi veloci (SSD, NVMe,
storage di rete con molte code) il tempo scende quasi in proporzione; su un
disco meccanico singolo più letture contemporanee possono rallentare, e conviene
`--audit-jobs 1`. L'analisi riusa l'elenco dell'albero fatto dall'impronta
invece di ripercorrerlo.

In un'esecuzione a segmenti il contenuto di ogni file viene comunque letto tre
volte (impronta del segmento, stream, impronta del segmento); in più l'albero
viene percorso due volte sui soli metadati (inizio e fine esecuzione).

Cosa resta fuori dal perimetro, per scelta esplicita:

| Caso | Comportamento |
|------|---------------|
| file sparsi (con buchi) | ripristinati **densi**: stessa dimensione e stesso contenuto byte per byte, ma i buchi diventano zeri scritti e l'occupazione su disco può crescere |
| attributi estesi (xattr) e ACL POSIX | **non letti**: `--preserve-xattr` viene rifiutato alla connessione invece di essere ignorato in silenzio |
| socket unix | rifiutati durante l'analisi |
| FIFO e device | copiati; i device richiedono root o `CAP_MKNOD` sulla destinazione |
| punti di mount sotto la root | **attraversati**: un filesystem montato dentro l'albero entra nella copia come se fosse una sua directory. Per escluderlo, copiare una root che non lo contiene |

## Errori frequenti

| Sintomo | Causa e rimedio |
|---------|-----------------|
| preflight `destination-empty` fallito | la root contiene già qualcosa: aggiungere `--overwrite` per sostituirne il contenuto, oppure svuotarla o usarne un'altra |
| preflight `ownership` fallito | eseguire la destinazione con `sudo`, oppure accettare `--no-preserve-ownership` |
| preflight `special_files` fallito | l'albero contiene device node: eseguire la destinazione con `sudo`/`CAP_MKNOD`, oppure copiare un albero che non li contiene |
| `a unix socket cannot be reproduced` | rimuovere il socket dall'albero copiato (o copiarne una sottodirectory che non lo contiene): un socket non è riproducibile |
| `follow_symlinks is unsupported`, `preserve_xattr is not implemented` o `follow_symlinks and preserve_xattr are not supported` | rimuovere quei flag: non sono supportati da questa build |
| trasferimento lento su molti file piccoli | alzare `--carriers` (fino a 32) su entrambi i lati |
| exit `6` | l'albero sorgente è cambiato durante la copia: fermare le scritture e ripetere, oppure `--hot-backup` su entrambi i lati ([Backup a caldo](#backup-a-caldo---hot-backup)) |
| exit `3`, `pass --hot-backup to the destination` | la sorgente ha fatto un backup a caldo: aggiungere `--hot-backup` anche alla destinazione |

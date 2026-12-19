# 11 — Codici di uscita e diagnostica

## Caso minimal

```bash
rust-backup filesystem destination --to 127.0.0.1:7835 --channel demo --root /srv/restore --yes
echo "exit=$?"     # 0 = copia verificata (status="verified"); qualunque altro valore = nessuna certificazione
```

## Tabella dei codici

| Codice | Nome | Significato | Cosa fare |
|--------|------|-------------|-----------|
| `0` | successo | trasferimento **verificato**: la destinazione ha riletto ciò che ha scritto e la sorgente risulta immutata. Con `--dangerous-skip-verify` sulla destinazione, invece, `0` dice solo che il ripristino best effort è arrivato alla fine: `status="unverified"`, nessuna rilettura, e il rapporto elenca cosa è fallito | niente; per un ripristino best effort, leggere il rapporto |
| `1` | errore generico | qualunque fallimento non classificato (I/O, errore interno, interruzione da segnale) | leggere il messaggio su stderr |
| `2` | configurazione | parametro mancante, incoerente o di tipo sbagliato; YAML non valido; modulo sconosciuto | correggere il comando o il file |
| `3` | preflight | la destinazione non è in condizione di ricevere: database già presente senza `--overwrite`, root non vuota, privilegi insufficienti. Con `--dangerous-skip-verify` solo le guardie (ciò che esiste già sulla destinazione) danno `3` | sistemare la destinazione e ripetere |
| `4` | piano rifiutato | l'operatore ha risposto qualcosa di diverso da `yes` al prompt (o stdin era chiuso), oppure non ha scritto il nome della destinazione alla conferma dell'overwrite; oppure una destinazione `--dangerous-skip-verify` ha rifiutato una sorgente precedente alla 1.9.0 | usare `--yes` / `auto_accept: true` nelle esecuzioni non interattive; per un overwrite, `--confirm-overwrite`; aggiornare la sorgente |
| `5` | integrità / apply / verify | un digest o la rilettura non coincidono, il numero di righe ripristinate non coincide con quello contato sulla sorgente, oppure l'applicazione è fallita | **il ripristino non è utilizzabile**: indagare e rieseguire da zero |
| `6` | sorgente modificata | l'impronta della sorgente è cambiata fra l'inizio e la fine | fermare le scritture sulla sorgente (o usare uno snapshot) e ripetere; per una sorgente che deve restare in linea, `--hot-backup` su entrambi i lati ([PostgreSQL](03-postgres.md#backup-a-caldo---hot-backup), [MongoDB](04-mongodb.md#backup-a-caldo---hot-backup), [filesystem](05-filesystem.md#backup-a-caldo---hot-backup), [S3](06-s3.md#backup-a-caldo---hot-backup)) |
| `7` | trasporto / connessione | coordinatore irraggiungibile, segreto errato, TLS fallito, peer assente; oppure backend (PostgreSQL, MongoDB) irraggiungibile o che rifiuta le credenziali | verificare rete, `--to`, `--channel`, segreto e certificati, oppure host, porta e credenziali del backend |

In una sessione con più target falliti vale il codice **più grave**, in
quest'ordine: `6` → `5` → `3` → `4` → `7` → `2` → `1`. Il messaggio finale
elenca comunque l'errore di ogni target fallito.

## Come si riconosce un'esecuzione riuscita

Non basta l'assenza di errori: devono comparire **entrambe** queste righe, con
lo stesso BLAKE3, una per peer, e l'ultima riga di avanzamento deve iniziare con
`done:` e dire `status="verified"` al `100.0%`. Un'esecuzione fallita chiude
invece con `failed during <fase> after <durata>: <motivo>`, che nomina la fase in cui si è fermata e perché.

```text
BACKUP VERIFIED: source unchanged; destination read-back matches
RESTORE VERIFIED: persisted destination matches source
done: items 2/2  97.66 KiB/97.66 KiB  (100.0%)  8.86 KiB/s average, 11s in total  status="verified"
```

Il programma non stampa mai quelle righe per una copia parziale. Una conferma di
completamento priva della prova di rilettura viene rifiutata.

Un backup a caldo (`--hot-backup`, tutti i moduli) stampa invece queste due, e
mai la prima riga qui sopra, perché la sorgente in linea non è stata verificata
immutata: la destinazione coincide con ciò che la sorgente ha letto.

```text
BACKUP VERIFIED (hot backup): destination read-back matches what the source read; the online source was not audited
RESTORE VERIFIED (hot backup): persisted destination matches what the online source sent
```

Se la sorgente ha saltato elementi cambiati o rimossi mentre li leggeva (S3 e
filesystem; vedi i rispettivi capitoli), entrambe le parti lo dicono — il
codice resta `0`:

```text
WARN hot backup: skipped, not in the copy: file "d01/f00241" is 13487 bytes, not the 13200 it had when walked
WARN 3 item(s) changed or were removed on the online source before they could be read whole, and are not in the copy (named in the warnings above)
items skipped: 3 (changed or removed on the online source before they could be read whole; not in the copy)
```

Un ripristino best effort (`--dangerous-skip-verify` sulla destinazione) non
stampa mai `VERIFIED`. Arrivato alla fine chiude con `0` e queste righe, seguite
dal rapporto dei fallimenti (vedi
[Ripristino best effort](README.md#ripristino-best-effort---dangerous-skip-verify)):

```text
BACKUP COMPLETED — NOT VERIFIED: source unchanged; the destination restored best effort (--dangerous-skip-verify) and read nothing back
RESTORE COMPLETED — NOT VERIFIED (--dangerous-skip-verify): restored best effort, nothing was read back
done: items 4/4  4.00 MiB/4.00 MiB  (100.0%)  10.02 MiB/s average, 0s in total  status="unverified"
```

Per PostgreSQL la destinazione aggiunge sotto quella riga ciò che ha verificato
— `rows verified: …`, `constraints: …` e un `deviation: …` per ogni scostamento
dichiarato. Sono diagnostica: non cambiano il codice di uscita, ma un conteggio
di righe che non torna lo fa diventare `5`. Il dettaglio delle righe è in
[03-postgres.md](03-postgres.md).

## Messaggi frequenti e loro causa

| Messaggio | Codice | Causa |
|-----------|--------|-------|
| `--to is required (or set it in --config)` | `2` | manca l'indirizzo del coordinatore |
| `--channel is required (or set it in --config)` | `2` | manca il canale di rendezvous |
| `--secret and --secret-file are mutually exclusive` | `2` | passati entrambi |
| `secret file … is empty` | `2` | il file del segreto esiste ma è vuoto |
| `failed to read secret file …` | `2` | il file del segreto non esiste o non è leggibile dal processo (in un container: dall'UID 65532) |
| `carriers=N is outside the supported range 1..=32` | `2` | valore di `--carriers` fuori intervallo |
| `unknown module '…'` | `2` | nome di modulo errato nel file di sessione |
| `YAML parse: …` | `2` | errore di sintassi o tipo nel file `--config` |
| `` `run --config` does not start `server:` `` | `2` | sezione `server:` in un file passato a `run` |
| `destination root must be absent or empty` | `3` | la root del filesystem contiene già qualcosa |
| `exact uid/gid restore requires root or CAP_CHOWN` | `3` | destinazione filesystem non privilegiata: `sudo` o `--no-preserve-ownership` |
| `destination prefix contains N stale object(s) not in the source` | `3` | prefisso S3 sporco: `--overwrite` o prefisso nuovo |
| `filesystem follow_symlinks is unsupported` / `preserve_xattr is not implemented` (sorgente), `filesystem follow_symlinks and preserve_xattr are not supported` (destinazione) | `7` | opzioni non supportate da questa build |
| `the source ran as a hot backup (online, not audited for immutability); pass --hot-backup to the destination …` | `3` | la sorgente ha fatto un backup a caldo e la destinazione non l'ha accettato: aggiungere `--hot-backup` alla destinazione |
| `` unknown setting `…` (did you mean `…`?) — nothing is ignored, so the run does not start `` | `2` | una chiave del file YAML, un parametro di un target (`params:`) o una chiave di `-P` che non corrisponde a nulla; dalla 1.9.1 non viene più ignorata. Nessun target è partito. Una chiave scritta con il trattino (`dangerous-skip-verify`) vale come quella con il trattino basso, vedi [Sessioni YAML](07-sessioni-yaml.md#nomi-delle-chiavi-nessuna-viene-ignorata-dalla-191) |
| `the source stopped before sending its plan: …` | `1` | destinazione: la sorgente è fallita prima del piano (audit, analisi, elenco) e ha mandato il motivo, che segue i due punti; il codice della sorgente è il suo. Fino alla 1.9.0 la destinazione vedeva solo `[Connect] expected Plan frame, got None` (exit `7`) e, in una sessione con entrambi i lati, quel `7` prevaleva sull'errore vero della sorgente |
| `expected Plan frame, got None: the source closed the plan stream without a plan or a reason` | `7` | destinazione: la sorgente si è fermata o ha perso la connessione prima di mandare il piano senza poter dire perché: il motivo è nel log della sorgente |
| `--hot-backup is not supported by the … module` | `2` | `--hot-backup` passato a un modulo che non lo supporta (tutti e quattro i moduli inclusi lo supportano) |
| `hot backup: the connection holding the snapshot of database '…' was lost; restart the backup` | `7` | durante un backup a caldo è caduta la connessione che teneva lo snapshot: ripetere |
| `plan exchange timed out waiting for destination PlanAck: the destination sent nothing for … s` | `7` | sorgente: la destinazione non ha deciso entro `RUST_BACKUP_PLAN_TIMEOUT`, di solito perché è una versione precedente alla 1.3.2 ferma al prompt di conferma. Rispondere in tempo, oppure `--yes` (e `--confirm-overwrite`) sulla destinazione |
| `the source stopped waiting while the plan awaited the operator's decision …` | `7` | destinazione: la sorgente ha rinunciato (o è caduta) mentre il prompt di conferma era aperto; nulla è stato applicato. Con entrambi i lati 1.3.2 la sorgente aspetta l'operatore senza limite |
| `interrupted by SIGINT/SIGTERM` | `1` | esecuzione interrotta: nulla è certificato. Il file attivo (filesystem) e i database/collection creati dal ripristino (postgres, mongodb) vengono rimossi prima dell'uscita (attesa max 30 s; un secondo segnale esce subito e può lasciare un ripristino parziale). Un ripristino best effort non rimuove nulla: `… removed nothing it wrote: the destination keeps an INCOMPLETE copy` |
| `best-effort restore (--dangerous-skip-verify) STOPPED: it cannot go on past this; …` | quello dell'errore | il ripristino best effort non poteva proseguire (canale verso la sorgente perso, backend di destinazione perso, interruzione): ciò che ha scritto resta, e il rapporto `run STOPPED` dice cosa era fallito fino a lì |
| `this destination restores best effort (--dangerous-skip-verify), which the source does not support` | `4` | la sorgente è precedente alla 1.9.0 e riporterebbe la copia come verificata: aggiornarla, o ripristinare senza `--dangerous-skip-verify` |
| `--dangerous-skip-verify is a destination parameter and the source ignores it` | — (`WARN`) | il flag è stato passato alla sorgente, dove non ha effetto |

## Diagnostica passo per passo

1. **Il coordinatore risponde?**
   ```bash
   nc -z coordinatore.example 7835 && echo ok
   ```
2. **I due lati usano lo stesso canale e lo stesso segreto?** Canali diversi non
   si incontrano mai e il comando resta in attesa fino al timeout del piano
   (`RUST_BACKUP_PLAN_TIMEOUT`, default 600 s).
3. **Il canale è occupato da un'esecuzione precedente?** Dopo un crash la voce
   viene liberata entro circa 60 secondi (heartbeat 20 s, reaper 60 s).
4. **La sorgente da sola funziona?**
   ```bash
   rust-backup plan <modulo> [PARAMETRI]
   ```
   Se fallisce qui, il problema è di credenziali, privilegi o fedeltà — non di
   rete.
5. **Alzare la verbosità.**
   ```bash
   rust-backup -v …    # debug per tutti i crate di rust-backup, moduli compresi
   RUST_LOG=rb_s3=debug,info rust-backup …    # un solo crate più dettagliato
   ```
6. **Isolare il trasporto.** Con `--no-udp` su entrambi i lati si esclude il
   percorso diretto QUIC; se il problema sparisce, è la rete UDP.
7. **Trasferimento lento.** Controllare i carrier concordati nel log
   (`negotiated data plane carriers=N`): solo `filesystem` supera 1. Verificare
   che non ci sia un `--max-rate` attivo e ricordare che, se il percorso diretto
   non si stabilisce, tutto il traffico passa dal relay.
8. **Attese lunghissime alla fine.** La destinazione sta rileggendo l'intero
   backend (`destination read-back verification started`). Su dataset grandi può
   servire alzare `RUST_BACKUP_VERIFY_TIMEOUT`.

## Uso negli script

```bash
#!/usr/bin/env bash
set -euo pipefail

if rust-backup run --config /etc/rust-backup/sessione.yml; then
  logger -t backup "backup verificato"
else
  codice=$?
  case "$codice" in
    6) logger -t backup "SORGENTE MODIFICATA durante il backup" ;;
    5) logger -t backup "RIPRISTINO NON VALIDO: rilettura non coincidente" ;;
    3) logger -t backup "preflight fallito: destinazione non pronta" ;;
    *) logger -t backup "backup fallito (exit $codice)" ;;
  esac
  exit "$codice"
fi
```

Regola d'oro: **considerare valido solo l'exit code `0`**. Ogni altro valore
significa che non esiste una copia certificata, indipendentemente da quanti dati
sono arrivati a destinazione. Con `--dangerous-skip-verify` nemmeno `0` lo
significa: lo script che lo usa deve trattare la copia come **non verificata**
(`status="unverified"` nell'ultima riga) e leggere il rapporto dei fallimenti.

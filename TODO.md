# TODO — rust-backup 1.7.0: segmenti progressivi (S3, poi filesystem)

Stato: **S3 progressivo implementato su `dev`** (non ancora rilasciato). Base:
`v1.6.1` (`a57b971`).

## 0. Stato (aggiornato)

Fatto:

- fasi 1–3: formato 3 (`PROGRESSIVE_PLAN_FORMAT_VERSION`, `PlanSegment.last`),
  `validate_plan_format`, `is_followed_by`, `Progress` con `k/?` e totali `+`;
  trait `begin_progressive` / `next_segment` / `run_fingerprint_through`;
  `run_progressive_source` con un segmento di anticipo (preparato anche mentre
  si attende la destinazione); S3: `progressive.rs` (task di listing, canale
  cap. 1, stesse regole di taglio), baseline e piano del segmento dalle voci
  del listing, bucket piccolo = piano unico dallo stesso listing;
- `plan` stampa i segmenti man mano;
- test: unitari `progressive.rs` (7) e `rb-core` (3), sessione
  `a_progressive_*` (7); e2e T-S3-SEG / T-S3-LISTING-SEG aggiornati,
  T-S3-PROGRESSIVE-OLD-PEER contro l'immagine 1.6.1; `hot_backup_test.sh`
  22/22 (HOT-S3-02/04: mutazione a freddo → exit 6);
- docs: S3.md, 06-s3.md, 08-plan.md, usage/README.md, IMMUTABILITY.md,
  e2e/README.md, CHANGELOG `## 1.7.0`;
- misura (`plan --listing-only`, `rizzola`, 331 464 oggetti): primo segmento
  17 s (prima ≈ 4 min), piano completo 1 min 51 s (prima 6 min 55 s).

Da fare:

- misura di un trasferimento reale su collaudo (primo byte, pause fra
  segmenti, picco di memoria della sorgente);
- fase 0: contatori del listing nella riga di progresso (oggi: log per
  segmento con `listed=N`, e la riga dice che aspetta il taglio del segmento);
- e2e T-S3-PROGRESSIVE-ABORT (SIGTERM a metà listing) e -COLD-MUTATE con
  oggetto aggiunto in coda durante il listing;
- gate Opus su concorrenza e prova I-IMMUT (§3.4, 2G/3G);
- filesystem progressivo (1.7.x);
- rilascio 1.7.0 (`chore(release)`, tag, CI).

## 1. Problema

Un run segmentato (S3 o filesystem oltre 100 000 oggetti) oggi fa, prima del
primo byte, **un listing completo** del bucket solo per decidere i tagli
(`Source::segment_layout` → `S3Source::scan_listing(Some(..))`), e poi **rilista
ogni segmento** prima di trasferirlo (`read_segment` → `list_objects_in` con
`range`). Il listing di un segmento è in serie con il trasferimento: la
destinazione chiede il piano `k+1` solo dopo aver verificato `k`.

Misure sul MinIO di collaudo (`10.10.22.59`, 331 464 oggetti, 25 GiB, RTT
22 ms, hot backup, `listing_only`), binario 1.6.1:

| fase | tempo |
|------|-------|
| listing completo (layout, 7 segmenti) | 4 min 14 s |
| listing di un segmento da 50 000 (×7, fra un trasferimento e l'altro) | 6–45 s ciascuno, ~2 min 40 s in tutto |
| `plan s3 --listing-only` | 6 min 55 s |

Il server è il limite: 950–6 300 chiavi/s a seconda delle directory, e sulle
directory fredde non migliora da 8 a 32 richieste. Il tool non può listare più
in fretta, ma può **smettere di listare due volte e di aspettare il listing**.

Stima per la produzione (110 GB, ~82 KB medi ≈ 1,35M oggetti, 27 segmenti):
~15–20 min prima del primo byte + ~27 pause fra segmenti (~10–15 min).

## 2. Obiettivo

- **Primo byte dopo il primo blocco**, non dopo l'intero listing: ~30–90 s in
  collaudo invece di ~4 min, ~1 min in produzione invece di 15–20.
- **Un solo listing** del bucket per run a caldo; il listing scorre **in
  parallelo al trasferimento** con un segmento di anticipo. Tempo totale ≈
  max(listing, trasferimento) invece della somma.
- **Nessuna pausa fra segmenti** quando il piano del successivo è già pronto.
- Invarianti invariati: I-IMMUT (audit a freddo completo, anche su abort e
  panic), I-NOTEMP, I-BANDWIDTH (backpressure: il listing si ferma se il
  trasferimento è indietro di un segmento), memoria limitata, piano
  autosufficiente per segmento, nulla certificato se il run non arriva in fondo.

Non obiettivi: saltare il piano (la destinazione ne ha bisogno per preflight e
verifica), cambiare il formato degli item, listare più veloce del server.

## 3. Progetto

### 3.1 Protocollo (`rb-core`)

- Nuovo `PROGRESSIVE_PLAN_FORMAT_VERSION = 3` in `plan.rs`. Una destinazione
  ≤ 1.6.x lo rifiuta in `validate_plan_format` ("unsupported plan
  format_version 3") **prima** di scrivere: comportamento voluto, va testato.
  Una destinazione 1.7.0 accetta 1, 2 e 3 (sorgente vecchia → destinazione
  nuova continua a funzionare).
- `PlanSegment` (serde-compatibile, campi nuovi con `#[serde(default)]`):
  - `last: bool` — il segmento chiude il run;
  - `count: u32` — `0` = non ancora noto; diventa `N` appena il listing è finito
    e da lì resta fisso;
  - `run_items` / `run_bytes` — `0` = non ancora noti, poi fissi (come `count`).
- `is_last()` = `last || index + 1 == count`.
- `is_followed_by()` per il formato 3: stesso `run_id`, `index + 1`, precedente
  non `last`, `count`/`run_items`/`run_bytes` possono passare da 0 a un valore
  e poi non cambiano più. Per il formato 2 resta identico a oggi.
- `validate_plan_format` per il formato 3: `index < MAX_RUN_SEGMENTS`, `count`
  0 oppure `> index`, `last` ⇒ `count ∈ {0, index+1}`, `run_id` come oggi.
- `segment_refusal`: errore chiaro per segmento dopo `last`, buco di indice,
  totale che cambia dopo essere stato fissato.
- `Progress::set_segment` accetta un totale ignoto: la riga mostra
  `segmento 3/?` e oggetti/byte trasferiti finora, poi `3/7` con l'ETA quando
  il totale arriva. Lo stesso nel tabellone di `run` ("plans ready" conta il
  run come pronto al primo segmento).

### 3.2 Trait `Source` (`rb-core/src/module.rs`)

Opt-in con default, nessun modulo esistente cambia comportamento finché non lo
implementa (I-MODULAR):

```rust
/// Start a progressive layout: the source lists itself once, in the
/// background, and cuts segments as it goes. `Ok(None)` (default): not supported,
/// the session falls back to `segment_layout`.
async fn begin_progressive(&self) -> Result<Option<ProgressiveStart>>;

/// The next segment cut by the background listing, waiting for it if needed;
/// `None` after the last one. Each carries its index, whether it is the last,
/// and the run totals once the listing has ended.
async fn next_segment(&self) -> Result<Option<SegmentCut>>;
```

- `ProgressiveStart::Single` — il listing è finito entro `single_plan_items()`
  (bucket piccolo): il run diventa il **piano unico** di oggi, compatibile con
  ogni destinazione, e il listing già fatto fa da baseline (oggi un bucket
  piccolo viene listato due volte anche lui).
- `ProgressiveStart::Segmented` — si va per segmenti di `segment_items()`.
- `segment_fingerprint(i)` / `analyze_segment(i)` restano quelli di oggi e
  lavorano sul range del segmento `i` ormai tagliato.
- `run_fingerprint()` resta obbligatorio per l'audit a freddo (§3.4).

### 3.3 Sessione (`rb-core/src/session.rs`)

- In `source_run` setup: prima `begin_progressive()`; se `None`, il percorso
  attuale `segment_layout()` invariato.
- Nuovo `progressive_source_run` sul modello di `segmented_source_run`
  (righe ~660–800): ciclo `while let Some(cut) = source.next_segment()`, stesso
  keepalive del plan stream, stesso `abort_plan` sugli errori, stesso
  `run_id` (senza fingerprint di layout: `pid` + `nanos` + bucket/prefisso).
- **Piano del segmento successivo preparato in anticipo**: mentre `stream_out(k)`
  gira, un task prepara `analyze_segment(k+1)` (a caldo) o la baseline
  `segment_fingerprint(k+1)` (a freddo); la destinazione lo trova pronto.
  Massimo un segmento di anticipo (memoria: due piani + un segmento di
  listing). Senza `listing_only` questo nasconde anche HEAD/tag/ACL del
  segmento dietro il trasferimento del precedente.
- Il run vale per la destinazione come oggi: un `VerificationReport` per
  segmento, `run_report` alla fine, `BACKUP VERIFIED` solo dopo `last`.

### 3.4 Immutabilità (I-IMMUT) — ⟦OPUS GATE⟧

- **A caldo** (`hot_backup`): nessun audit, come oggi. Un solo listing.
- **A freddo**:
  - fingerprint di run "prima" = hash del listing in background (stesso
    formato `rust-backup/s3-run-fingerprint/v1`), completo quando il listing
    finisce. Come quello di oggi non è un'istantanea: è letto nel tempo, e una
    scrittura successiva alla lettura di una chiave compare nel listing finale;
  - baseline di segmento = il listing di quel range preso dal background (più
    HEAD/probe senza `listing_only`), non un secondo listing; il controllo
    "dopo" rilista il range come oggi;
  - **fingerprint di run "dopo" = un listing completo a fine run**, come oggi,
    e su ogni percorso di errore e di panic (`catch_unwind`). Non si toglie: è
    l'unico controllo su un segmento già verificato;
  - se il run fallisce prima che il listing in background sia finito, il
    fingerprint "prima" è incompleto: l'audit su abort confronta solo i
    segmenti già tagliati (baseline di segmento + rilettura del loro range) e
    lo dichiara nel log. Da dimostrare che non lascia buchi.
- Da aggiornare: `docs/IMMUTABILITY.md` § Segmented runs (tabella e testo).

### 3.5 Modulo S3 (`rb-s3`)

- `begin_progressive`: avvia un task che consuma `listing::list` sull'intero
  prefisso (un solo stream ordinato, parallelo come in 1.6.1), applica gli
  stessi tagli di `scan_listing` (`segment_items`, `SEGMENT_PLAN_BUDGET`,
  `pending_bound`: un segmento è chiuso solo quando arriva la prima chiave del
  successivo, così si sa se è l'ultimo), calcola il fingerprint di run e manda
  ogni segmento (`Vec<Listed>` + limite) su un canale `mpsc` di capacità 1.
  Il canale pieno ferma il listing (backpressure, memoria limitata).
- Partizione invariata: segmento `i` = chiavi `bounds[i-1] < key <= bounds[i]`,
  l'ultimo senza limite superiore; una chiave creata dopo il passaggio del
  listing cade comunque in un segmento (e l'audit a freddo la vede).
- `analyze_segment(i)`: piano dal `Vec<Listed>` ricevuto (con `listing_only`
  nessuna richiesta; senza, HEAD + tag + ACL sugli oggetti del segmento, senza
  rilistare).
- `MAX_RUN_SEGMENTS` non è più verificabile all'inizio: il task fallisce al
  segmento 10 001 (500M oggetti) con il messaggio di oggi ("narrow --prefix").
- L'ordine delle chiavi resta controllato come in `scan_listing`.
- Controllo di `layout_policy`: la policy si legge all'avvio e va in ogni
  segmento come oggi.

### 3.6 Filesystem (`rb-filesystem`) — fase successiva

`segment_layout` → `layout_with` fa oggi una scansione completa dell'albero
(`immutability::scan_tree`). Stesso schema: una scansione in background che
taglia i segmenti. Da analizzare a parte (ordine di visita, hardlink fra
segmenti, directory sopra un segmento nel fingerprint). Può uscire in 1.7.x.

### 3.7 Configurazione

- Default 1.7.0: progressivo per S3 quando il run è segmentato.
- `--upfront-layout` / `upfront_layout: true` / `RUST_BACKUP_UPFRONT_LAYOUT`
  (sorgente) per il comportamento di oggi: totali ed ETA esatti dall'inizio, e
  unico modo per una destinazione 1.6.x. Da decidere (§6).
- `help_parity.sh` e `docs_parity.sh` aggiornati.

### 3.8 Osservabilità (anche utile da sola, fase 0)

- Durante `analyze`/listing la riga di progresso mostra oggetti listati,
  chiavi/s e segmenti tagliati (oggi solo "21m39s in this stage" e un log ogni
  100 000).
- In progressivo: `listing: 180 000 oggetti (in corso, 1 900/s) · segmento 3/?`.

## 4. Fasi

Modello per riga come da `CLAUDE.md` (Sonnet di default, Opus ai gate, Haiku
per bulk/doc).

| # | Lavoro | Modello | Uscita |
|---|--------|---------|--------|
| 0 | Contatori di listing nella riga di progresso (S3 e filesystem) | Sonnet | può uscire come 1.6.2 |
| 1 | `PlanSegment` v3, `validate_plan_format`, `is_followed_by`, `segment_refusal`, `Progress` con totale ignoto + test unitari | Sonnet | |
| 1G | Revisione protocollo e compatibilità tra versioni ⟦OPUS GATE⟧ | Opus | |
| 2 | Trait `begin_progressive`/`next_segment`, `progressive_source_run`, preparazione anticipata del segmento successivo, fake source in memoria nei test di sessione | Sonnet | |
| 2G | Concorrenza (task di listing, prefetch, abort, panic, drop) ⟦OPUS GATE⟧ | Opus | |
| 3 | S3: task di listing con tagli, canale cap. 1, `analyze_segment` dal listing, baseline a freddo senza rilisting, caso bucket piccolo | Sonnet | |
| 3G | Prova I-IMMUT a freddo, incl. abort prima della fine del listing ⟦OPUS GATE⟧ | Opus | |
| 4 | Configurazione `upfront_layout`, help, docs (S3.md, 06-s3.md, IMMUTABILITY.md, 10-variabili-ambiente.md, README, CHANGELOG) | Haiku | |
| 5 | e2e + misure live sul MinIO di collaudo | Sonnet | |
| 6 | Filesystem progressivo | Sonnet + ⟦OPUS GATE⟧ | 1.7.x |

Ogni sotto-fase: `bash scripts/gates.sh` verde, zero regressioni.

## 5. Test

**Unitari `rb-core`**
- formato 3: tutti i casi validi/invalidi di `validate_plan_format`;
- `is_followed_by`: totale da 0 a N, totale che cambia dopo, buco, dopo `last`,
  `run_id` diverso;
- sessione con sorgente progressiva finta e canale in memoria: N segmenti,
  `last` sul giusto, report di run corretto; errore del listing a metà →
  `abort_plan`, niente VERIFIED; panic durante `stream_out` → audit eseguito;
  prefetch che fallisce mentre il segmento corrente trasferisce;
- compatibilità: plan v2 accettato come oggi; destinazione che non conosce v3
  (costanti 1.6) lo rifiuta prima di scrivere.

**Unitari `rb-s3`**
- tagli del task progressivo identici a quelli di `scan_listing` sullo stesso
  bucket simulato (proprietà su molte forme di chiavi, `SEGMENT_PLAN_BUDGET`
  con chiavi lunghe);
- il listing si ferma con il canale pieno (memoria limitata);
- bucket ≤ `single_plan_items()` → piano unico, una sola lettura;
- bucket vuoto; ultimo segmento di una chiave.

**e2e (`e2e/s3_minio_test.sh`, con `RUST_BACKUP_TEST_SEGMENT_ITEMS`)**
- T-S3-PROGRESSIVE: il piano del segmento 1 arriva prima della fine del listing
  (ordine dei log), run VERIFIED, read-back completo;
- T-S3-PROGRESSIVE-COLD-MUTATE: oggetto riscritto in un segmento già verificato
  → exit 6; oggetto aggiunto in coda durante il listing → exit 6;
- T-S3-PROGRESSIVE-HOT (in `hot_backup_test.sh`): oggetto cambiato durante il
  run → `ItemSkipped`, VERIFIED (hot backup);
- T-S3-PROGRESSIVE-OLD-PEER: destinazione `ghcr.io/manprint/rust-backup:1.6.1`
  → rifiuto al preflight con messaggio chiaro, nulla scritto;
  `--upfront-layout` verso la stessa destinazione → VERIFIED;
- T-S3-PROGRESSIVE-ABORT: SIGTERM a metà listing → nessuna certificazione,
  audit su abort nel log.

**Misure live** (collaudo, stessa config del run `rizzola`): tempo al primo
byte, tempo totale, picco di memoria della sorgente, confronto con la tabella
§1. Obiettivo: primo byte < 90 s, nessuna pausa > 5 s fra segmenti.

## 6. Decisioni (prese)

1. Progressivo **di default** per S3, **senza** `--upfront-layout`: una
   destinazione 1.2–1.6 rifiuta il run al preflight e va aggiornata (§3.7
   decade).
2. Anticipo di **un** segmento, non configurabile.
3. A freddo il listing finale completo **resta** (I-IMMUT).
4. Filesystem in una **1.7.x**; per ora resta con il layout iniziale.

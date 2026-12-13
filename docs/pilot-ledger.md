# Pilot Logbook · Pilot Ops

## Phase 2 — hosted recovery and offline access

Open [Pilot Ops → Logbook](https://ngaprivateaviation.com/booking-ops#logbook) and sign in with your own private, unshared pilot profile. No local server is required. Private transfers, the pilot database, evidence, keys and screenshots do not belong in source control.

- Use Import & export → Save encrypted archive to download a v2 single-profile snapshot. Includes voids, drafts, source documents, revision snapshots, qualifications, links and attestations. The JSON/CSV/XLSX and vault ZIP remain partial, unencrypted interchange exports. Use the .nga archive for full recovery. Never include a key with its backup.
- **Before editing the pilot profile**, choose Import & export → Restore logbook. Select your own .nga file, enter its passphrase, then Verify & preview. Decryption and preview happen on-device. Verify the source, counts and destination. Confirm your private account and choose Restore verified archive. The decrypted records and evidence are transferred over HTTPS to the signed-in profile in PostgreSQL, not the passphrase. The hosted request limit is 8 MiB including the request envelope. A new, untouched logbook is required; this is not a merge. Restores cannot replace or duplicate existing records. If you have existing records, export them first and reconcile separately. Do not delete them.
- Run tests/ledger-recovery.test.mjs and tests/pilot-ledger.test.mjs against isolated PGlite. The opt-in historical regression needs PILOT_LEDGER_TRANSFER and PILOT_LEDGER_PACKAGE. Never use live credentials. No backup scheduling or external destination is configured.
- Version 2 format: 8 ASCII bytes NGA-LB02, salt 16, random IV 12, AES-256-GCM ciphertext and 16-byte tag. Authenticate the first 36 bytes as associated data. Derive the key with PBKDF2-HMAC-SHA256, 600000 iterations, UTF-8 passphrase. Decrypted UTF-8 JSON has a dated manifest, profile and table arrays. SHA-256 checksums cover serialized tables and original documents, which use base64. See public/ledger-archive.js and lib/ledger-recovery.js. Limits: 60 MiB archive, 2 MiB per file.
- Device copy is opt-in. Open /pilot-fieldbook.html after downloading. The service worker caches static assets only for this feature. IndexedDB stores encrypted payloads. Unlock separately, retry sync after signing in, compare conflicts before rebasing, never clear device storage with unsent work. Backgrounded copies require a passphrase after an hour; a new offline document always requires it. Offline saves are drafts only. The copy must be refreshed manually after connected edits.
- New additive tables: pl_link, pl_attestation, pl_receipt and pl_recovery. Pilot review is a record hash and authenticated acknowledgement, not third-party certification. Review privacy, individual authentication, TLS, backups, rate limits, physical iPad testing and database safeguards before any separate deployment decision.

The first-use steps below are for manual entry or legacy imports only. Do not import older transfers again after restoring an archive. Private files are not included with the deployment.

## Optional development setup

Set NGA_LEDGER_DIR to a private absolute folder outside the repo before starting the local launcher. Use the same folder for each run.

Use a private OS account. From the repository, with Node 20+ and the project dependencies installed (including development dependencies):

```powershell
pnpm install --frozen-lockfile
node scripts/local-logbook.mjs
```

Open http://127.0.0.1:3149/booking-ops#logbook. The console displays a random access code for this run. Keep it private; use the same code for the return lock. Restarting generates a different code but keeps the same local pilot profile. Stop with Ctrl+C. Do not run two servers against the same directory.

The launcher uses embedded PostgreSQL (PGlite) in the OS user's local data directory, **not** the checkout. The old booking service's temporary-storage warning refers to booking data, not this ledger. Local-only mode does not connect to production flight files or copy cloud data. This is not iPad network hosting. The existing app still uses its usual remote map and aviation services where connected.

## First use

1. Choose Logbook in More. In Pilot overview → Profile & in-app reminders set the name exactly as in the private transfer and save. This display name is locked after first import. App permissions derive from the signed-in crew profile, not that field.
2. In Import & export select the separate private JSON file. Review the nine flights, qualifications and estimates. Expand a row to correct a mapped value. Check the attestation and confirm only after checking the evidence. No personal data is seeded at server start.
3. In Digital logbook choose spread 5, Full screen → Fit. Use 1–8 / 9–12 for single-page reading, Review for highlighting. Print / PDF uses the system print dialog; select landscape, preferably A3, and turn off browser-added headers. The print signature lines require actual signatures.
4. Use Audit & verification to see the gaps. Add missing flights at their original numbers, not in date order. Flight history sorts by date. A new unnumbered row after the described baseline starts after the historical range. A draft occupies its paper position but is not counted. Reopen it in history.
5. For existing aircraft operations, use Crew records to access the unchanged original crew log. Copy a record to a draft or select Add flight → Use active EFB flight. EFB landing or in-block ISO timestamps are required for an active-flight draft. Verify actual airports, PIC, clocks, credits and evidence. No background synchronization or default taxi credit. Use existing flight movement controls; this does not add a GPS flight recorder.

## Import, backup and recovery

- UTF-8 comma CSV, first sheet of ordinary XLSX files, JSON arrays or version 1 transfer objects. Explicit field mapping. Use ISO dates; local clocks must include dates and IANA departure/arrival zones (or UTC). Duration fields accept H:MM or whole minutes. For Excel use text H:MM for duration, not fractions of days or decimal hours. No formulas are evaluated. Do not open untrusted files. Limit 5 MB per file and 500 flights per transaction.
- Confirmation is transactional; conflicts block writes. Resolve a duplicate by excluding it or correcting its source. Rollback voids batch rows and archives unchanged batch qualifications, retaining original revisions, reconciliation targets and documents. A batch with later flight changes cannot be bulk rolled back. Voids remain in the audit; they are not hard deletes.
- Back up **both** JSON and Vault & audit ZIP. Downloads, screenshots and development data are not encrypted by this app. Keep them on protected storage. JSON includes drafts and current settings for reference. Import restores confirmed records and qualifications through preview, not server identity, settings, original audit sequence, voids or drafts. Upload original documents first, in version order; restored references match bytes, not names. Archive the original audit separately. Use database backups and test recovery before sole reliance. CSV and XLSX are interchange formats; decimal hours use two-place rounding. They are not database backups.
- Source vault: PDF/JPEG/PNG up to 2 MiB each, file signatures and owner checks, version parent, SHA-256 deduplication. No OCR, antivirus, certified digital signature or issuer verification. Do not upload sensitive identification until hosting, access, retention, encryption and recovery are reviewed.
- No paper discrepancies are automatically resolved. Empty counts are unknown. Partial totals are marked with an asterisk in analytics. Physical pages contain known contributions only; missing spreads do not establish zero experience.

## Deployment boundary

The optional launcher above is for local testing only. No Render, GitHub, production DB, push notifications or paid services are required for testing. The existing service needs persistent PostgreSQL via DATABASE_URL, explicit private PILOT_ACCESS_CODE, a high-entropy PILOT_SESSION_SECRET (at least 24 characters) and distinct, non-shared pilot profiles. Never enable NGA_LOCAL_LEDGER in a deployment. The owner is the existing role + profile name. Renaming or reassigning a login requires a controlled identity migration. Do not share codes. Dispatch and viewer roles cannot access the API.

On hosted startup (or first authorized request for local testing or retry), lib/pilot-ledger.sql runs in a transaction. It adds pl_pilot, pl_batch, pl_flight, pl_leg, pl_measure, pl_document, pl_qualification and pl_revision. No existing table is altered. Dates, minutes, aircraft registration, paper index and ownership are indexed or stored as typed columns; detailed snapshots, conditions, event counts, source fields and qualification subtypes remain structured payloads. Landing points form ordered legs, not independently timed subflights. Save separately timed sectors as separate flights. The shared airport and aircraft services remain separate. Rule versions and in-app reminders are computed, not a notification delivery database. Concurrent writes require matching pilot revision. No API responses are put into the offline shell. No offline edits.

Before any rollout: verify production credentials and individual authentication, TLS/database certificate validation, rate limiting, protected backups, access logging, abuse quotas and document scanning. Validate on physical iPad Safari and real PostgreSQL in staging. Reverting app code does not delete ledger data. Do not drop these tables for rollback.

## Calculation scope and official references

The assessment date applies the displayed rule snapshot, not historical amendments. These are pilot-review screens, not determinations of eligibility or legal advice.

- [EU 1178/2011](https://eur-lex.europa.eu/eli/reg/2011/1178/2026-02-22/eng): FCL.010, .050, .060 and .740.A. [EASA Aircrew easy access rules](https://www.easa.europa.eu/en/downloads/115485/en#page=133) include AMC1 FCL.050. This is a functional adaptation with extra takeoff columns, not a certified reproduction.
- [FAA definitions](https://www.ecfr.gov/current/title-14/chapter-I/subchapter-A/part-1/section-1.1), [logging](https://www.ecfr.gov/current/title-14/chapter-I/subchapter-D/part-61/subpart-A/section-61.51), [flight reviews](https://www.ecfr.gov/current/title-14/chapter-I/subchapter-D/part-61/subpart-A/section-61.56), [recent experience](https://www.ecfr.gov/current/title-14/chapter-I/subchapter-D/part-61/subpart-A/section-61.57) and [foreign certification](https://www.ecfr.gov/current/title-14/chapter-I/subchapter-D/part-61/subpart-B/section-61.75). Review endorsements, limitations, supporting authority and foreign credit independently.
- The passenger screen uses recorded flight dates (event date + 90 is a conservative review boundary), not exact elapsed instants. It separates potential pairs from source-supported counts. PF, sole manipulation, night-window figures, simulator approval, exemptions and instructor status are pilot-attested. Check exact event times, class, privileges and foreign acceptance. No automatic IR inference. SEP Land is the standard experience pathway, not every combination of ratings. Instrument history is screened from documented IR/IPC and tasks; gaps or incomplete history require instructor review.
- SunCalc samples civil twilight at minute midpoints over OUT–IN, using available timestamped track segments with at most two-minute gaps, otherwise linear endpoint interpolation. The one-hour passenger estimate is a separate solar-altitude screen. Verify local definitions, published almanac times and extreme latitudes. Never auto-credit the estimate. Distance is a coordinate-based screen from the original departure to known landing points, not proof of actual miles or rating credit.
- Career progress covers selected requirements only. The charts and reports are working views, not authority forms. No claim is made that an instructor, examiner or national authority accepts a signature, entry, exemption or certificate. Reminders are evaluated in-app while loaded, not delivered remotely.

## Tests

Run `node --test tests/*.test.mjs` with PILOT_TEST_PGLITE set to @electric-sql/pglite and PILOT_LEDGER_TRANSFER set to the absolute private file path for the full regression. The opt-in Chrome check `node tests/qa-ledger.mjs` also requires PILOT_QA_PLAYWRIGHT and a private PILOT_QA_SCREENSHOTS directory. It starts and terminates an isolated in-memory test server. Never commit generated exports, screenshots, login secrets or transfer files.

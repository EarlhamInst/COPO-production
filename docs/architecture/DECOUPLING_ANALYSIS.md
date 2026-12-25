# COPO Codebase — Functional-Group Analysis & Decoupling Assessment

## Context

COPO is a Django genomics-metadata submission platform (~64k lines of Python in `common` and `src`) that brokers sample/metadata submissions to external repositories (ENA, Zenodo). This document maps the codebase into functional groups, identifies where coupling has accumulated, and gives a ranked, sequenced recommendation of what can and should be decoupled — and what should be left alone.

This is an **analysis deliverable**, not a change to execute immediately. Findings were checked against the working tree, most recently on 23 December 2026. LOC figures are approximate Python line counts, and line numbers will drift.

The dominant constraint in the first version of this analysis was the lack of tests. **That has changed:** there are now about 80 unit test files in `test/unit` (1,260 passing test cases) and a Playwright end-to-end suite in `test/playwright`. Coverage is uneven, though, so check that the flow you are about to change is pinned by tests before doing structural work (see §7).

### Progress so far

| ID | Target | Status | What remains |
|----|--------|--------|--------------|
| QW1 | ENA credentials and endpoints | **Partly done** | A credential provider and resolver exist in `common/repositories/base` and `common/repositories/ena/credentials.py`, but most ENA code still reads `WEBIN_*` directly |
| QW2 | Single notifier | **Partly done** | The functions moved to `common/utils/notifications.py` and share `send_to_group()`, but are not yet collapsed into one |
| QW3 | Institution coordinates | Not started | Still in `dtol_lookups.py` |
| QW4 | Webin-CLI helper | **Done** | None: `common/repositories/ena/webin_cli.py` |
| SP1 | Shared submission engine | Not started | Shared ENA, Zenodo and Aspera modules now exist to build it on |
| SP2 | Break the `broker_da` cycle | **Partly done** | Registries exist for record actions, profile type hooks and schema classes, but `broker_da.py` still imports the submission apps |
| SP3 | Consolidate websocket consumers | Not started | Still 9 consumers |
| SP4 | Sample-type plugins | **Partly done** | Profile type hooks exist, but ToL validation still branches on profile type and finds validators by reflection |
| LP1 | Split the ENA helper | **Partly done** | Several modules were extracted, but `submission.py` is still ~2,600 lines |
| LP2 | Slim down `lookup.py` | **Mostly done** | Now ~100 lines, so further splitting is optional |

---

## 1. Functional groups

| # | Group | Location (LOC) | Role |
|---|-------|----------------|------|
| 1 | **Platform core** | `src/apps/copo_core` (~12.5k, about 70% of it management commands) | central app: Postgres ORM models (UserDetails, ProfileType, Component), `broker_da.py` central CRUD dispatcher, 9 websocket consumers, celery tasks, views. 33 files in other apps import from it. Also holds the extension registries `profile_type_hooks.py` and `record_actions.py`. |
| 2 | **Data access layer (DAL)** | `common/dal` (~5.5k) | MongoDB access via a `DAComponent` inheritance base; per-entity DAOs (profile/sample/submission/copo_da). The Mongo half of a dual-DB design. |
| 3 | **Submission engines** | `copo_read/schema/assembly/barcoding/seq_annotation_submission` (~12.8k combined) | Five apps, each submitting to ENA (`copo_schema_submission`, formerly `copo_single_cell_submission`, also submits to Zenodo). They share ENA helpers but repeat the same pipeline. |
| 4 | **Repository integration** | `common/repositories` (~7.7k, of which `ena` is ~7.1k) | Replaces `common/ena_utils`. `ena/submission.py` (~2,600-line `EnaSubmissionHelper`), `ena/upload/file_transfer.py` (Aspera or FTP to ENA), `ena/webin_cli.py`, checklist and read platform handlers, plus `zenodo`, `bioimage`, `shared/aspera.py` and `base` (credential resolution). `WEBIN_USER` is read directly in 21 files. |
| 5 | **Sample / manifest / DToL domain** | `copo_dtol_upload`, `copo_dtol_submission`, `copo_sample` (~7.2k) | DToL/ToL manifest upload, validation, and submission. ToL-specific logic bleeds into generic sample handling. |
| 6 | **Schema / validation / lookup** | `common/schemas`, `common/validators`, `common/schema_versions`, `common/lookup`, `common/services` | `dtol_lookups.py` (1,480 lines) is the "coupling epicenter" (field→ENA maps, enums, rules, even hardcoded institution lat/longs). `lookup.py` is now a small path/config module (~100 lines). `common/validators` holds only the `Validator` base class; the validators live in `common/repositories/ena/validators.py` and the apps that use them. Clients for external lookups (OLS, NCBI, ToL names) are in `common/services`. |
| 7 | **Cross-cutting / platform glue** | `common/utils`, `src/celery.py`, `src/main_config` | `helpers.py` is still a mixed bag (~600 lines: env access, threadlocal context, GFF3 checks, submission status), but notifications now live in `notifications.py` and `channels.py`. Centralized celery beat + websocket routing. |

Supporting/peripheral apps (low coupling, not focus areas): `api`, `copo_profile`, `copo_login`, `copo_landing_page`, `copo_news`, `copo_file`, `copo_accession`, `copo_accessions_schema`, `copo_tol_dashboard`, `copo_manifest_wizard`.

---

## 2. The core structural problems

1. **`copo_core` is the central app.** `broker_da.py` (lines 13–20) statically imports from 5 submission apps plus `copo_sample` and `copo_file`, and has a method per component action (`do_submit_read`, `do_submit_assembly`…) that `copo_forms` in `views.py` lists in a dispatch table. Meanwhile 33 files in other apps import back from `copo_core`. This is a genuine **circular dependency**, currently survivable only because of import timing. `common` also imports from `src.apps` in places (e.g. `common/dal/profile_da.py`, `common/repositories/ena/checklists.py`). New apps can avoid adding to the cycle by registering a record action, but the built-in ones have not moved over.

2. **The 5 submission engines repeat the same pipeline.** Each app re-implements the Celery-task → queue-poll → transfer → notify sequence, with no shared base class. The Webin-CLI invocation, once copy-pasted across them, is now shared through `run_webin_cli_command()`.

3. **Config/credentials are only partly centralized.** `resolve_for_submission()` supports per-user Webin credentials, but only the sample and schema submission apps and the file transfer code use it. The read, assembly, barcoding, sequence annotation and DToL paths still use COPO's own account. `WEBIN_USER` is read directly in 21 files, 7 of them at module scope, so overriding it in a test means fighting import order.

4. **Notification is a family of near-identical functions.** `common/utils/notifications.py` has 7 `notify_*` status functions that differ essentially in their channel-group name (plus `notify_frontend` and `notify_status_change`), mirrored by 9 near-identical websocket consumers in `copo_core/consumers.py`.

5. **DToL specifics permeate generic code.** ToL validators branch on profile-type strings (`"DTOL"/"ASG"/"ERGA"`); their discovery is reflection-based over hardcoded modules (`process_validation_queue()` in `validation_celery_handler.py`); `dtol_lookups.py` mixes mappings, rules, and reference data. Shared pages can now use `profile_type_hooks.py` instead of checking profile types, but no app in this repository registers hooks yet.

6. **Dual Postgres/Mongo split** with no cross-DB transactional consistency — structural, but deep and not worth unwinding (see §6).

7. **Uneven safety net.** Unit tests cover much of the ENA, assembly, annotation and schema code, but `broker_da.py` (SP2) is only lightly tested, mostly around manifest checks and profile type hooks, and nothing in `test/unit` references `ProcessValidationQueue` (SP4).

---

## 3. Decoupling assessment — ranked targets

### Tier 1 — Quick wins (behavior-preserving, low risk, do first)

| ID | Target | Seam | Effort | Risk | Payoff |
|----|--------|------|--------|------|--------|
| **QW1** *(partly done)* | Finish centralizing WEBIN/ENA **credentials + endpoints** | move the remaining direct `get_env('WEBIN_…')` reads to the resolver in `common/repositories/base`, starting with the 7 module-scope ones; add a call-time accessor for endpoints | S-M | low-med | **high** — makes ENA code easier to test and lets every flow use per-user credentials |
| **QW2** *(partly done)* | Collapse the 7 near-identical `notify_*` functions into **one parameterized notifier** + `{type→channel_group}` registry | `common/utils/notifications.py`; keep named shims for back-compat | S | low | medium — creates the registry SP3 needs |
| **QW3** | Move hardcoded **institution coordinates** out of `dtol_lookups.py` | lines 1092–1248 → data file; only `copo_tol_dashboard/views.py` uses them | S | low | low-med (hygiene) |
| **QW4** *(done)* | Single **Webin-CLI helper** | `run_webin_cli_command()` in `common/repositories/ena/webin_cli.py`, used by assembly, barcoding and `EnaSubmissionHelper` | — | — | Delivered |

### Tier 2 — Structural plays (gated on Tier 1 + characterization tests)

| ID | Target | Seam | Effort | Risk | Payoff |
|----|--------|------|--------|------|--------|
| **SP1** | **Shared submission engine** (strategy interface) to kill 5-app duplication | new `common/submission/`: `SubmissionEngine` ABC + pluggable **repository backends** (built on `common/repositories/ena` and `zenodo`) + **transfer backends** (Aspera, FTP). Each app becomes a thin subclass. | L | high | **very high** — biggest maintenance win |
| **SP2** *(partly done)* | **Break the `broker_da` ↔ submission-apps cycle** | replace static imports with a **registry**: apps `register_component_handler(type, Engine)`; broker_da dispatches by string. `record_actions.py` already does this for new actions; move the built-in ones to it or to the SP1 engine registry. | M-L | high | high — dissolves the centralised app via dependency inversion |
| **SP3** | **Consolidate 9 websocket consumers** into one generic consumer | `copo_core/consumers.py`, driven by QW2 registry | M | med | medium |
| **SP4** *(partly done)* | **De-DToL-ify validation** (sample-type plugin model) | extend `profile_type_hooks.py` into a per-profile-type plugin contributing mapping/enums/rules/validators; replace reflection discovery with explicit registration; split `dtol_lookups.py` into per-profile bundles | L | high | med-high (enables new sample types; lower urgency — DToL is the dominant workload) |

### Tier 3 — Opportunistic
- **LP1** *(partly done)* — finish splitting `common/repositories/ena/submission.py`. Webin-CLI, receipts, reports, sample lookups and requests are already separate modules; XML templating and status updates remain (do as part of SP1's ENA backend, not standalone). M / med / med.
- **LP2** *(mostly done)* — `common/lookup/lookup.py` is down to ~100 lines. Split it further only if it grows again.

---

## 4. Sequencing

```
QW1 (finish config) ───────────┬► SP1 (submission engine) ──► SP2 (break cycle, via registry)
QW4 (webin helper, done) ──────┘            │
QW2 (finish notifier registry) ─┬───────────┘
                                └──► SP3 (consumer consolidation)
QW3 (coords) — independent, anytime
dtol_lookups split ──► SP4 (validation plugins)

[CHARACTERIZATION TESTS on the flow being changed] MUST precede SP1 / SP2 / SP4
```

Hard rules:
1. **Finish Tier 1 before Tier 2** — Tier 1 produces the primitives (config, webin helper, notifier registry) that Tier 2 assembles. QW3 is independent and need not block anything.
2. **Characterization tests before SP1/SP2/SP4** — build on the existing unit tests, and fill the gaps in the flow you are migrating first.
3. **SP1 and SP2 are one project** — the engine registry that powers SP1 is the dispatch table that breaks the cycle. Don't split them.
4. **Migrate one submission app at a time** behind the new base; keep legacy paths live until each is proven in production.

---

## 5. Target architecture sketch

```
common/
  submission/        # SP1+SP2: the new core
    engine.py        #   SubmissionEngine ABC: validate/build/transfer/submit/poll/notify
    registry.py      #   {component → engine}; broker_da dispatches via this (kills cycle)
  repositories/      # exists: the backends the engines call
    base/            #   QW1: credential providers and resolver (add endpoints)
    ena/             #   submission, webin_cli (QW4), receipts, reports, upload/…
    zenodo/          #   client and deposition
    bioimage/        #   BioImage Archive upload
    shared/          #   aspera
  utils/notifications.py  # QW2: one notifier + {type → channel_group} registry
  validators/        # SP4: Validator base (exists) + explicit registration
  reference_data/    # QW3: institution coords, profile-type bundles (was dtol_lookups)

src/apps/<submission app>/   # thin SubmissionEngine subclass: manifest/context only
src/apps/copo_core/
  profile_type_hooks.py  # exists; SP4: per-profile-type plugins register here
  record_actions.py  # exists; SP2: actions that apps register
  consumers.py       # SP3: one generic consumer driven by notify registry
  broker_da.py       # depends on submission.registry interface — imports NO submission apps
```

Entries marked "exists" are already in the tree; the rest is the target.

Directional rule: **concrete engines and apps depend on `common/submission` interfaces; `copo_core` depends on those interfaces too — nothing in `common` or `copo_core` imports a concrete submission app.** That inversion dissolves the centralised app.

> **Reference implementation (landed).** The same pluggable-backend pattern has
> been implemented for the EDP flow's LIMS integration: a `LIMSAdapter` ABC with
> a `NullLIMSAdapter` default and a Sapio plugin, resolved from a `LIMS_ADAPTER`
> setting. It decoupled ~330 lines of hardwired `sapiopylib` code from
> `ei_edp/utils/` with no changes to call sites. See
> [`LIMS_ADAPTER.md`](LIMS_ADAPTER.md) — a working example of the interface +
> registry + one-folder-per-backend shape recommended above.

---

## 6. What should NOT be decoupled

- **The Postgres/Mongo dual-DB split.** Unwinding it is a multi-quarter data migration touching all of `common/dal` and every `DAComponent` consumer; the boundary is stable and the inconsistency window is tolerable for metadata. Leave it — just don't deepen the coupling.
- **The `DAComponent` base itself.** It's a reasonable seam already centralizing Mongo access; repository-pattern abstraction here is low payoff.
- **Fully purging DToL from core.** Build the plugin seam (SP4) so new sample types are addable, but don't burn effort removing every DToL reference — DToL is the dominant real workload.
- **Centralized celery beat schedule** (`src/celery.py`). Centralized scheduling aids operational visibility; per-app schedules would scatter it.

---

## 7. Risks & guardrails

- **Uneven test coverage (dominant risk).** Before SP1/SP2/SP4, check what is pinned for the flow being changed and add **characterization tests** for the rest (notify payloads, Mongo writes, broker dispatch). Unit tests run on every pull request into `main`; the Playwright workflow is started manually.
- **The `broker_da` circular import** survives only on import timing. Don't reshuffle its imports — convert to registration (SP2) instead, or startup may break.
- **Reflection-based validator discovery** silently drops a validator if a class moves. When doing SP4, replace with explicit registration *and* add a test asserting the expected validator set loads.
- **Live subprocess paths (Webin-CLI, Aspera, FTP).** Unit tests check how the commands are built, with the subprocess mocked. The tests that run Webin-CLI for real are marked `external` and skipped by default, so run them (`pytest -m external`) when changing these paths.
- **Module-scope env reads → lazy accessors (QW1)** can convert an import-time failure into a call-time one; verify nothing relied on the import-time crash as a config check. Moving a flow to the resolver can also change which Webin account it submits under.
- **Big-bang temptation.** Five near-identical apps invite a single rewrite; resist — migrate incrementally behind the new base.

---

## Verification / how to use this

This is an analysis, so "verification" means sanity-checking the claims against the tree before acting on any item:
- Centralised app / cycle: inspect `src/apps/copo_core/broker_da.py` imports vs. submission-app imports of `copo_core`.
- Duplication: compare the queue processing in `copo_assembly_submission/utils/ena_assembly.py`, `copo_barcoding_submission/utils/ena_tagged_sequence.py`, `copo_seq_annotation_submission/utils/ena_annotation.py` and `copo_read_submission/utils/ena_read_submission.py`.
- Config scatter: `grep -rlE "get_env\(['\"]WEBIN_USER" common src --include='*.py'`.
- Coupling epicenter: `common/schema_versions/lookup/dtol_lookups.py` (coordinates at lines 1092–1248).
- Tests: `pytest test/unit`; see `docs/testing/PLAYWRIGHT.md` for the end-to-end suite.

Recommended next iteration if you choose to act: finish **QW1** and **QW2**, with **QW3** whenever convenient. Then fill the test gaps around `broker_da.py` and the first submission flow to migrate, and scope **SP1+SP2** as a single project migrating one app at a time.

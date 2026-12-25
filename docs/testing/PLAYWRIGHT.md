# Running the Playwright browser test suite

## What this is

`test/playwright/` is COPO's browser test suite: it drives a real Chromium
browser against a running COPO instance and checks that pages actually work,
the way a user would experience them. This is different from `test/unit/`,
which tests Python code directly with no browser involved.

The tests don't run inside your normal dev environment (`copo_web`). They run
in a separate, purpose-built container (`copo_playwright`) that has Python,
Playwright, and an actual browser installed — `copo_web` doesn't have any of
that, and isn't meant to.

## Prerequisites

**Step 1: Start the local project stack**

The container, `copo_web`, should be serving at `http://localhost:8000`
in your browser. If it isn't, start it using VS Code's `Start all` compound
from `launch.json`.

**Step 2: Export environment variables**

Export `COPO_PROJECT_SETUP_DIR` and `COPO_LOCAL_COMPOSE_FILE_NAME` in
the terminal session (or permanently in your shell configuration file,
`~/.zshenv` (zsh, the macOS default) or `~/.bashrc` (bash) then, reload
with `source ~/.zshenv` or `source ~/.bashrc` (or open a new terminal)).
They should point to the path of your local project stack's setup directory and
the file name of its local Docker compose file (which is located inside the same directory).

`~/.zshenv` is preferred over `~/.zshrc` because `zsh` only reads `~/.zshrc` for
interactive shells so, the script will only work when typed into a terminal but
fails with "not set" when launched by anything else like an IDE task or a
background job etc..

There are no defaults in the `run_playwright_tests.sh` script because each
developer's stack is located somewhere different. The script will stop and
display an error message if either is not set or doesn't exist.

Example of setting the environment variables:

```
export COPO_PROJECT_SETUP_DIR="$HOME/Desktop/project_setup"
export COPO_LOCAL_COMPOSE_FILE_NAME="compose.yaml"
```

**Step 3: Build latest Playwright Docker image (optional)**

You do not usually need to build the `playwright:v1.66.0` image because the
Docker compose service already declares a `build:` section which builds the tag on your
local machine if it doesn't exist. This takes a few minutes to be built; it mainly involves
pulling the base image. To build it by hand — say, to rebuild after changing
`requirements/dev.txt`:

```
docker build . -f deployment/web/Dockerfile_playwright -t playwright:v1.66.0
```

The tag tracks the base image version in `Dockerfile_playwright`, so it
changes whenever that's bumped. That's deliberate: a bump asks for a tag
nobody has yet, and the `build:` section turns what would be a confusing
"image not found" into one automatic rebuild.

`Dockerfile_playwright` bakes the repo's source in at build time
(`COPY . /copo`), but `docker-compose.playwright.yaml` then bind-mounts
your actual working tree over the top of that at container-start time —
same pattern as `copo_web`. So in practice, edits to test files,
`conftest.py`, or app code show up immediately on the next run; you only
need to rebuild when _dependencies_ change (`requirements/dev.txt`), since
those are installed at build time and aren't part of the mount.

Which tree gets mounted comes from `COPO_REPO_ROOT`, which
`run_playwright_tests.sh` sets to the checkout it was invoked from. The
compose file has no fallback on purpose — mounting a wrong-but-plausible
path silently runs the suite against a different tree, and the results
still look convincing. Invoking `docker compose` by hand therefore needs
`COPO_REPO_ROOT` exported, or it stops with a message saying so.

### Running from a git worktree

The runner mounts whichever checkout you invoke it from, so running the suite
inside a worktree tests that worktree's **test** files. `copo_web` is a
different matter because its bind mount is declared in the local stack's own
compose file. The environment variable, `$COPO_LOCAL_COMPOSE_FILE_NAME`, is
set outside the repository and will always point to a fixed checkout.

So the app under test is _not_ your worktree's app code. The runner detects
the mismatch and warns:

```bash
WARNING: tests run from   .../.claude/worktrees/my-branch
         copo_web serves  <path-to-project-directory-root>/COPO-production
         Changes to test files take effect; changes to app code do NOT.
```

Test-only changes (fixtures, assertions, helpers) are fine. To exercise
worktree **app code**, repoint `copo_web` at it and recreate that service —
which also restarts the Celery workers the submission tests depend on, so
bring them back up via VS Code's `Start all` afterwards.

## Running the tests

> Do not run the tests from inside the `copo_web` container's shell via
> `docker compose exec` or via VS Code `Dev Containers` extension; always run
> them from the root of the project's repository on your local machine.

```bash
# Navigate to the root of the project repository
cd </path/to/project/repository>/COPO-production

# Run entire Playwright test suite
test/playwright/scripts/run_playwright_tests.sh
```

Run from the repo root (on your Mac — not from inside the `copo_web`
container's shell; the script calls `docker compose`, which needs to talk to
Docker itself). With no arguments, this runs the whole `test/playwright/`
suite. Any other arguments you pass go straight through to `pytest`, e.g. to
run one specific file:

```bash
test/playwright/scripts/run_playwright_tests.sh test/playwright/e2e/test_case_login.py
```

Day to day, that's all you need — a normal pytest run tells you pass/fail
via its summary output and exit code, same as any test suite. Tracing is
**off** by default (it adds real overhead — see below), so a bare run like
the ones above never produces a trace file.

To record a trace, add `-t` anywhere in the arguments (it expands to
`--tracing=on -v` and is stripped before the rest is passed to pytest):

```bash
test/playwright/scripts/run_playwright_tests.sh -t test/playwright/e2e/test_case_login.py
```

### Emails

Emails that the tests cause are not sent live. They are recorded instead and the end of the test output lists them:

```text
2 emails would have been sent live
  [LOCAL SERVER NOTIFICATION] - <subject> -> <recipient>, <recipient>
```

- Emails to reserved test addresses, e.g. `someone@example.invalid`, are not
  counted because COPO never sends them. The count is also 0 where no mail server
  is set up, e.g. on GitHub Actions.
- The record is a temporary MongoDB collection (`PlaywrightHeldEmails`). It is removed
  when the run ends, whether the tests passed or failed. If a run crashes, the next
  one removes it.
- Only emails about profiles owned by the test user (`copo_browser_test_user`) are
  held back. Your own work in COPO sends emails as normal, even during a test run.
- Code that sends an email about a profile has to pass that profile to
  `CopoEmail().send(...)`. Otherwise, the email is sent even if a test caused it.
- Celery workers only load code when they start. If a worker would still send
  the tests' emails, the run stops before any test and asks you to restart that worker. If no
  worker replies, the run continues with a warning.

### Trace size and overhead

One data point: a trivial test (one page load, one assertion, ~2s) produced
a 1.6MB trace with full screenshots + DOM snapshots + sources. A realistic
multi-step journey test will likely run several MB. Full tracing also slows
each action down somewhat (roughly 20-30%, per Playwright's own guidance) —
negligible for a single short test, more noticeable across a whole suite run
repeatedly. This is why tracing is opt-in rather than always-on.

## Tests marked `external` (real ENA/Zenodo/Sapio calls)

Some tests make real network calls to services outside the local stack -
ENA's dev sandbox (`wwwdev.ebi.ac.uk`, safe, EBI's own intended test
environment), the Zenodo sandbox (`sandbox.zenodo.org`) and the Sapio 
LIMS QA instance. These are marked as
`@pytest.mark.external` and are **excluded by default**: a bare
`run_playwright_tests.sh` run always passes `-m "not external"`.

Tests that need ENA's dev sandbox **skip** (with the HTTP status in the
reason) when its taxonomy lookup is down, instead of timing out on a disabled
button.

Tests that need Sapio **fail** if it can't be queried, since that's a
local setup problem rather than a third-party outage.

The external single-cell journeys test each repository on its own -
`test_singlecell_ena_submission_journey` submits a study to ENA only and
`test_singlecell_zenodo_submission_journey` submits one to Zenodo only so
neither depends on the other. Both register a sample with ENA first because
the single-cell manifest has to reference a real BioSample accession.

The EDP tests (`test_create_and_delete_edp_profile`,
`test_lims_manifest_submission_to_sapio`) create a real project in Sapio for
every run, read it back to check what landed, and delete it again. A run that is interrupted leaves its project
behind until the next run of the same test, which deletes leftovers by
profile title (deleting an EDP profile deletes its Sapio project).

In essence, the Playwright tests under the EDP profile workflow perform the following steps in sequence:

1. Creating an EDP profile which then creates its Sapio project
2. Submitting the FAANG sample (using the manifest located at `test/test_files/COPO_FAANG_manifest_success1.xlsx`) to ENA and getting back a real biosample accession
3. Downloading a pre-filled LIMS manifest, with C4 (`budget_holder`) and C5 (`sapio_project_id`) matching the profile and F5 (JIRA PIP) matching the sample batch's Jira PIP;
4. Filling in the answers then, validating and saving the LIMS manifest
5. Submitting to Sapio returning success
6. Reading the project back from Sapio where every mapped manifest field is matched
7. Deleting the profile in COPO after which the project will also be deleted from Sapio

To opt in and run them too, pass `-e` as the first argument:

```bash
test/playwright/scripts/run_playwright_tests.sh -e
```

`-e` can be combined with a specific file/test path, same as any other
argument. Expect these to be slower than the rest of the suite (they poll
for real, asynchronous ENA/Zenodo responses rather than asserting against
local, synchronous state) and to leave real side effects behind (an ENA
sandbox submission, a Zenodo draft deposition — never a published one).

### Running the EDP tests without Sapio

When Sapio's test instance is down or misconfigured, the EDP tests can run
against a fake Sapio instead. `FakeSapioAdapter`
(`src/apps/ei_edp/utils/lims/sapio/fake.py`) behaves like the Sapio adapter
but keeps its projects and samples in the `FakeSapioRecords` MongoDB
collection, so the tests read back what COPO wrote without calling Sapio. It
only runs when `DEBUG` is on. It tests COPO's side of the EDP flow, not the
Sapio integration itself, so run the tests against Sapio again once it is back.

Both `copo_web` and the Playwright container must use it:

1. Start the **Python: Django (fake Sapio)** debug configuration instead of
   **Python: Django**. It sets `LIMS_ADAPTER` for the COPO server.
2. Run the tests with the same `LIMS_ADAPTER`:

```bash
LIMS_ADAPTER=src.apps.ei_edp.utils.lims.sapio.fake.FakeSapioAdapter \
  test/playwright/scripts/run_playwright_tests.sh -e
```

If only one of them uses it, the tests read back from a different place than
COPO writes to and fail with the Sapio project not being found.

### Tests that need a ToLID test service

Saving a new ERGA manifest and fully approving ERGA samples make 
ToLID request for the specimens.

`PUBLIC_NAME_SERVICE` is set to Sanger's **live** service
(`id.tol.sanger.ac.uk`), even in the local Docker compose file, so 
the tests below in `test_case_erga_project_submissions.py` will skip 
while it is, even with `-e` set

- `test_new_manifest_creates_samples`
- `test_approved_samples_are_submitted_to_ena`
- `test_reads_are_submitted_to_ena`
- `test_assembly_is_submitted_to_ena`
- `test_barcodes_are_submitted_to_ena`
- `test_sequence_annotation_is_submitted_to_ena`

The last four submit samples to ENA first because a read, assembly,
barcode or annotation is only accepted with a sample that ENA assigns.

To run them, set `PUBLIC_NAME_SERVICE` to a test service for `copo_web`, its
Celery workers and `copo_playwright`.

## Tree of Life test data

Everyone in a profile's associated profile types is notified when its samples
need approval. Given this, the ERGA tests add temporary associated profile types
that only the browser test user belongs to then, delete them afterwards. The admin 
tests do the same with temporary users and a temporary sequencing centre.

Use `ErgaProfile` and `ErgaManifest` (`e2e/utils/tol_helpers.py`) for new Tree 
of Life (ToL) tests instead of real types like BGE or Bioblitz. `ErgaManifest` 
also gives the samples new IDs in every run because samples are looked up by `TUBE_OR_WELL_ID` across all profiles.

ERGA tests need Celery beat and a Celery worker running because they validate 
manifests in the background. A worker that validates several manifests at 
once can fail and leave the page on "Loading" so, tests must run one after 
the other. `pytest` does that by default and a lock in `conftest.py` makes 
a second run wait until the first has finished.

The default reads, assembly, barcoding and sequence annotation tests use
`accepted_samples` which are samples with made-up accessions so, that they 
never need ENA. They check the forms, manifests and saved records.
Saving reads, an assembly or annotation that isn't held back by 
`set_submission_in_progress()` will make Celery send it to ENA so, only 
`external` tests are allowed to do that.

## Watching a test live

While a test is running, you can watch the actual browser instead of
waiting for it to finish. Connect any VNC client to `localhost:5901` — on
macOS, Safari or Finder's `Cmd+K` understands `vnc://localhost:5901`
directly, no extra software needed. This only works while a run is actually
in progress; the container (and its VNC server) is torn down the moment the
test finishes.

Install TigerVNC Viewer:

```bash
brew install --cask tigervnc-viewer
```

To view a test live:

```bash
test/playwright/scripts/run_playwright_tests.sh --headed
```

### Examples of commands to watch test live

**Note**: Make sure that the steps have been followed in the **Prerequisites** section above.

The key to watching a test live is to connect TigerVNC to `localhost:5901` once the run starts
and add the `--headed` flag to the test command.

**Run the tests from the project root repository** not from within a Docker container then, connect 
TigerVNC to `localhost:5901` once the run starts. Tests marked `external` call the 
real ENA, Sapio and Zenodo sandboxes so they need `-e` otherwise, they're skipped.

**Entire test suite**

```bash
test/playwright/scripts/run_playwright_tests.sh -e test/playwright --headed
```

**Login** (`test_case_login.py`)

```bash
# Entire file
test/playwright/scripts/run_playwright_tests.sh test/playwright/e2e/test_case_login.py --headed

test/playwright/scripts/run_playwright_tests.sh test/playwright/e2e/test_case_login.py::test_login --headed
test/playwright/scripts/run_playwright_tests.sh test/playwright/e2e/test_case_login.py::test_login_rejects_bad_credentials --headed
test/playwright/scripts/run_playwright_tests.sh test/playwright/e2e/test_case_login.py::test_login_shows_gdpr_modal_then_logout --headed
```

**Profile** (`test_case_profile.py`)

```bash
# Entire file
test/playwright/scripts/run_playwright_tests.sh test/playwright/e2e/test_case_profile.py --headed

test/playwright/scripts/run_playwright_tests.sh test/playwright/e2e/test_case_profile.py::test_create_and_delete_biodata_profile --headed
test/playwright/scripts/run_playwright_tests.sh -e test/playwright/e2e/test_case_profile.py::test_create_and_delete_edp_profile --headed
```

**EDP LIMS submission** (`test_case_edp_lims_submission_workflow.py`)

```bash
# Entire file
test/playwright/scripts/run_playwright_tests.sh -e test/playwright/e2e/test_case_edp_lims_submission_workflow.py --headed

test/playwright/scripts/run_playwright_tests.sh -e test/playwright/e2e/test_case_edp_lims_submission_workflow.py::test_edp_samples_submitted_in_batches --headed
test/playwright/scripts/run_playwright_tests.sh -e test/playwright/e2e/test_case_edp_lims_submission_workflow.py::test_lims_manifest_submission_to_sapio --headed
```

**Data file upload** (`test_case_files.py`)

```bash
test/playwright/scripts/run_playwright_tests.sh test/playwright/e2e/test_case_files.py --headed
```

**ERGA submissions** (`test_case_erga_project_submissions.py`): sample manifests, permits and approval, then reads, assemblies, barcodes and sequence annotations

```bash
# Entire file
test/playwright/scripts/run_playwright_tests.sh test/playwright/e2e/test_case_erga_project_submissions.py --headed

# Assembly submission workflow (similarly reads, assembly, barcoding or annotation can be run the same)
test/playwright/scripts/run_playwright_tests.sh test/playwright/e2e/test_case_erga_project_submissions.py -k assembly --headed
```

**Assigning groups, sequencing centres and associated profile types** (`test_case_admin.py`)

```bash
test/playwright/scripts/run_playwright_tests.sh test/playwright/e2e/test_case_admin.py --headed
```

**Single-cell submission** (`test_case_singlecell_submission_journey.py`)

```bash
# Entire file
test/playwright/scripts/run_playwright_tests.sh -e test/playwright/e2e/test_case_singlecell_submission_journey.py --headed

test/playwright/scripts/run_playwright_tests.sh test/playwright/e2e/test_case_singlecell_submission_journey.py::test_sample_manifest_validation_and_singlecell_rejects_stale_accession --headed

# External: ENA only then, Zenodo only
test/playwright/scripts/run_playwright_tests.sh -e test/playwright/e2e/test_case_singlecell_submission_journey.py::test_singlecell_ena_submission_journey --headed
test/playwright/scripts/run_playwright_tests.sh -e test/playwright/e2e/test_case_singlecell_submission_journey.py::test_singlecell_zenodo_submission_journey --headed
```

**Optional flags** (add them to any command above):

- `--slowmo 500` pauses 500 ms between browser actions so that the steps are easier to follow.
- `-t` records a trace to `test/playwright/test_results/<test-name>/trace.zip`.
- `-v` lists each test as it runs.

## Viewing a trace after the fact

`-t` (or `--tracing=on` directly) records a full scrubbable timeline
(screenshots, DOM snapshots, network requests, console logs) for each test,
written to `test/playwright/test_results/<test-name>/trace.zip` (gitignored;
`run_playwright_tests.sh` sets `--output=test/playwright/test_results`
explicitly, since pytest-playwright's own default of `test-results` relative
to cwd would otherwise land at the repo root).

**pytest-playwright wipes the entire output directory at the start of every
run**, traced or not — so a trace from a previous run disappears the moment
you start the _next_ run, not after it. If you want to keep a specific
trace, copy it out before running again.

Open a trace with:

```bash
python -m playwright show-trace test/playwright/test_results/<test-name>/trace.zip
```

(Requires `pip install playwright` on your Mac if you don't already have
it — this is separate from the Playwright install inside the container.)

Use this when a test fails and the pytest output alone doesn't explain why,
or the first time you write a new test and want to confirm it's actually
doing what you intended.

## Test-only login

Browser tests should log in as a local test user via username/password, not
by driving the real ORCID OAuth flow — ORCID is a third-party service with
no test credentials, and automating a real login through it is inherently
fragile. `create_test_user` (run automatically as part of
`setup_all`) creates a local user that logs in via allauth's plain
username/password form at `/accounts/login/`, which works with zero
application code changes.

## GitHub Actions

`.github/workflows/playwright.yml` runs the default tests (not the ones marked
`external`) on GitHub. It starts Postgres, MongoDB, Redis and an S3 server, sets up
COPO with a test user, starts the website and Celery then, runs the tests.

It only runs when started by hand: go to **Actions > Playwright Tests > Run
workflow** and choose a branch. If a test fails, download `playwright-results`
from the run's page for the logs, screenshots and traces.

Some tests look up taxa on ENA's test server (`wwwdev.ebi.ac.uk`) so, they are
skipped or fail when it is down.

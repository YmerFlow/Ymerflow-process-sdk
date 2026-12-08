import os
import sys
import json
import signal
import subprocess
import traceback
import requests
import fsspec
from datetime import datetime


# The bucket-root prefix of the content-addressed fragment store. A fan-out fragment's data files
# live at {STORE_PREFIX}/{fragment_hash}/{batch_id}/… and its commit marker at
# {STORE_PREFIX}/{fragment_hash}/info.json. Must match the backend's ProcessVersion.
# _store_output_location (fragments/{content_key}) and the SDK's dataset_output_prefix. See
# docs/plans/parallelization/architecture/fragment-store.md "On-disk layout".
STORE_PREFIX = "fragments"


class FragmentTimeout(Exception):
    """Raised when a fragment's run() exceeds its per-fragment wall-clock budget.

    The batch pod is given the whole-run budget T as its K8s active_deadline_seconds
    (all P batch pods run in parallel, each looping its share of fragments within T).
    To stop ONE runaway fragment from eating the whole window and starving its
    batch-mates, the runner enforces an in-loop per-fragment budget of the even share
    T / (fragments in this batch) around each run() call. Hitting it is treated exactly
    like any other fragment failure: logged (never swallowed, CLAUDE.md rule 8), the
    fragment writes no commit marker (→ backend derives FAILED), and the pod continues
    to its next fragment. See docs/plans/parallelization/04-parallelism-batching.md.
    """


def _raise_fragment_timeout(signum, frame):
    raise FragmentTimeout("fragment exceeded its per-fragment wall-clock budget")

try:
    # Try modern importlib.metadata first (Python 3.10+)
    from importlib.metadata import entry_points

    def get_entry_points(group):
        eps = entry_points()
        if hasattr(eps, 'select'):
            # Python 3.10+ API
            return eps.select(group=group)
        else:
            # Python 3.9 API
            return eps.get(group, [])
except ImportError:
    # Fallback to pkg_resources for older Python
    import pkg_resources

    def get_entry_points(group):
        return pkg_resources.iter_entry_points(group)


def _write_json_atomic(url, obj, storage_kwargs):
    """Write JSON to ``url`` as a SINGLE direct write (no temp+rename).

    Used for the per-fragment commit marker, whose presence the backend reads as
    the fragment's DONE signal — so it must never be observable half-written. On an
    object store a single ``PutObject`` already gives exactly that: the object is
    invisible until fully written, so a crash leaves it absent (→ FAILED), never
    partial — the "absent ⟹ FAILED, never premature" invariant. A temp-then-move
    is both unnecessary here AND forbidden: ``fs.mv`` is copy(HeadObject+CopyObject)
    +delete, and the pod's storage credential is write-scoped (PutObject only — it
    reads its inputs through the backend HTTP proxy, not S3), so copy/head 403s.
    Markers are tiny, so the PutObject is single-part and atomic. See
    docs/plans/parallelization/architecture/fragment-store.md ("Why not
    move-at-commit").
    """
    with fsspec.open(url, "w", **storage_kwargs) as f:
        f.write(json.dumps(obj))


def get_storage_kwargs(refresher_process=None):
    """Get storage configuration for fsspec.

    The backend builds the fsspec kwargs (via the project's StorageProtocolHandler) and hands them
    to the pod as STORAGE_KWARGS_JSON — a protocol-general dict passed straight to
    fsspec.open(url, **kwargs). fsspec dispatches on the URL scheme in STORAGE_BASE (s3/gs/…), so
    there is no protocol-specific construction here. See docs/plans/per-project-storage-routing.md.

    For CREDENTIAL_STRATEGY=short-lived, refresher_process is the running refresher subprocess and
    this returns a RefreshableStorageKwargs — a live view onto CREDENTIALS_FILE, re-read on every
    single fsspec call, rather than a plain dict computed once here. See
    storage_credentials_client.py for why: env vars can't be updated on an already-running process,
    so they're only good for the very first mint, not for a 36h job.
    """
    initial_kwargs = json.loads(os.environ.get('STORAGE_KWARGS_JSON') or '{}')

    if os.environ.get('CREDENTIAL_STRATEGY') == 'short-lived':
        from ymerflow_runner.storage_credentials_client import RefreshableStorageKwargs
        return RefreshableStorageKwargs(
            initial_kwargs=initial_kwargs,
            refresher_process=refresher_process,
            refresher_env=os.environ.copy(),
        )

    return initial_kwargs


def main():
    # Get config from env
    process_type = os.environ['PROCESS_TYPE']
    process_id = os.environ['PROCESS_ID']
    version = os.environ['VERSION']
    project_id = os.environ['PROJECT_ID']
    parameters_json = os.environ['PARAMETERS_JSON']
    backend_url = os.environ['BACKEND_URL']
    storage_base = os.environ['STORAGE_BASE']
    credential_strategy = os.environ.get('CREDENTIAL_STRATEGY', 'static-key')
    # The batch's UUID (this pod's k8s Job name), injected by the coordinator. It is the
    # per-attempt dir in the content-addressed store layout: a fan-out fragment writes its data
    # files under fragments/{fragment_hash}/{batch_id}/ and, last, the fragments/{fragment_hash}/
    # info.json commit marker. None for a whole-dataset run (no store involvement).
    batch_id = os.environ.get('BATCH_ID')

    # Parse parameters. PARAMETERS_JSON carries EITHER a bare fragment (a single
    # parameter dict — today's exact payload, which an old-environment runner reads
    # unchanged) OR an ordered list of per-fragment {part_path, parameters} for a
    # fan-out version. Normalize to a list of fragments and loop over them, calling
    # run() once per fragment. See docs/plans/parallelization/03-...
    parameters = json.loads(parameters_json)
    if isinstance(parameters, list):
        fanout = True
        fragments = parameters
    else:
        # Bare/whole payload: one fragment, no part_path (whole-dataset run).
        fanout = False
        fragments = [{"part_path": None, "parameters": parameters}]

    # Per-fragment wall-clock budget = the whole-run budget T (the pod's K8s
    # active_deadline_seconds, injected as DEADLINE_SECONDS) divided evenly across the
    # fragments in THIS batch. Enforced only in fan-out mode — in whole-dataset mode the
    # single fragment IS the run, there are no batch-mates to protect, and its failure
    # must propagate (byte-identical to the pre-fan-out path). Mechanism: signal.setitimer
    # (ITIMER_REAL → SIGALRM) armed around each run() call. Chosen over a watchdog thread
    # or a per-fragment subprocess because it is in-process, needs no re-import/serialize of
    # the process class, and its raised exception drops straight into the existing per-fragment
    # try/except skip path. Its known limit — SIGALRM is delivered to the main thread and a
    # handler can only run when control returns to the Python interpreter, so a fragment wedged
    # in a long C call may overrun — is acceptable: the pod-level active_deadline_seconds = T is
    # the HARD backstop (K8s SIGKILLs the whole pod), this in-loop budget is the softer
    # anti-starvation guard. setitimer takes a float so sub-second shares are honoured.
    try:
        _deadline_seconds = float(os.environ.get('DEADLINE_SECONDS') or 0)
    except ValueError:
        _deadline_seconds = 0.0
    per_fragment_budget = (_deadline_seconds / len(fragments)) if (_deadline_seconds > 0 and fragments) else 0.0
    enforce_budget = fanout and per_fragment_budget > 0
    if enforce_budget:
        signal.signal(signal.SIGALRM, _raise_fragment_timeout)

    print(f"Running process type: {process_type}")
    print(f"Process ID: {process_id}")
    print(f"Project ID: {project_id}")
    print(f"Storage base: {storage_base}")
    print(f"Credential strategy: {credential_strategy}")

    refresher_process = None
    if credential_strategy == 'short-lived':
        from ymerflow_runner.storage_credentials_client import write_credentials_atomic, spawn_refresher
        from ymerflow_runner.storage_credential_refresher import refresh_once

        refresher_env = os.environ.copy()

        # The credential in STORAGE_KWARGS_JSON was minted when the Job was *created*. Because the
        # Job sits suspended in the Kueue queue until it's admitted, that can be arbitrarily long
        # ago — long enough that the launch-time credential has already expired by the time this pod
        # actually starts. So re-mint once, synchronously, at pod start: the first storage access
        # then uses a credential whose lifetime begins now, independent of how long the job queued.
        # Fall back to the launch-time credential only if the re-mint fails (e.g. backend briefly
        # unreachable) — the background refresher spawned below keeps retrying either way.
        try:
            result = refresh_once(
                os.environ['BACKEND_URL'],
                os.environ['PROCESS_ID'],
                os.environ['VERSION'],
                os.environ['STORAGE_REFRESH_TOKEN'],
            )
            write_credentials_atomic({"kwargs": result["kwargs"], "expires_at": result.get("expires_at")})
            # Tell the background loop about the fresh expiry so its first sleep is sized correctly
            # instead of floored at MIN_SLEEP_SECONDS off the stale launch-time expiry.
            if result.get("expires_at"):
                refresher_env['STORAGE_CREDENTIALS_EXPIRES_AT'] = result["expires_at"]
            print(f"Re-minted storage credential at pod start, expires_at={result.get('expires_at')}")
        except Exception as e:
            print(f"Startup storage-credential re-mint failed ({e}); falling back to launch-time "
                  f"credential from STORAGE_KWARGS_JSON", file=sys.stderr)
            # Seed the credentials file with the fsspec kwargs the job was launched with, so the very
            # first storage access (before the refresher has had a chance to run once) already has
            # something to read instead of relying on env vars that fsspec/boto never picks up here.
            write_credentials_atomic({
                "kwargs": json.loads(os.environ.get('STORAGE_KWARGS_JSON') or '{}'),
                "expires_at": os.environ.get('STORAGE_CREDENTIALS_EXPIRES_AT') or None,
            })
        refresher_process = spawn_refresher(refresher_env)
        print(f"Started storage-credential refresher subprocess (pid {refresher_process.pid})")

    try:
        # Load process class from entrypoint
        process_class = None
        for entry_point in get_entry_points('ymerflow.process_types'):
            if entry_point.name == process_type:
                process_class = entry_point.load()
                break

        if process_class is None:
            raise ValueError(f"Unknown process type: {process_type}")

        print(f"Loaded process class: {process_class}")

        # Storage kwargs are resolved ONCE per pod (the short-lived-credential
        # re-mint + its refresher subprocess, above, are per-pod — one refresher
        # for the whole batch, never one per fragment).
        storage_kwargs = get_storage_kwargs(refresher_process)

        # Loop over this pod's fragments, calling run() once per fragment. A
        # non-fanout pod has exactly one fragment with part_path=None (the
        # whole-dataset run — identical to the pre-fan-out behaviour).
        print(f"Processing {len(fragments)} fragment(s) in this pod")
        if enforce_budget:
            print(f"Per-fragment wall-clock budget: {per_fragment_budget:.1f}s "
                  f"(whole-run T={_deadline_seconds:.0f}s / {len(fragments)} fragments)")
        for fragment in fragments:
            part_path = fragment.get("part_path")
            fragment_params = fragment["parameters"]
            # The coordinator passes the fragment's content key (subplan 05) in the payload. In
            # fan-out mode the pod OWNS the writes under this key's store dir: its credential is
            # scoped to fragments/{hash}/, so the process writes its data files to
            # fragments/{hash}/{batch_id}/… and the pod writes the fragments/{hash}/info.json commit
            # marker LAST (below). The backend no longer promotes any marker — it reads this one.
            fragment_hash = fragment.get("fragment_hash")

            # `fragment_outputs` is collected by the SDK's write_dataset (via storage_context): one
            # one-part manifest slice per output dataset this fragment produced. The pod folds them
            # into the single fragments/{hash}/info.json marker after run() returns. Fresh per
            # fragment so one fragment's outputs never leak into the next's marker.
            fragment_outputs = {}

            # Inject storage context (+ the fragment's part_path + store coordinates) into run().
            # For a bare/whole payload part_path is None and the process writes a whole rooted
            # dataset under processes/{proc}/{version}/; for a fan-out fragment it is e.g.
            # "parts/L050" and the process writes just that part into the store.
            storage_context = {
                'process_id': process_id,
                'project_id': project_id,
                'version': version,
                'storage_base': storage_base,
                'storage_kwargs': storage_kwargs,
                'part_path': part_path,
                'fragment_hash': fragment_hash,
                'batch_id': batch_id,
                'fragment_outputs': fragment_outputs,
            }

            try:
                # Arm the per-fragment budget (fan-out only). Disarmed in `finally` on every
                # outcome — success, timeout, or any other error — so the timer never leaks
                # into the next fragment or the post-loop marker writes.
                if enforce_budget:
                    signal.setitimer(signal.ITIMER_REAL, per_fragment_budget)
                try:
                    result = process_class.run(storage_context=storage_context, **fragment_params)
                finally:
                    if enforce_budget:
                        signal.setitimer(signal.ITIMER_REAL, 0)
            except Exception as e:
                # A fragment that raises — including a FragmentTimeout from the per-fragment
                # budget above — is logged (full traceback to the pod log — never swallowed,
                # CLAUDE.md rule 8) and SKIPPED; the pod continues with its remaining fragments.
                # The skipped fragment writes no commit marker, so the backend derives it as
                # FAILED (marker-absent ⟹ FAILED). For a bare/whole payload (no fan-out) there
                # is nothing to skip to, so the failure propagates and the pod exits non-zero,
                # exactly as before.
                if not fanout:
                    raise
                print(f"ERROR: fragment {part_path} failed and was skipped: {e}", file=sys.stderr)
                traceback.print_exc()
                continue

            print(f"Fragment {part_path} completed successfully")
            print(f"Result: {result}")

            # Report outputs to backend if any were generated
            if result and isinstance(result, dict) and 'outputs' in result:
                print(f"Reporting outputs to backend: {result['outputs']}")
                # TODO: POST to backend to register outputs

            # Per-fragment commit marker (fan-out only): the content-addressed store marker
            # fragments/{fragment_hash}/info.json, written by the WINNING ATTEMPT (this pod) LAST —
            # after run() has durably written every one of this fragment's output part files into
            # fragments/{fragment_hash}/{batch_id}/… — and as a SINGLE direct PutObject (atomic on
            # an object store; the pod cred is write-scoped to this fragments/{hash}/ dir — no
            # fs.mv/copy). Its PRESENCE at this key-derived path is the per-ATTEMPT DONE signal the
            # backend reads (present ⟹ DONE; a dead pod leaves it absent ⟹ FAILED, never premature).
            # It lists exactly the URLs the SDK actually wrote under fragments/{hash}/{batch_id}/ —
            # NO extension-swap derivation, NO separate .index.json slices. Because a fragment
            # produces several output datasets but has ONE content key, the marker wraps one-part
            # manifest slices in an `outputs` map keyed by output name (each slice individually the
            # {id, mime_type, dataset_name, parts:{slug:{files}}} shape fragment-store.md describes);
            # the backend merges them by output name into the version's datasets/{id}/info.json,
            # linking the store URLs in place and never copying bytes. See
            # docs/plans/parallelization-cleanup.md §1.
            if fanout:
                fragment_marker_url = (
                    f"{storage_base}/{STORE_PREFIX}/{fragment_hash}/info.json")
                print(f"Writing fragment commit marker: {fragment_marker_url}")
                _write_json_atomic(
                    fragment_marker_url,
                    {"outputs": fragment_outputs},
                    storage_kwargs,
                )

        print(f"Execution completed successfully")

        # Durable completion marker. The pod's exit code (sys.exit(0) below → K8s job status) is
        # the normal success signal, but the Job is TTL-reaped 1h after finishing, so a monitor
        # that only arrives after that would otherwise have no way to tell "succeeded" from
        # "failed". Write a version-level info.json whose mere PRESENCE means "this version
        # completed successfully" — the backend consults it only on the TTL-404 recovery path
        # (never on the normal exit-code path), so this is backwards-compatible with older
        # runner images that don't write it. Written LAST, after run() has returned and all
        # per-dataset outputs are in storage, so marker-present never races ahead of the outputs
        # it attests to. Deliberately NOT written on the failure path below (absence = not
        # successfully completed). See docs/plans/db-monitor-resilience-retry-and-sweep.md.
        marker_url = f"{storage_base}/processes/{process_id}/{version}/info.json"
        print(f"Writing completion marker: {marker_url}")
        with fsspec.open(marker_url, 'w', **storage_kwargs) as f:
            json.dump({"status": "done", "completed_at": datetime.utcnow().isoformat() + "Z"}, f)

        sys.exit(0)

    except Exception as e:
        print(f"ERROR: {str(e)}", file=sys.stderr)
        traceback.print_exc()
        sys.exit(1)

    finally:
        # Don't leave the refresher subprocess running after the pod's main container should have
        # exited — the pod would otherwise hang waiting on a lingering child.
        if refresher_process is not None and refresher_process.poll() is None:
            refresher_process.terminate()
            try:
                refresher_process.wait(timeout=5)
            except subprocess.TimeoutExpired:
                refresher_process.kill()


if __name__ == '__main__':
    main()

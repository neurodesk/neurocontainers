#!/usr/bin/env python3
"""OpenRecon image adapter entrypoint for GlioMODA (neurodesk/webapps CLI).

Enforces explicit per-study scan-set selection, unselected ``scaninput``
rejection, shared header contrast validation, fail-closed study-store
reconciliation under a per-study ``fcntl.flock`` lock, per-role expiry,
keyed-hash (HMAC-SHA256) patient isolation with zero plaintext PII on disk or
in logs, compact unique acquisition references, and guaranteed single delivery
of original images on every refusal or failure — without modifying the shared
``macros/openrecon_webapp`` runtime.
"""

from __future__ import annotations

import contextlib
import hashlib
import importlib.util
import json
import os
import sys
import tempfile
import threading
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Iterator

import openrecon_webapp

try:
    import fcntl
except ImportError:  # pragma: no cover - Linux OpenRecon containers always have fcntl
    fcntl = None  # type: ignore[assignment]

try:
    import scan_metadata
except ImportError:
    _sm_path = Path(__file__).resolve().with_name("scan_metadata.py")
    _sm_spec = importlib.util.spec_from_file_location("scan_metadata", _sm_path)
    assert _sm_spec is not None and _sm_spec.loader is not None
    scan_metadata = importlib.util.module_from_spec(_sm_spec)
    sys.modules["scan_metadata"] = scan_metadata
    _sm_spec.loader.exec_module(scan_metadata)

PROFILE_PATH = Path(__file__).resolve().with_name("openrecon_profile.json")
LOCK_TIMEOUT_SECONDS = 15.0

_CTX = threading.local()

_ROLE_LABELS = scan_metadata.ROLE_LABELS
_SET_LABELS: dict[str, str] = {
    "t1c": "T1c only",
    "t1c-t2f": "T1c + FLAIR",
    "t1c-t1n": "T1c + T1",
    "t1c-t2w": "T1c + T2",
    "t1c-t1n-t2w": "T1c + T1 + T2",
    "t1c-t2f-t1n-t2w": "All four (T1c + FLAIR + T1 + T2)",
}
SUPPORTED_SETS: dict[str, tuple[str, ...]] = {
    "t1c": ("t1c",),
    "t1c-t2f": ("t1c", "t2f"),
    "t1c-t1n": ("t1c", "t1n"),
    "t1c-t2w": ("t1c", "t2w"),
    "t1c-t1n-t2w": ("t1c", "t1n", "t2w"),
    "t1c-t2f-t1n-t2w": ("t1c", "t2f", "t1n", "t2w"),
}


@dataclass
class _HeldScan(openrecon_webapp.multi_input.MultiInput):
    """Returned to process_profile when a scan waits or is outside the chosen set."""

    custom_message: str = ""

    @property
    def waiting_message(self) -> str:
        return self.custom_message or super().waiting_message


def validate_role_metadata(
    role: str, images: list[Any], metadata: Any, *, mrd_mod: Any = None
) -> list[str]:
    """Refuse clear role-vs-header contradictions; return warnings when ambiguous."""
    mrd = mrd_mod or openrecon_webapp.ismrmrd
    _, warnings = scan_metadata.validate_role_metadata(
        role, images, metadata, mrd_mod=mrd
    )
    return warnings


class _StudySidecar:
    """Private per-study JSON sidecar with per-role TTL, keyed PII hashes, and flock."""

    SCHEMA_VERSION = 2

    def __init__(self, input_cfg: dict[str, Any], app: str, study_uid: str):
        cfg = input_cfg["store"]
        self.root = Path(cfg.get("root", openrecon_webapp.multi_input.DEFAULT_STORE_ROOT))
        self.max_age = float(cfg["hours"]) * 3600.0
        self.digest = hashlib.sha256(f"{app}\n{study_uid}".encode()).hexdigest()
        self.path = self.root / f"{self.digest[:32]}.gliomoda_state.json"
        self.lock_path = self.root / f"{self.digest[:32]}.gliomoda.lock"

    def _prepare_root(self) -> None:
        if self.root.is_symlink():
            raise RuntimeError(f"Scan store must not be a symlink: {self.root}")
        self.root.mkdir(mode=0o700, parents=True, exist_ok=True)
        os.chmod(self.root, 0o700)

    @contextlib.contextmanager
    def locked(self, timeout: float | None = None) -> Iterator[None]:
        self._prepare_root()
        if self.lock_path.is_symlink():
            raise RuntimeError(f"Study lock must not be a symlink: {self.lock_path}")
        wait_limit = LOCK_TIMEOUT_SECONDS if timeout is None else float(timeout)
        fd = os.open(str(self.lock_path), os.O_CREAT | os.O_RDWR, 0o600)
        os.chmod(self.lock_path, 0o600)
        acquired = False
        try:
            if fcntl is not None:
                deadline = time.monotonic() + max(0.0, wait_limit)
                while True:
                    try:
                        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                        acquired = True
                        break
                    except BlockingIOError:
                        if time.monotonic() >= deadline:
                            raise TimeoutError(
                                f"Could not acquire study lock within {wait_limit:g}s; "
                                "another scan for this study is still being processed. "
                                "Please retry this scan."
                            ) from None
                        time.sleep(0.02)
            yield
        finally:
            if acquired and fcntl is not None:
                try:
                    fcntl.flock(fd, fcntl.LOCK_UN)
                except OSError:
                    pass
            os.close(fd)

    def purge(self, now: float | None = None) -> None:
        if self.root.is_symlink() or not self.root.is_dir():
            return
        ts = time.time() if now is None else now
        oldest = ts - self.max_age
        for item in self.root.glob("*.gliomoda_state.json"):
            try:
                if item.is_symlink() or item.lstat().st_mtime < oldest:
                    item.unlink(missing_ok=True)
            except OSError:
                continue

    def load(self, now: float | None = None) -> tuple[dict[str, Any] | None, bool]:
        """Return ``(state, was_corrupt)`` after enforcing per-role expiry."""
        ts = time.time() if now is None else now
        self.purge(now=ts)
        if self.path.is_symlink():
            self.path.unlink(missing_ok=True)
            return None, True
        if not self.path.is_file():
            return None, False
        if self.path.lstat().st_mtime < ts - self.max_age:
            self.path.unlink(missing_ok=True)
            return None, False
        try:
            data = json.loads(self.path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            self.path.unlink(missing_ok=True)
            return None, True
        if (
            not isinstance(data, dict)
            or data.get("schema_version") != self.SCHEMA_VERSION
            or not isinstance(data.get("roles"), dict)
            or not isinstance(data.get("patient_hashes"), dict)
        ):
            self.path.unlink(missing_ok=True)
            return None, True
        # Expire individual role entries independently by their own saved_at timestamp.
        oldest = ts - self.max_age
        fresh_roles: dict[str, Any] = {}
        for role, entry in data["roles"].items():
            if not isinstance(entry, dict):
                continue
            try:
                saved_at = float(entry.get("saved_at", 0.0))
            except (TypeError, ValueError):
                continue
            if saved_at >= oldest and entry.get("acquisition_id"):
                fresh_roles[role] = entry
        if not fresh_roles:
            self.path.unlink(missing_ok=True)
            return None, False
        data["roles"] = fresh_roles
        # Rebuild active patient_hashes strictly from remaining unexpired roles.
        active_hashes: dict[str, str] = {}
        for entry in fresh_roles.values():
            for field, digest in (entry.get("patient_hashes") or {}).items():
                active_hashes[field] = str(digest)
        data["patient_hashes"] = active_hashes
        return data, False

    def save(self, data: dict[str, Any]) -> None:
        self._prepare_root()
        if self.path.is_symlink():
            raise RuntimeError(f"Study record must not be a symlink: {self.path}")
        payload = {**data, "schema_version": self.SCHEMA_VERSION}
        fd, tmp = tempfile.mkstemp(prefix=".gliomoda_state.", dir=str(self.root))
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as handle:
                handle.write(f"{json.dumps(payload, indent=2)}\n")
            os.chmod(tmp, 0o600)
            os.replace(tmp, self.path)
        except BaseException:
            Path(tmp).unlink(missing_ok=True)
            raise


def _reconcile_store_and_record(
    store: Any,
    state: dict[str, Any] | None,
    key: bytes,
    mrd_mod: Any,
) -> tuple[dict[str, Any] | None, list[str]]:
    """Fail-closed reconciliation between ``_StudyStore`` scan files and sidecar entries.

    Any stored scan file without a matching, unexpired sidecar entry (by role,
    acquisition_id, and keyed patient hash) is immediately unlinked and listed
    in ``invalidated_roles`` so it can never be combined with another patient
    or an inconsistent acquisition.
    """
    invalidated: list[str] = []
    if not store.study_dir.is_dir() or store.study_dir.is_symlink():
        # No scan files on disk -> any sidecar roles are orphaned; discard them.
        if state and state.get("roles"):
            invalidated.extend(sorted(state["roles"]))
        return None, invalidated

    verified_roles: dict[str, Any] = {}
    state_roles = dict((state.get("roles") if state else {}) or {})

    for path in sorted(store.study_dir.glob("*.scan")):
        if path.is_symlink():
            path.unlink(missing_ok=True)
            continue
        try:
            with path.open("rb") as stream:
                head = json.loads(stream.readline())
                file_roles = list(head.get("roles") or [])
                images = [
                    mrd_mod.Image.deserialize_from(stream.read)
                    for _ in range(int(head["images"]))
                ]
        except Exception:
            path.unlink(missing_ok=True)
            stem = path.stem
            if stem in _ROLE_LABELS and stem not in invalidated:
                invalidated.append(stem)
            continue

        if len(file_roles) != 1 or file_roles[0] not in _ROLE_LABELS:
            path.unlink(missing_ok=True)
            continue

        role = file_roles[0]
        entry = state_roles.get(role)
        if entry is None:
            path.unlink(missing_ok=True)
            invalidated.append(role)
            continue

        try:
            stored_acq_id, _ = scan_metadata.acquisition_identity(images, mrd_mod)
            stored_hashes = scan_metadata.extract_patient_hashes(
                images, None, key, mrd_mod
            )
            record_hashes = entry.get("patient_hashes") or {}
            # Both acquisition_id AND keyed patient hashes must match the record.
            if stored_acq_id != entry.get("acquisition_id"):
                raise ValueError("acquisition_id mismatch")
            scan_metadata.check_patient_hashes(record_hashes, stored_hashes)
            # If the stored image carries patient identifiers that were missing from
            # the record (or vice versa), do not silently assume they match.
            if set(stored_hashes) != set(record_hashes):
                # Allow XML-only fields recorded in record_hashes that images lack,
                # but never allow an image-level identifier absent from record_hashes.
                if not set(stored_hashes).issubset(set(record_hashes)):
                    raise ValueError("unrecorded patient identifier on stored scan")
        except Exception:
            path.unlink(missing_ok=True)
            invalidated.append(role)
            continue

        verified_roles[role] = entry

    # Any sidecar role whose .scan file expired or disappeared from _StudyStore is dropped.
    for role in sorted(state_roles):
        if role not in verified_roles and role not in invalidated:
            invalidated.append(role)

    if not verified_roles:
        return None, invalidated

    active_hashes: dict[str, str] = {}
    for entry in verified_roles.values():
        for field, digest in (entry.get("patient_hashes") or {}).items():
            active_hashes[field] = str(digest)
    reconciled = {
        "sequences": state["sequences"] if state else "",
        "patient_hashes": active_hashes,
        "roles": verified_roles,
    }
    return reconciled, invalidated


def _install_gliomoda_hooks() -> None:
    run_cli = openrecon_webapp.run_webapp_cli
    if not getattr(run_cli, "_gliomoda_hooks_installed", False):

        def guarded_run_cli(executable, argv, **kwargs):
            if kwargs.get("app_label") == "gliomoda" and getattr(_CTX, "active", False):
                try:
                    return run_cli(executable, argv, **kwargs)
                except openrecon_webapp.WebappCliError as exc:
                    report_err = scan_metadata.extract_report_error(list(argv))
                    if report_err and report_err not in str(exc):
                        raise openrecon_webapp.WebappCliError(
                            f"{exc} — {report_err}", returncode=exc.returncode
                        ) from exc
                    raise
            return run_cli(executable, argv, **kwargs)

        guarded_run_cli._gliomoda_hooks_installed = True  # type: ignore[attr-defined]
        openrecon_webapp.run_webapp_cli = guarded_run_cli

    assemble = openrecon_webapp.multi_input.assemble
    if not getattr(assemble, "_gliomoda_hooks_installed", False):

        def guarded_assemble(images, metadata, profile, config, options, **kwargs):
            if profile.get("app") != "gliomoda":
                return assemble(images, metadata, profile, config, options, **kwargs)

            engine = kwargs["engine"]
            mrd_mod = kwargs["mrd_mod"]
            input_cfg = profile["input"]
            scan_id = str(
                engine._config_raw_value(config, "scaninput", "unselected", "str")
            ).strip()

            if scan_id == "unselected" or scan_id not in _ROLE_LABELS:
                raise ValueError(
                    "No scan type was selected in 'This scan contains' (scaninput). "
                    "Choose T1c (t1c), T2-FLAIR (t2f), T1 without contrast (t1n), or "
                    "T2-weighted (t2w). Original images were returned unchanged."
                )

            chosen_seq = str(options.get("sequences", "t1c")).strip()
            if chosen_seq not in SUPPORTED_SETS:
                raise ValueError(
                    f"Unsupported 'Scans to use' value {chosen_seq!r}; "
                    f"supported sets are {', '.join(SUPPORTED_SETS)}."
                )
            needed = list(SUPPORTED_SETS[chosen_seq])

            # 1. Contrast contradiction check (refuses clear mismatches; warns on ambiguity).
            role_warnings = validate_role_metadata(
                scan_id, images, metadata, mrd_mod=mrd_mod
            )

            # 2. Study UID is mandatory for multi-scan isolation; verify before locking.
            study_uid = openrecon_webapp.multi_input._uid(
                images, metadata, "StudyInstanceUID", "studyInformation", engine, mrd_mod
            )
            if not study_uid:
                raise ValueError(
                    "Missing StudyInstanceUID; cannot safely isolate multi-scan study."
                )

            sidecar = _StudySidecar(input_cfg, profile["app"], study_uid)
            store = openrecon_webapp.multi_input._StudyStore(
                input_cfg, profile["app"], study_uid
            )

            # 3. Hold one exclusive per-study flock across read, check, reconcile, assemble, save.
            with sidecar.locked():
                key = scan_metadata.load_or_create_store_key(sidecar.root)
                incoming_hashes = scan_metadata.extract_patient_hashes(
                    images, metadata, key, mrd_mod
                )
                incoming_prov = scan_metadata.scan_provenance(
                    scan_id, images, metadata, mrd_mod
                )
                incoming_prov["warnings"] = role_warnings

                raw_state, was_corrupt = sidecar.load()
                state, invalidated = _reconcile_store_and_record(
                    store, raw_state, key, mrd_mod
                )

                # Check verified active study state for patient or scan-set conflicts.
                if state is not None:
                    scan_metadata.check_patient_hashes(
                        state.get("patient_hashes") or {}, incoming_hashes
                    )
                    for entry in (state.get("roles") or {}).values():
                        scan_metadata.check_patient_hashes(
                            entry.get("patient_hashes") or {}, incoming_hashes
                        )
                    prev_seq = state.get("sequences")
                    if prev_seq and prev_seq != chosen_seq:
                        raise ValueError(
                            f"Conflicting 'Scans to use' choice for this study: earlier "
                            f"scan(s) selected '{prev_seq}' ({_SET_LABELS.get(prev_seq, prev_seq)}), "
                            f"but this scan selected '{chosen_seq}' ({_SET_LABELS[chosen_seq]}). "
                            "Use the same choice on every scan of a study; refusing to mix silently."
                        )

                # Out-of-set scan: return unchanged, do NOT store, do NOT run CLI.
                if scan_id not in needed:
                    msg = (
                        f"Returned original images unchanged. {_ROLE_LABELS[scan_id]} ({scan_id}) "
                        f"is outside the chosen scan set '{_SET_LABELS[chosen_seq]}' ({chosen_seq}) "
                        "and was not stored or used."
                    )
                    return _HeldScan(
                        waiting_for=["outside_chosen_set"],
                        scan_name=_ROLE_LABELS[scan_id],
                        custom_message=msg,
                    )

                # Delegate to shared multi_input.assemble (validates volume & saves incoming scan).
                result = assemble(images, metadata, profile, config, options, **kwargs)

                # Update verified per-study sidecar atomically while still holding the lock.
                roles_state = dict((state.get("roles") if state else {}) or {})
                prev_entry = roles_state.get(scan_id)
                if prev_entry is not None:
                    history = list(prev_entry.get("replaced_history") or [])
                    history.append(str(prev_entry.get("label") or scan_id))
                    incoming_prov["replaced_history"] = history
                    incoming_prov["replaced_prior"] = str(
                        prev_entry.get("label") or scan_id
                    )
                else:
                    incoming_prov["replaced_history"] = []
                    incoming_prov["replaced_prior"] = ""
                incoming_prov["saved_at"] = time.time()
                incoming_prov["patient_hashes"] = incoming_hashes
                roles_state[scan_id] = incoming_prov

                merged_hashes: dict[str, str] = {}
                for entry in roles_state.values():
                    for field, digest in (entry.get("patient_hashes") or {}).items():
                        merged_hashes[field] = str(digest)
                new_state: dict[str, Any] = {
                    "sequences": chosen_seq,
                    "patient_hashes": merged_hashes,
                    "roles": roles_state,
                }
                sidecar.save(new_state)

                if result.waiting_for:
                    missing_labels = ", ".join(
                        f"{_ROLE_LABELS.get(r, r)} ({r})" for r in result.waiting_for
                    )
                    notes: list[str] = []
                    if incoming_prov["replaced_prior"]:
                        notes.append(f"Replaced earlier {incoming_prov['replaced_prior']}.")
                    discarded_needed = [r for r in result.waiting_for if r in invalidated]
                    if discarded_needed or was_corrupt:
                        names = ", ".join(
                            f"{_ROLE_LABELS.get(r, r)} ({r})"
                            for r in (discarded_needed or result.waiting_for)
                        )
                        notes.append(
                            f"Earlier stored scan(s) for {names} could not be verified "
                            "against the study record and were discarded; please resend them."
                        )
                    extra = (" " + " ".join(notes)) if notes else ""
                    msg = (
                        f"Kept this scan ({incoming_prov['label']}) for scan set "
                        f"'{_SET_LABELS[chosen_seq]}' ({chosen_seq}).{extra} "
                        f"Waiting for {missing_labels} from another scan of this study; "
                        "no result yet."
                    )
                    return _HeldScan(
                        waiting_for=result.waiting_for,
                        scan_name=result.scan_name,
                        custom_message=msg,
                    )

                # Fail-closed post-assemble verification: NEVER accept a role without provenance.
                if frozenset(result.roles) != frozenset(needed):
                    raise ValueError(
                        f"Assembled roles {sorted(result.roles)} do not match chosen "
                        f"scan set {needed!r}."
                    )

                scans_used: list[dict[str, str]] = []
                report_warnings: list[str] = []
                for role in needed:
                    entry = new_state["roles"].get(role)
                    if entry is None or not entry.get("acquisition_id"):
                        raise ValueError(
                            f"Stored scan for {_ROLE_LABELS[role]} ({role}) is missing "
                            "verified study provenance; refusing to proceed. Please resend."
                        )
                    scan_metadata.check_patient_hashes(
                        entry.get("patient_hashes") or {}, incoming_hashes
                    )
                    history = list(entry.get("replaced_history") or [])
                    desc_tag = str(entry["label"])
                    if history:
                        if len(history) == 1:
                            replaced_text = f"yes ({history[0]})"
                            desc_tag = f"{desc_tag} [replaced {history[0]}]"
                        else:
                            joined = "; ".join(history)
                            replaced_text = f"yes ({len(history)} prior: {joined})"
                            desc_tag = f"{desc_tag} [replaced {len(history)} prior: {joined}]"
                        report_warnings.append(
                            f"Stored scan for {_ROLE_LABELS[role]} ({role}) was replaced: "
                            f"{entry['label']} replaced earlier {'; '.join(history)}."
                        )
                    else:
                        replaced_text = "no"
                    result.roles[role].description = desc_tag
                    scans_used.append(
                        {
                            "role": role,
                            "series": str(entry["series_description"]),
                            "series_number": str(entry["series_number"] or "-"),
                            "acq_time": str(entry["acquisition_time"] or "-"),
                            "acq_ref": str(entry["acq_ref"] or "-"),
                            "replaced": replaced_text,
                        }
                    )
                    for w in entry.get("warnings") or []:
                        if w not in report_warnings:
                            report_warnings.append(w)

                _CTX.scans_used = scans_used
                _CTX.chosen_seq = chosen_seq
                _CTX.report_warnings = report_warnings
                return result

        guarded_assemble._gliomoda_hooks_installed = True  # type: ignore[attr-defined]
        openrecon_webapp.multi_input.assemble = guarded_assemble

    resolve = openrecon_webapp.resolve_report_artifacts
    if not getattr(resolve, "_gliomoda_hooks_installed", False):

        def enriched_resolve(*args, **kwargs):
            artifacts, metrics = resolve(*args, **kwargs)
            if (
                kwargs.get("expected_app") == "gliomoda"
                and getattr(_CTX, "active", False)
                and "qc-report" in artifacts
            ):
                qc_path = artifacts["qc-report"]
                payload = json.loads(qc_path.read_text(encoding="utf-8"))
                enriched: dict[str, Any] = {}
                if getattr(_CTX, "chosen_seq", ""):
                    enriched["selected_scan_set"] = _CTX.chosen_seq
                if getattr(_CTX, "scans_used", None):
                    enriched["scans_used"] = _CTX.scans_used
                enriched.update(payload)
                existing_warnings = list(enriched.get("warnings") or [])
                for note in getattr(_CTX, "report_warnings", ()):
                    if note not in existing_warnings:
                        existing_warnings.append(note)
                enriched["warnings"] = existing_warnings
                qc_path.write_text(
                    f"{json.dumps(enriched, indent=2)}\n", encoding="utf-8"
                )
            return artifacts, metrics

        enriched_resolve._gliomoda_hooks_installed = True  # type: ignore[attr-defined]
        openrecon_webapp.resolve_report_artifacts = enriched_resolve


def process(connection, config, metadata):
    _install_gliomoda_hooks()
    proxy = scan_metadata.RecoveringConnection(
        connection,
        profile_path=PROFILE_PATH,
        webapp_mod=openrecon_webapp,
        mrd_getter=lambda: openrecon_webapp.ismrmrd,
    )
    _CTX.active = True
    _CTX.conn = proxy
    _CTX.scans_used = []
    _CTX.chosen_seq = ""
    _CTX.report_warnings = []
    try:
        return openrecon_webapp.process_profile(
            proxy,
            config,
            metadata,
            PROFILE_PATH,
            adapter_file=__file__,
        )
    finally:
        _CTX.active = False

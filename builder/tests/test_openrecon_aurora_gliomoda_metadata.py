"""Acceptance and refusal tables for AURORA and GlioMODA OpenRecon metadata rules (R1-R5)."""

from __future__ import annotations

import os
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import numpy as np
import pytest

from builder.tests.test_openrecon_webapp import RecordingConnection
from builder.tests.test_openrecon_webapp_multi_input import (
    MRD,
    _aurora_contract_descriptor,
    _capture_qc_reports,
    _errors,
    _gliomoda_contract_descriptor,
    _meta_images,
    _setup_recipe_env,
    _volume,
    webapp,
)

# 48 realistic Siemens English & German (series_desc, protocol_name, extra_meta, xml_seq_params, role, per_slice_meta)
# Every row must be accepted silently (zero warnings, zero errors) through the real handlers.
REALISTIC_ACCEPT_TABLE: list[
    tuple[str, str, dict[str, Any], Any, str, list[dict[str, Any]] | None]
] = [
    # --- T1 with contrast (14 cases: EN + DE, MPRAGE/VIBE/SPACE/TSE/BLADE/FS) ---
    (
        "t1_mprage_sag_p2_iso_+C",
        "t1_mprage_sag_p2_iso",
        {},
        SimpleNamespace(TE=2.3, TR=1900.0, TI=900.0),
        "t1c",
        None,
    ),
    (
        "t1_mprage_tra_iso_KM",
        "t1_mprage_tra_iso",
        {},
        SimpleNamespace(TE=2.5, TR=2000.0),
        "t1c",
        None,
    ),
    (
        "t1_mprage_cor_p2_post",
        "T1_MPRAGE_COR",
        {},
        SimpleNamespace(TE=3.1, TR=2200.0),
        "t1c",
        None,
    ),
    ("t1_mprage_sag_m.KM", "Kopf_3D", {}, None, "t1c", None),
    ("t1_mprage_tra_n.KM", "T1_3D_iso", {}, None, "t1c", None),
    (
        "t1_vibe_dixon_tra_fs_KM",
        "t1_vibe_dixon_tra",
        {},
        SimpleNamespace(TE=2.4, TR=5.6),
        "t1c",
        None,
    ),
    ("t1_vibe_fs_sag_post", "t1_vibe_sag", {}, None, "t1c", None),
    (
        "t1_space_sag_iso_p2_+C",
        "t1_space_sag",
        {},
        SimpleNamespace(TE=12.0, TR=600.0),
        "t1c",
        None,
    ),
    ("t1_space_tra_fs_KM", "t1_space_tra", {}, None, "t1c", None),
    (
        "t1_tse_tra_p2_KM",
        "t1_tse_tra",
        {},
        SimpleNamespace(TE=9.5, TR=550.0),
        "t1c",
        None,
    ),
    ("t1_blade_tra_fs_post", "t1_blade_tra", {}, None, "t1c", None),
    (
        "t1_fl2d_tra_p2_Gadovist",
        "t1_fl2d_tra",
        {"ContrastBolusAgent": "Gadovist"},
        None,
        "t1c",
        None,
    ),
    (
        "t1_mprage_sag_p2_iso",
        "t1_mprage_sag_p2_iso",
        {"ContrastBolusAgent": "Dotarem"},
        None,
        "t1c",
        None,
    ),
    (
        "t1_mprage_sag_p2_iso_+C",
        "t1_mprage_sag_p2_iso_+C",
        {},
        None,
        "t1c",
        [
            {"EchoTime": "2.3"},
            {"EchoTime": "2.4"},
            {"EchoTime": "2.5"},
            {"EchoTime": "2.3"},
        ],
    ),
    # --- T1 native / pre-contrast (10 cases: EN + DE) ---
    (
        "t1_mprage_sag_p2_iso_nativ",
        "t1_mprage_sag_p2_iso",
        {},
        SimpleNamespace(TE=2.3, TR=1900.0, TI=900.0),
        "t1n",
        None,
    ),
    (
        "t1_mprage_tra_ohne_KM",
        "t1_mprage_tra",
        {},
        SimpleNamespace(TE=2.9, TR=2100.0),
        "t1n",
        None,
    ),
    ("t1_mprage_sag_o.KM", "T1_3D_sag", {}, None, "t1n", None),
    ("t1_mprage_cor_pre_contrast", "t1_mprage_cor", {}, None, "t1n", None),
    (
        "t1_tse_tra_p2_nativ",
        "t1_tse_tra",
        {},
        SimpleNamespace(TE=10.0, TR=520.0),
        "t1n",
        None,
    ),
    ("t1_tse_sag_vor_KM", "t1_tse_sag", {}, None, "t1n", None),
    ("t1_vibe_tra_fs_unenhanced", "t1_vibe_tra", {}, None, "t1n", None),
    ("t1_space_sag_iso_pre", "t1_space_sag", {}, None, "t1n", None),
    ("t1_blade_tra_p2_native", "t1_blade_tra", {}, None, "t1n", None),
    (
        "t1_mprage_sag_p2_iso_nativ",
        "t1_mprage_sag_p2_iso",
        {},
        None,
        "t1n",
        [
            {"EchoTime": "2.2", "RepetitionTime": "1900"},
            {"EchoTime": "2.3", "RepetitionTime": "1905"},
            {"EchoTime": "2.4", "RepetitionTime": "1900"},
            {"EchoTime": "2.3", "RepetitionTime": "1900"},
        ],
    ),
    # --- T2-FLAIR / dark-fluid (14 cases: EN + DE, including Astra's generic T2 protocol pairs & missing TI) ---
    ("t2_flair_tra", "T2", {}, SimpleNamespace(TE=90.0, TR=9000.0), "t2f", None),
    (
        "t2_space_dark-fluid_sag",
        "t2_space_sag",
        {},
        SimpleNamespace(TE=385.0, TR=5000.0),
        "t2f",
        None,
    ),
    (
        "t2_space_da-fl_sag_p2_iso",
        "t2_space_sag_iso",
        {},
        SimpleNamespace(TE=390.0, TR=5000.0, TI=1800.0),
        "t2f",
        None,
    ),
    (
        "t2_tirm_tra_dark-fluid",
        "t2_tirm_tra",
        {},
        SimpleNamespace(TE=85.0, TR=8500.0, TI=2500.0),
        "t2f",
        None,
    ),
    (
        "t2_tirm_tra_dark-fluid_p2",
        "T2_tra",
        {},
        SimpleNamespace(TE=88.0, TR=9000.0),
        "t2f",
        None,
    ),
    ("t2_space_da-fl_sag_fs_iso", "t2_space_sag", {}, None, "t2f", None),
    ("t2_flair_cor_p2", "T2_COR", {}, SimpleNamespace(TE=95.0, TR=9000.0), "t2f", None),
    ("t2_flair_sag_iso_p2", "t2_flair_sag", {}, None, "t2f", None),
    (
        "t2_blade_tra_dark-fluid",
        "t2_blade_tra",
        {},
        SimpleNamespace(TE=110.0, TR=8000.0),
        "t2f",
        None,
    ),
    ("t2_tirm_cor_dark-fluid_fs", "T2_TIRM", {}, None, "t2f", None),
    (
        "3D_FLAIR_sag_iso",
        "T2_SPACE_3D",
        {},
        SimpleNamespace(TE=350.0, TR=4800.0),
        "t2f",
        None,
    ),
    ("t2_space_dark-fluid_tra_p2", "t2_space_tra", {}, None, "t2f", None),
    ("t2_flair_tra_fs_p2", "T2_FLAIR", {}, None, "t2f", None),
    (
        "t2_space_da-fl_sag_p2_iso",
        "t2_space_sag",
        {},
        None,
        "t2f",
        [
            {"EchoTime": "380", "RepetitionTime": "5000"},
            {"EchoTime": "385", "RepetitionTime": "5000"},
            {"EchoTime": "390", "RepetitionTime": "5000"},
            {"EchoTime": "385", "RepetitionTime": "5000"},
        ],
    ),
    # --- Conventional T2 (10 cases: EN + DE, TSE/SPACE/BLADE/FS) ---
    (
        "t2_tse_tra_p2",
        "t2_tse_tra",
        {},
        SimpleNamespace(TE=95.0, TR=4500.0),
        "t2w",
        None,
    ),
    ("t2_tse_cor_p2", "T2_COR", {}, SimpleNamespace(TE=92.0, TR=4200.0), "t2w", None),
    (
        "t2_tse_sag_p2",
        "t2_tse_sag",
        {},
        SimpleNamespace(TE=100.0, TR=4600.0),
        "t2w",
        None,
    ),
    (
        "t2_space_sag_p2_iso",
        "t2_space_sag",
        {},
        SimpleNamespace(TE=408.0, TR=3200.0),
        "t2w",
        None,
    ),
    ("t2_space_tra_iso", "T2_3D", {}, None, "t2w", None),
    (
        "t2_blade_tra_p2",
        "t2_blade_tra",
        {},
        SimpleNamespace(TE=105.0, TR=4800.0),
        "t2w",
        None,
    ),
    ("t2_blade_cor_fs", "t2_blade_cor", {}, None, "t2w", None),
    ("t2_tse_tra_fs_p2", "T2_TSE_TRA", {}, None, "t2w", None),
    (
        "t2_haste_tra_p2",
        "t2_haste_tra",
        {},
        SimpleNamespace(TE=90.0, TR=1500.0),
        "t2w",
        None,
    ),
    (
        "t2_tse_tra_p2",
        "t2_tse_tra",
        {},
        None,
        "t2w",
        [
            {"EchoTime": "94.0"},
            {"EchoTime": "96.0"},
            {"EchoTime": "95.0"},
            {"EchoTime": "95.0"},
        ],
    ),
]

# Contradiction / malformed-identity cases that MUST REFUSE regardless of list order, duplicates,
# or whether the conflicting metadata sits on the first, middle, or last slice.
# Tuple: (case_id, role, base_desc, conflict_field, conflict_values, base_slice_value, expected_substr)
REALISTIC_REFUSE_TABLE: list[tuple[str, str, str, str, list[Any], Any, str]] = [
    (
        "t1c_vs_no_contrast",
        "t1c",
        "t1_mprage_sag_+C",
        "SeriesDescription",
        ["T1c", "T1_no_contrast"],
        "t1_mprage_sag_+C",
        "pre-contrast",
    ),
    (
        "t1c_vs_flair",
        "t1c",
        "t1_mprage_sag_+C",
        "SeriesDescription",
        ["T1c", "FLAIR"],
        "t1_mprage_sag_+C",
        "FLAIR",
    ),
    (
        "t1_vs_flair_two_items",
        "t1c",
        "t1_mprage_sag_+C",
        "SeriesDescription",
        ["T1", "FLAIR"],
        "t1_mprage_sag_+C",
        "FLAIR",
    ),
    (
        "t1c_vs_t2_protocol",
        "t1c",
        "t1_mprage_sag_+C",
        "ProtocolName",
        ["T1_MPRAGE_+C", "T2_TSE"],
        "t1_mprage_sag_+C",
        "T2",
    ),
    (
        "t1c_vs_dwi_seq",
        "t1c",
        "t1_mprage_sag_+C",
        "SequenceDescription",
        ["T1c", "DWI_b1000"],
        "t1_mprage_sag_+C",
        "non-conventional",
    ),
    (
        "t1c_agent_no_contrast",
        "t1c",
        "t1_mprage_sag_+C",
        "ContrastBolusAgent",
        ["No Contrast"],
        "",
        "contrast",
    ),
    (
        "t1c_agent_without_contrast",
        "t1c",
        "t1_mprage_sag_+C",
        "ContrastBolusAgent",
        ["without contrast"],
        "",
        "contrast",
    ),
    (
        "t1c_agent_no_iv_contrast",
        "t1c",
        "t1_mprage_sag_+C",
        "ContrastBolusAgent",
        ["No IV Contrast"],
        "",
        "contrast",
    ),
    (
        "t1c_agent_gadovist_and_no_contrast",
        "t1c",
        "t1_mprage_sag",
        "ContrastBolusAgent",
        ["Gadovist", "no contrast"],
        "Gadovist",
        "contrast",
    ),
    (
        "t1c_agent_gadovist_and_zero_ml",
        "t1c",
        "t1_mprage_sag",
        "ContrastBolusAgent",
        ["Gadovist", "0 ml"],
        "Gadovist",
        "contrast",
    ),
    (
        "t1c_agent_gadovist_and_zero_dec",
        "t1c",
        "t1_mprage_sag",
        "ContrastBolusAgent",
        ["Gadovist", "0.0"],
        "Gadovist",
        "contrast",
    ),
    (
        "t1n_vs_t1c",
        "t1n",
        "t1_mprage_sag_nativ",
        "SeriesDescription",
        ["T1_nativ", "T1c"],
        "t1_mprage_sag_nativ",
        "contrast",
    ),
    (
        "t2f_vs_t1",
        "t2f",
        "t2_space_da-fl_sag",
        "SeriesDescription",
        ["T2_FLAIR", "T1_MPRAGE"],
        "t2_space_da-fl_sag",
        "T1",
    ),
    (
        "t2w_vs_flair",
        "t2w",
        "t2_tse_tra_p2",
        "SeriesDescription",
        ["T2_TSE", "T2_FLAIR"],
        "t2_tse_tra_p2",
        "FLAIR",
    ),
    (
        "t2w_vs_t1",
        "t2w",
        "t2_tse_tra_p2",
        "SeriesDescription",
        ["T2_TSE", "T1_MPRAGE"],
        "t2_tse_tra_p2",
        "T1",
    ),
    (
        "patient_id_multivalued",
        "t1c",
        "t1_mprage_sag_+C",
        "PatientID",
        ["COMMON", "ID-A"],
        "COMMON",
        "Patient details differ",
    ),
    (
        "patient_name_multivalued",
        "t1c",
        "t1_mprage_sag_+C",
        "PatientName",
        ["Doe^Jane", "Doe^John"],
        "Doe^Jane",
        "Patient details differ",
    ),
    (
        "patient_bdate_multivalued",
        "t1c",
        "t1_mprage_sag_+C",
        "PatientBirthDate",
        ["1980-01-02", "1980-02-01"],
        "19800102",
        "Patient details differ",
    ),
    (
        "series_uid_multivalued",
        "t1c",
        "t1_mprage_sag_+C",
        "SeriesInstanceUID",
        ["1.2.3.4", "1.2.3.7"],
        "1.2.3.4",
        "SeriesInstanceUID",
    ),
    (
        "study_uid_empty_and_uid",
        "t1c",
        "t1_mprage_sag_+C",
        "StudyInstanceUID",
        ["", "1.2.3.23"],
        "1.2.3.23",
        "StudyInstanceUID",
    ),
    (
        "study_uid_two_uids",
        "t1c",
        "t1_mprage_sag_+C",
        "StudyInstanceUID",
        ["1.2.3.23", "1.2.3.24"],
        "1.2.3.23",
        "StudyInstanceUID",
    ),
]


def _xml_hdr(
    *,
    protocol: Any = None,
    seq_params: Any = None,
    patient_id: Any = None,
    patient_name: Any = None,
    patient_bdate: Any = None,
    study_uid: Any = None,
) -> Any:
    return SimpleNamespace(
        measurementInformation=SimpleNamespace(protocolName=protocol)
        if protocol is not None
        else None,
        sequenceParameters=seq_params,
        subjectInformation=SimpleNamespace(
            patientID=patient_id,
            patientName=patient_name,
            patientBirthdate=patient_bdate,
        ),
        studyInformation=SimpleNamespace(studyInstanceUID=study_uid)
        if study_uid is not None
        else None,
    )


def _with_slice_overrides(
    imgs: list[Any], overrides: dict[int, dict[str, Any]]
) -> list[Any]:
    from builder.tests.test_openrecon_webapp import FakeMeta

    for idx, fields in overrides.items():
        m = FakeMeta.deserialize(imgs[idx].attribute_string)
        for k, v in fields.items():
            m[k] = v
        imgs[idx].attribute_string = m.serialize()
    return imgs


def test_realistic_accept_table_both_handlers(tmp_path: Path, monkeypatch):
    """48 realistic Siemens EN/DE name+protocol pairs accepted silently in both handlers,
    including reversed lists, duplicates, per-slice timing variation, missing TI, and repeated scans."""
    pytest.importorskip("PIL")
    assert len(REALISTIC_ACCEPT_TABLE) >= 40
    a_dir, g_dir = tmp_path / "aurora", tmp_path / "gliomoda"
    a_dir.mkdir()
    g_dir.mkdir()
    aurora, _ = _setup_recipe_env(
        "aurora", "aurora", _aurora_contract_descriptor(), a_dir, monkeypatch
    )
    aurora_sha = os.environ["OPENRECON_DESCRIPTOR_SHA256"]
    glio, _ = _setup_recipe_env(
        "gliomoda-webapp",
        "gliomodawebapp",
        _gliomoda_contract_descriptor(),
        g_dir,
        monkeypatch,
    )
    glio_sha = os.environ["OPENRECON_DESCRIPTOR_SHA256"]
    qc_reports = _capture_qc_reports(monkeypatch)

    for idx, (sdesc, proto, extra, seq_params, role, per_slice) in enumerate(
        REALISTIC_ACCEPT_TABLE
    ):
        # Verify normal, duplicated, and reversed-list variants via direct handler validation,
        # plus real end-to-end handler.process() execution for t1c (aurora + gliomoda) and full multi-role runs.
        for variant_desc in (sdesc, [sdesc, sdesc]):
            imgs = _meta_images(
                _volume(200 + (idx % 10)),
                study=f"1.2.840.acc.{idx}",
                description=sdesc,
                extra_meta={
                    "SeriesDescription": variant_desc,
                    "ProtocolName": proto,
                    "PatientID": "PAT-ACC",
                    **extra,
                },
            )
            if per_slice:
                _with_slice_overrides(
                    imgs, {i: d for i, d in enumerate(per_slice[: len(imgs)])}
                )
            xml = _xml_hdr(protocol=proto, seq_params=seq_params, patient_id="PAT-ACC")

            gw = glio.validate_role_metadata(role, imgs, xml)
            assert gw == [], (
                f"gliomoda unexpected warning for {role} ({sdesc!r}, {proto!r}): {gw}"
            )
            if role == "t1c":
                _, aw = aurora.validate_t1c_metadata(imgs, xml)
                assert aw == [], (
                    f"aurora unexpected warning for ({sdesc!r}, {proto!r}): {aw}"
                )

        # Real process() execution on EVERY row of REALISTIC_ACCEPT_TABLE!
        imgs = _meta_images(
            _volume(205),
            study=f"1.2.840.acc.proc.{idx}",
            description=sdesc,
            extra_meta={
                "SeriesDescription": sdesc,
                "ProtocolName": proto,
                "PatientID": "PAT-ACC",
                **extra,
            },
        )
        if per_slice:
            _with_slice_overrides(
                imgs, {i: d for i, d in enumerate(per_slice[: len(imgs)])}
            )
        xml = _xml_hdr(protocol=proto, seq_params=seq_params, patient_id="PAT-ACC")

        if role == "t1c":
            monkeypatch.setenv("OPENRECON_DESCRIPTOR_SHA256", aurora_sha)
            ca = RecordingConnection(imgs)
            aurora.process(ca, {"parameters": {"sendoriginal": False}}, xml)
            assert ca.closed and _errors(ca) == "" and len(ca.batches) == 3, (
                f"aurora process failed on accept row {idx} ({sdesc!r}, {proto!r}): {_errors(ca)}"
            )
            assert qc_reports[-1]["warnings"] == [], (
                f"aurora warnings on accept row {idx}: {qc_reports[-1]['warnings']}"
            )

            monkeypatch.setenv("OPENRECON_DESCRIPTOR_SHA256", glio_sha)
            cg = RecordingConnection(imgs)
            glio.process(
                cg,
                {
                    "parameters": {
                        "scaninput": "t1c",
                        "sequences": "t1c",
                        "sendoriginal": False,
                    }
                },
                xml,
            )
            assert cg.closed and _errors(cg) == "" and len(cg.batches) == 3, (
                f"gliomoda process failed on accept row {idx} ({sdesc!r}, {proto!r}): {_errors(cg)}"
            )
            assert qc_reports[-1]["warnings"] == [], (
                f"gliomoda warnings on accept row {idx}: {qc_reports[-1]['warnings']}"
            )
        else:
            seq_set = f"t1c-{role}"
            monkeypatch.setenv("OPENRECON_DESCRIPTOR_SHA256", glio_sha)
            c1 = RecordingConnection(imgs)
            glio.process(
                c1,
                {
                    "parameters": {
                        "scaninput": role,
                        "sequences": seq_set,
                        "sendoriginal": False,
                    }
                },
                xml,
            )
            assert c1.closed and _errors(c1) == "", (
                f"gliomoda wait failed on accept row {idx} ({sdesc!r}, {proto!r}): {_errors(c1)}"
            )
            if idx in (14, 24, 38):
                # Repeat the same scan (replacement scan) then send T1c -> completes with zero warnings
                c1_rep = RecordingConnection(imgs)
                glio.process(
                    c1_rep,
                    {
                        "parameters": {
                            "scaninput": role,
                            "sequences": seq_set,
                            "sendoriginal": False,
                        }
                    },
                    xml,
                )
                assert c1_rep.closed and _errors(c1_rep) == ""
            t1c_imgs = _meta_images(
                _volume(206),
                study=f"1.2.840.acc.proc.{idx}",
                description="t1_mprage_sag_p2_iso_+C",
                extra_meta={
                    "SeriesDescription": "t1_mprage_sag_p2_iso_+C",
                    "PatientID": "PAT-ACC",
                },
            )
            c2 = RecordingConnection(t1c_imgs)
            glio.process(
                c2,
                {
                    "parameters": {
                        "scaninput": "t1c",
                        "sequences": seq_set,
                        "sendoriginal": False,
                    }
                },
                None,
            )
            assert c2.closed and _errors(c2) == "" and len(c2.batches) == 3, (
                f"gliomoda complete failed on accept row {idx} ({sdesc!r}, {proto!r}): {_errors(c2)}"
            )
            assert qc_reports[-1]["warnings"] == [], (
                f"unexpected warnings for {seq_set} ({sdesc!r}, {proto!r}): {qc_reports[-1]['warnings']}"
            )


def test_realistic_refuse_table_both_handlers_order_duplicates_and_slice_positions(
    tmp_path: Path, monkeypatch
):
    """Every refusal case tested through real aurora.process and gliomodawebapp.process,
    with normal order, reversed order, duplicates, and the conflict in first, middle, and last slice."""
    pytest.importorskip("PIL")
    a_dir, g_dir = tmp_path / "aurora", tmp_path / "gliomoda"
    a_dir.mkdir()
    g_dir.mkdir()
    aurora, _ = _setup_recipe_env(
        "aurora", "aurora", _aurora_contract_descriptor(), a_dir, monkeypatch
    )
    aurora_sha = os.environ["OPENRECON_DESCRIPTOR_SHA256"]
    glio, _ = _setup_recipe_env(
        "gliomoda-webapp",
        "gliomodawebapp",
        _gliomoda_contract_descriptor(),
        g_dir,
        monkeypatch,
    )
    glio_sha = os.environ["OPENRECON_DESCRIPTOR_SHA256"]

    for (
        case_id,
        role,
        base_desc,
        field,
        vals,
        base_val,
        expected_substr,
    ) in REALISTIC_REFUSE_TABLE:
        variants: list[tuple[str, Any]] = [("normal", list(vals))]
        if len(vals) > 1:
            variants.append(("reversed", list(reversed(vals))))
            variants.append(("duplicated", [vals[0], *vals, vals[-1]]))
        for vname, vlist in variants:
            val_to_set: Any = vlist[0] if len(vlist) == 1 else vlist
            for pos_name, slice_idx in (("first", 0), ("middle", 2), ("last", 4)):
                base_extra: dict[str, Any] = {
                    "SeriesDescription": base_desc,
                    "StudyInstanceUID": "1.2.3.23",
                    "SeriesInstanceUID": "1.2.3.4",
                }
                if (
                    field
                    not in (
                        "StudyInstanceUID",
                        "SeriesInstanceUID",
                        "SeriesDescription",
                    )
                    and base_val
                ):
                    base_extra[field] = base_val
                imgs = _meta_images(
                    np.full((4, 4, 5), 210, dtype=np.uint16),
                    study="1.2.3.23",
                    description=base_desc,
                    extra_meta=base_extra,
                )
                _with_slice_overrides(imgs, {slice_idx: {field: val_to_set}})

                monkeypatch.setenv("OPENRECON_DESCRIPTOR_SHA256", glio_sha)
                cg = RecordingConnection(imgs)
                glio.process(
                    cg,
                    {
                        "parameters": {
                            "scaninput": role,
                            "sequences": "t1c" if role == "t1c" else f"t1c-{role}",
                            "sendoriginal": False,
                        }
                    },
                    None,
                )
                g_err = _errors(cg)
                assert cg.closed and g_err != "", (
                    f"gliomoda failed to refuse {case_id} ({vname}, {pos_name})"
                )
                assert expected_substr.lower() in g_err.lower(), (
                    f"gliomoda {case_id} ({vname}, {pos_name}): {g_err!r}"
                )
                assert sum(len(b) for b in cg.batches) == len(imgs)

                if role == "t1c":
                    monkeypatch.setenv("OPENRECON_DESCRIPTOR_SHA256", aurora_sha)
                    ca = RecordingConnection(imgs)
                    aurora.process(ca, {"parameters": {"sendoriginal": False}}, None)
                    a_err = _errors(ca)
                    assert ca.closed and a_err != "", (
                        f"aurora failed to refuse {case_id} ({vname}, {pos_name})"
                    )
                    assert expected_substr.lower() in a_err.lower(), (
                        f"aurora {case_id} ({vname}, {pos_name}): {a_err!r}"
                    )
                    assert sum(len(b) for b in ca.batches) == len(imgs)


def test_xmldate_birthdate_and_name_normalization_and_zero_contrast_agent(
    tmp_path: Path, monkeypatch
):
    """Astra items 1 & 2: XmlDate tuple subclass, ISO vs DICOM dates, trailing ^ in names,
    and ContrastBolusAgent '0.0' / '0 ml' / 'No Contrast' never counting as positive contrast."""
    pytest.importorskip("PIL")
    xs_dt = pytest.importorskip("xsdata.models.datatype")
    XmlDate = xs_dt.XmlDate

    a_dir, g_dir = tmp_path / "aurora", tmp_path / "gliomoda"
    a_dir.mkdir()
    g_dir.mkdir()
    aurora, _ = _setup_recipe_env(
        "aurora", "aurora", _aurora_contract_descriptor(), a_dir, monkeypatch
    )
    aurora_sha = os.environ["OPENRECON_DESCRIPTOR_SHA256"]
    glio, _ = _setup_recipe_env(
        "gliomoda-webapp",
        "gliomodawebapp",
        _gliomoda_contract_descriptor(),
        g_dir,
        monkeypatch,
    )
    glio_sha = os.environ["OPENRECON_DESCRIPTOR_SHA256"]
    qc_reports = _capture_qc_reports(monkeypatch)

    # 1a. XmlDate(1980, 1, 2) vs XmlDate(1980, 2, 1) across roles -> MUST REFUSE (must NOT sort tuple parts!)
    monkeypatch.setenv("OPENRECON_DESCRIPTOR_SHA256", glio_sha)
    st_bd_diff = "1.2.840.bd.diff"
    c1 = RecordingConnection(
        _meta_images(_volume(211), study=st_bd_diff, description="t2_space_da-fl_sag")
    )
    glio.process(
        c1,
        {
            "parameters": {
                "scaninput": "t2f",
                "sequences": "t1c-t2f",
                "sendoriginal": False,
            }
        },
        _xml_hdr(patient_bdate=XmlDate(1980, 1, 2)),
    )
    assert c1.closed and _errors(c1) == ""
    c2 = RecordingConnection(
        _meta_images(_volume(212), study=st_bd_diff, description="t1_mprage_sag_+C")
    )
    glio.process(
        c2,
        {
            "parameters": {
                "scaninput": "t1c",
                "sequences": "t1c-t2f",
                "sendoriginal": False,
            }
        },
        _xml_hdr(patient_bdate=XmlDate(1980, 2, 1)),
    )
    assert c2.closed and "Patient details differ across roles" in _errors(c2)

    # 1b. Same patient: XmlDate(1980, 1, 2) vs DICOM image "19800102", identical ISO "1980-01-02",
    #     and PatientName "Doe^Jane^^^" vs "Doe^Jane" -> MUST ACCEPT with zero warnings!
    for idx, (bd1, bd2, nm1, nm2) in enumerate(
        (
            (XmlDate(1980, 1, 2), "19800102", "Doe^Jane^^^", "Doe^Jane"),
            ("1980-01-02", "1980-01-02", "  Doe ^ Jane  ^^ ", "doe^jane"),
            (XmlDate(1980, 1, 2), "1980-01-02", "Doe^Jane", "Doe^Jane^^^"),
        )
    ):
        st = f"1.2.840.bd.same.{idx}"
        f_imgs = _meta_images(
            _volume(213),
            study=st,
            description="t2_space_da-fl_sag",
            extra_meta={"SeriesDescription": "t2_space_da-fl_sag", "PatientName": nm1},
        )
        t_imgs = _meta_images(
            _volume(214),
            study=st,
            description="t1_mprage_sag_+C",
            extra_meta={
                "SeriesDescription": "t1_mprage_sag_+C",
                "PatientName": nm2,
                "PatientBirthDate": bd2,
            },
        )
        cf = RecordingConnection(f_imgs)
        glio.process(
            cf,
            {
                "parameters": {
                    "scaninput": "t2f",
                    "sequences": "t1c-t2f",
                    "sendoriginal": False,
                }
            },
            _xml_hdr(patient_bdate=bd1),
        )
        assert cf.closed and _errors(cf) == ""
        ct = RecordingConnection(t_imgs)
        glio.process(
            ct,
            {
                "parameters": {
                    "scaninput": "t1c",
                    "sequences": "t1c-t2f",
                    "sendoriginal": False,
                }
            },
            None,
        )
        assert ct.closed and _errors(ct) == "" and len(ct.batches) == 3
        assert qc_reports[-1]["warnings"] == [], (
            f"unexpected warning for same patient case {idx}: {qc_reports[-1]['warnings']}"
        )

    # 1c. Same patient within one AURORA scan: XmlDate(1980, 1, 2) in XML + "19800102" in image meta -> ACCEPT!
    monkeypatch.setenv("OPENRECON_DESCRIPTOR_SHA256", aurora_sha)
    a_same = _meta_images(
        _volume(215),
        study="1.2.840.bd.a.same",
        description="t1_mprage_sag_+C",
        extra_meta={
            "SeriesDescription": "t1_mprage_sag_+C",
            "PatientBirthDate": "19800102",
            "PatientName": "Doe^Jane^^^",
        },
    )
    ca_ok = RecordingConnection(a_same)
    aurora.process(
        ca_ok,
        {"parameters": {"sendoriginal": False}},
        _xml_hdr(patient_bdate=XmlDate(1980, 1, 2), patient_name="Doe^Jane"),
    )
    assert ca_ok.closed and _errors(ca_ok) == "" and qc_reports[-1]["warnings"] == []

    # 2. ContrastBolusAgent "0.0", "0 ml", "No Contrast", "without contrast", "No IV Contrast" on neutral MPRAGE_1mm
    #    must NEVER silently accept as positive contrast in either app!
    for bad_agent in (
        "0.0",
        "0 ml",
        "0,0 ml",
        "No Contrast",
        "without contrast",
        "No IV Contrast",
    ):
        imgs = _meta_images(
            _volume(216),
            description="MPRAGE_1mm",
            extra_meta={
                "SeriesDescription": "MPRAGE_1mm",
                "ContrastBolusAgent": bad_agent,
            },
        )
        for app_name, fn in (
            ("aurora", lambda: aurora.validate_t1c_metadata(imgs, None)[1]),
            ("gliomoda", lambda: glio.validate_role_metadata("t1c", imgs, None)),
        ):
            try:
                w = fn()
                assert len(w) > 0, (
                    f"{app_name} accepted ContrastBolusAgent={bad_agent!r} silently as T1c!"
                )
            except ValueError:
                pass  # refusal is also strictly safe (never positive!)


def test_per_image_empty_xml_meta_mixed_with_literal_none_slice(
    tmp_path: Path, monkeypatch
):
    """Astra item 4 (R5): 4 slices with empty XML <value /> + 1 slice with literal 'None'
    must keep each slice's own metadata (slices 0-3 stay empty <value />, slice 4 stays 'None')."""
    pytest.importorskip("PIL")
    ismrmrd = pytest.importorskip("ismrmrd")

    def make_5slice_real_images(study_uid: str) -> list[Any]:
        vol = np.full((6, 6, 5), 220, dtype=np.uint16)
        out = []
        for s in range(5):
            arr = vol[:, :, s].T.reshape(1, 1, 6, 6)
            im = ismrmrd.Image.from_array(arr, transpose=False)
            head = im.getHead()
            head.field_of_view[:] = (6.0, 6.0, 1.0)
            head.position[:] = (0.0, 0.0, float(s))
            head.read_dir[:] = (1.0, 0.0, 0.0)
            head.phase_dir[:] = (0.0, 1.0, 0.0)
            head.slice_dir[:] = (0.0, 0.0, 1.0)
            head.image_type = ismrmrd.IMTYPE_MAGNITUDE
            head.image_series_index = 2
            head.image_index = s + 1
            head.slice = s
            im.setHead(head)
            m = ismrmrd.Meta()
            m["StudyInstanceUID"] = study_uid
            m["SeriesDescription"] = "MPRAGE_1mm"
            m["SeriesInstanceUID"] = f"{study_uid}.2.1"
            m["ImageType"] = "ORIGINAL\\PRIMARY\\M\\ND"
            if s < 4:
                m["PatientID"] = ""
                m["PatientName"] = ""
                m["ProtocolName"] = ""
                m["ContrastBolusAgent"] = ""
                m["ListMeta"] = ["A", ""]
            else:
                m["PatientID"] = "None"
                m["PatientName"] = "None"
                m["ProtocolName"] = "None"
                m["ContrastBolusAgent"] = "None"
                m["ListMeta"] = ["A", "None"]
            im.attribute_string = m.serialize()
            out.append(im)
        return out

    for recipe_name, module_name, desc_fn, params in (
        ("aurora", "aurora", _aurora_contract_descriptor, {"sendoriginal": True}),
        (
            "gliomoda-webapp",
            "gliomodawebapp",
            _gliomoda_contract_descriptor,
            {"scaninput": "t1c", "sequences": "t1c", "sendoriginal": True},
        ),
    ):
        sub = tmp_path / recipe_name
        sub.mkdir()
        handler, _ = _setup_recipe_env(
            recipe_name, module_name, desc_fn(), sub, monkeypatch
        )
        monkeypatch.setattr(webapp, "ismrmrd", ismrmrd)
        imgs = make_5slice_real_images(f"1.2.840.r5.{recipe_name}")
        conn = RecordingConnection(imgs)
        handler.process(conn, {"parameters": params}, None)
        assert conn.closed and _errors(conn) == "" and len(conn.batches) >= 1
        orig_batch = conn.batches[0]
        assert len(orig_batch) == 5
        for s in range(4):
            attr = orig_batch[s].attribute_string
            for tag in (
                "PatientID",
                "PatientName",
                "ProtocolName",
                "ContrastBolusAgent",
            ):
                assert f"<name>{tag}</name><value>None</value>" not in attr, (
                    f"{recipe_name} slice {s} {tag} became 'None': {attr}"
                )
            assert (
                "<name>ListMeta</name><value>A</value><value>None</value>" not in attr
            ), f"{recipe_name} slice {s} ListMeta became 'None': {attr}"
        attr4 = orig_batch[4].attribute_string
        for tag in ("PatientID", "PatientName", "ProtocolName", "ContrastBolusAgent"):
            assert f"<name>{tag}</name><value>None</value>" in attr4, (
                f"{recipe_name} slice 4 literal 'None' lost on {tag}: {attr4}"
            )
        assert "<name>ListMeta</name><value>A</value><value>None</value>" in attr4, (
            f"{recipe_name} slice 4 ListMeta literal 'None' lost: {attr4}"
        )


def test_f1_f2_f3_f4_f5_astra_r3_regressions(tmp_path: Path, monkeypatch):
    """Direct TDD regression tests for Astra r3 findings F1, F2, F3, F4, and F5."""
    pytest.importorskip("PIL")
    a_dir, g_dir = tmp_path / "aurora", tmp_path / "gliomoda"
    a_dir.mkdir()
    g_dir.mkdir()
    aurora, _ = _setup_recipe_env(
        "aurora", "aurora", _aurora_contract_descriptor(), a_dir, monkeypatch
    )
    aurora_sha = os.environ["OPENRECON_DESCRIPTOR_SHA256"]
    glio, _ = _setup_recipe_env(
        "gliomoda-webapp",
        "gliomodawebapp",
        _gliomoda_contract_descriptor(),
        g_dir,
        monkeypatch,
    )
    glio_sha = os.environ["OPENRECON_DESCRIPTOR_SHA256"]
    qc_reports = _capture_qc_reports(monkeypatch)

    # F1: Agent is positive ONLY for known contrast substances/products/words (neither negated nor zero).
    # Neutral agents ('N/A', unknown text) warn on neutral T1c and accept on native T1n.
    for neutral_agent in ("N/A", "n/a", "unknown", "keine Angabe"):
        imgs_t1 = _meta_images(
            _volume(200),
            study="1.2.840.f1.neut",
            description="t1_mprage_sag_p2_iso",
            extra_meta={
                "SeriesDescription": "t1_mprage_sag_p2_iso",
                "ContrastBolusAgent": neutral_agent,
            },
        )
        assert len(aurora.validate_t1c_metadata(imgs_t1, None)[1]) > 0
        assert len(glio.validate_role_metadata("t1c", imgs_t1, None)) > 0

        imgs_nat = _meta_images(
            _volume(200),
            study="1.2.840.f1.nat",
            description="t1_mprage_sag_nativ",
            extra_meta={
                "SeriesDescription": "t1_mprage_sag_nativ",
                "ContrastBolusAgent": neutral_agent,
            },
        )
        assert glio.validate_role_metadata("t1n", imgs_nat, None) == []

    # Negative / zero agents ('Not administered', 'None given', 'No injection', 'Dotarem 0 ml', '0.0', '0 ml') refuse T1c.
    for neg_agent in (
        "Not administered",
        "None given",
        "No injection",
        "Dotarem 0 ml",
        "Gadovist 0.0ml",
        "0.0",
        "0 ml",
    ):
        imgs_neg = _meta_images(
            _volume(201),
            study="1.2.840.f1.neg",
            description="t1_mprage_sag_p2_iso",
            extra_meta={
                "SeriesDescription": "t1_mprage_sag_p2_iso",
                "ContrastBolusAgent": neg_agent,
            },
        )
        with pytest.raises(ValueError):
            aurora.validate_t1c_metadata(imgs_neg, None)
        with pytest.raises(ValueError):
            glio.validate_role_metadata("t1c", imgs_neg, None)

    # F2: T1_MPRAGE_sag_KM + ProtocolName='t1_mprage_sag_nativ' and single-slice Gd among nativ MUST REFUSE as t1n.
    imgs_f2a = _meta_images(
        _volume(202),
        study="1.2.840.f2a",
        description="T1_MPRAGE_sag_KM",
        extra_meta={
            "SeriesDescription": "T1_MPRAGE_sag_KM",
            "ProtocolName": "t1_mprage_sag_nativ",
        },
    )
    with pytest.raises(ValueError):
        glio.validate_role_metadata("t1n", imgs_f2a, None)
    with pytest.raises(ValueError):
        aurora.validate_t1c_metadata(imgs_f2a, None)

    imgs_f2b = _meta_images(
        np.full((4, 4, 5), 202, dtype=np.uint16),
        study="1.2.840.f2b",
        description="t1_mprage_sag_nativ",
        extra_meta={"SeriesDescription": "t1_mprage_sag_nativ"},
    )
    _with_slice_overrides(imgs_f2b, {1: {"SeriesDescription": "T1_MPRAGE_sag_Gd"}})
    with pytest.raises(ValueError):
        glio.validate_role_metadata("t1n", imgs_f2b, None)
    with pytest.raises(ValueError):
        aurora.validate_t1c_metadata(imgs_f2b, None)

    # F4: pre_Gadovist / ohne_Gadovist / pre_Dotarem accepted silently as t1n, refused as t1c.
    for neg_brand in (
        "T1_mprage_sag_pre_Gadovist",
        "T1_mprage_sag_ohne_Gadovist",
        "T1_mprage_sag_vor_Dotarem",
        "T1_mprage_sag_w/o_Clariscan",
    ):
        imgs_f4 = _meta_images(
            _volume(203),
            study="1.2.840.f4",
            description=neg_brand,
            extra_meta={"SeriesDescription": neg_brand},
        )
        assert glio.validate_role_metadata("t1n", imgs_f4, None) == []
        with pytest.raises(ValueError):
            glio.validate_role_metadata("t1c", imgs_f4, None)
        with pytest.raises(ValueError):
            aurora.validate_t1c_metadata(imgs_f4, None)

    # F3: T1c A (t1c-t2f) -> T1c B (t1c-only) removes older stored T1c A of the SAME study
    # without affecting a second study; subsequent FLAIR waits instead of using stale A.
    monkeypatch.setenv("OPENRECON_DESCRIPTOR_SHA256", glio_sha)
    st1, st2 = "1.2.840.f3.study1", "1.2.840.f3.study2"
    # Study 1 stores T1c A (mean 100) and Study 2 stores T1c S2 (mean 500)
    c_s1_a = RecordingConnection(
        _meta_images(
            _volume(100),
            study=st1,
            description="T1_MPRAGE_sag_+C",
            extra_meta={
                "SeriesDescription": "T1_MPRAGE_sag_+C",
                "SeriesNumber": "2",
                "PatientID": "P-S1",
            },
        )
    )
    glio.process(
        c_s1_a,
        {
            "parameters": {
                "scaninput": "t1c",
                "sequences": "t1c-t2f",
                "sendoriginal": False,
            }
        },
        None,
    )
    assert c_s1_a.closed and _errors(c_s1_a) == "" and len(c_s1_a.batches) == 1

    c_s2_a = RecordingConnection(
        _meta_images(
            _volume(500),
            study=st2,
            description="T1_MPRAGE_sag_+C",
            extra_meta={
                "SeriesDescription": "T1_MPRAGE_sag_+C",
                "SeriesNumber": "2",
                "PatientID": "P-S2",
            },
        )
    )
    glio.process(
        c_s2_a,
        {
            "parameters": {
                "scaninput": "t1c",
                "sequences": "t1c-t2f",
                "sendoriginal": False,
            }
        },
        None,
    )
    assert c_s2_a.closed and _errors(c_s2_a) == "" and len(c_s2_a.batches) == 1

    # Study 1 runs repeat T1c B in T1c-only mode -> succeeds and clears stale T1c A from Study 1 only!
    c_s1_b = RecordingConnection(
        _meta_images(
            _volume(200),
            study=st1,
            description="T1_MPRAGE_tra_+C",
            extra_meta={
                "SeriesDescription": "T1_MPRAGE_tra_+C",
                "SeriesNumber": "3",
                "PatientID": "P-S1",
            },
        )
    )
    glio.process(
        c_s1_b,
        {"parameters": {"scaninput": "t1c", "sequences": "t1c", "sendoriginal": False}},
        None,
    )
    assert c_s1_b.closed and _errors(c_s1_b) == "" and len(c_s1_b.batches) == 3

    # Study 1 FLAIR arrives with t1c-t2f -> MUST WAIT (stale T1c A was removed!)
    c_s1_fl = RecordingConnection(
        _meta_images(
            _volume(300),
            study=st1,
            description="t2_flair_tra",
            extra_meta={
                "SeriesDescription": "t2_flair_tra",
                "SeriesNumber": "4",
                "PatientID": "P-S1",
            },
        )
    )
    before_qc = len(qc_reports)
    glio.process(
        c_s1_fl,
        {
            "parameters": {
                "scaninput": "t2f",
                "sequences": "t1c-t2f",
                "sendoriginal": False,
            }
        },
        None,
    )
    assert c_s1_fl.closed and _errors(c_s1_fl) == "" and len(qc_reports) == before_qc
    assert len(c_s1_fl.batches) == 1

    # Study 1 fresh T1c C arrives with t1c-t2f -> runs with C (series #5) + FLAIR (#4), NOT stale #2!
    c_s1_c = RecordingConnection(
        _meta_images(
            _volume(400),
            study=st1,
            description="T1_MPRAGE_cor_+C",
            extra_meta={
                "SeriesDescription": "T1_MPRAGE_cor_+C",
                "SeriesNumber": "5",
                "PatientID": "P-S1",
            },
        )
    )
    glio.process(
        c_s1_c,
        {
            "parameters": {
                "scaninput": "t1c",
                "sequences": "t1c-t2f",
                "sendoriginal": False,
            }
        },
        None,
    )
    assert c_s1_c.closed and _errors(c_s1_c) == "" and len(c_s1_c.batches) == 3
    used_nums = {
        row["role"]: row["series_number"] for row in qc_reports[-1]["scans_used"]
    }
    assert used_nums == {"t1c": "5", "t2f": "4"}

    # Study 2 FLAIR arrives -> Study 2's stored T1c S2 was NOT affected and completes immediately!
    c_s2_fl = RecordingConnection(
        _meta_images(
            _volume(600),
            study=st2,
            description="t2_flair_tra",
            extra_meta={
                "SeriesDescription": "t2_flair_tra",
                "SeriesNumber": "3",
                "PatientID": "P-S2",
            },
        )
    )
    glio.process(
        c_s2_fl,
        {
            "parameters": {
                "scaninput": "t2f",
                "sequences": "t1c-t2f",
                "sendoriginal": False,
            }
        },
        None,
    )
    assert c_s2_fl.closed and _errors(c_s2_fl) == "" and len(c_s2_fl.batches) == 3

    # F5: PatientID exact after trimming outer spaces (case and inner spaces matter); names remain tolerant.
    for pid1, pid2, should_match in (
        ("C732", "c732", False),
        ("AX  1", "AX 1", False),
        ("  P01  ", "P01", True),
    ):
        st_p = f"1.2.840.f5.{abs(hash((pid1, pid2))) % 10**9}"
        cf = RecordingConnection(
            _meta_images(
                _volume(210),
                study=st_p,
                description="t2_flair_tra",
                extra_meta={"SeriesDescription": "t2_flair_tra", "PatientID": pid1},
            )
        )
        glio.process(
            cf,
            {
                "parameters": {
                    "scaninput": "t2f",
                    "sequences": "t1c-t2f",
                    "sendoriginal": False,
                }
            },
            None,
        )
        ct = RecordingConnection(
            _meta_images(
                _volume(211),
                study=st_p,
                description="t1_mprage_sag_+C",
                extra_meta={"SeriesDescription": "t1_mprage_sag_+C", "PatientID": pid2},
            )
        )
        glio.process(
            ct,
            {
                "parameters": {
                    "scaninput": "t1c",
                    "sequences": "t1c-t2f",
                    "sendoriginal": False,
                }
            },
            None,
        )
        if should_match:
            assert ct.closed and _errors(ct) == "" and qc_reports[-1]["warnings"] == []
        else:
            assert ct.closed and "Patient details differ across roles" in _errors(ct)

    # Also verify PatientID case/inner-space mismatch within a single AURORA scan refuses.
    monkeypatch.setenv("OPENRECON_DESCRIPTOR_SHA256", aurora_sha)
    a_pid = _meta_images(
        _volume(212),
        study="1.2.840.f5.aurora",
        description="t1_mprage_sag_+C",
        extra_meta={"SeriesDescription": "t1_mprage_sag_+C", "PatientID": "C732"},
    )
    ca_pid = RecordingConnection(a_pid)
    aurora.process(
        ca_pid, {"parameters": {"sendoriginal": False}}, _xml_hdr(patient_id="c732")
    )
    assert ca_pid.closed and "Patient details differ within this scan" in _errors(
        ca_pid
    )


def test_generated_t1_contrast_agent_conflict_matrix_both_apps(
    tmp_path: Path, monkeypatch
):
    """Generated combination matrix where expected accept/warn/refuse is derived solely from
    the test case definition (never from calling the code's own patterns)."""
    pytest.importorskip("PIL")
    a_dir, g_dir = tmp_path / "aurora", tmp_path / "gliomoda"
    a_dir.mkdir()
    g_dir.mkdir()
    aurora, _ = _setup_recipe_env(
        "aurora", "aurora", _aurora_contract_descriptor(), a_dir, monkeypatch
    )
    glio, _ = _setup_recipe_env(
        "gliomoda-webapp",
        "gliomodawebapp",
        _gliomoda_contract_descriptor(),
        g_dir,
        monkeypatch,
    )

    t1_bases = ("t1_mprage_sag", "t1_vibe_tra_fs", "t1_space_sag_iso")
    # (label_kind, suffix_en_de)
    wordings = (
        ("native", "nativ"),
        ("native", "ohne_KM"),
        ("native", "pre_Gadovist"),
        ("native", "no_contrast"),
        ("contrast", "+C"),
        ("contrast", "KM"),
        ("contrast", "post"),
        ("contrast", "Gadovist"),
        ("neutral", ""),
        ("neutral", "p2_iso"),
    )
    # (agent_kind, agent_val)
    agents = (
        ("positive", "Dotarem"),
        ("positive", "Gadobutrol"),
        ("neutral", "N/A"),
        ("neutral", "keine Angabe"),
        ("negative", "Not administered"),
        ("negative", "No IV Contrast"),
        ("zero", "Dotarem 0 ml"),
        ("zero", "0.0"),
        ("absent", None),
    )

    def expected_from_definition(role: str, wording_kind: str, agent_kind: str) -> str:
        has_c = (wording_kind == "contrast") or (agent_kind == "positive")
        has_n = (wording_kind == "native") or (agent_kind in ("negative", "zero"))
        if has_c and has_n:
            return "refuse"
        if role == "t1c":
            if has_n:
                return "refuse"
            return "accept" if has_c else "warn"
        # role == "t1n"
        if has_c:
            return "refuse"
        return "accept" if has_n else "warn"

    def run_validate(role: str, imgs: list[Any], xml: Any = None) -> tuple[str, str]:
        try:
            gw = glio.validate_role_metadata(role, imgs, xml)
            g_res = "warn" if gw else "accept"
        except ValueError:
            g_res = "refuse"
        if role != "t1c":
            return g_res, g_res
        try:
            _, aw = aurora.validate_t1c_metadata(imgs, xml)
            a_res = "warn" if aw else "accept"
        except ValueError:
            a_res = "refuse"
        return a_res, g_res

    for base in t1_bases:
        for w_kind, suffix in wordings:
            desc = f"{base}_{suffix}" if suffix else base
            for a_kind, a_val in agents:
                extra: dict[str, Any] = {"SeriesDescription": desc}
                if a_val is not None:
                    extra["ContrastBolusAgent"] = a_val
                imgs = _meta_images(_volume(220), description=desc, extra_meta=extra)
                for role in ("t1c", "t1n"):
                    exp = expected_from_definition(role, w_kind, a_kind)
                    a_got, g_got = run_validate(role, imgs)
                    assert a_got == exp and g_got == exp, (
                        f"role={role} desc={desc!r} agent={a_val!r} ({w_kind}/{a_kind}): "
                        f"expected={exp!r}, aurora={a_got!r}, glio={g_got!r}"
                    )

    # Conflict placement across description, protocol, agent, and single slice (first, middle, last) -> ALWAYS REFUSE.
    for role in ("t1c", "t1n"):
        for base_desc, conflict_field, conflict_val in (
            ("t1_mprage_sag_nativ", "SeriesDescription", "t1_mprage_sag_KM"),
            ("t1_mprage_sag_nativ", "ProtocolName", "t1_mprage_sag_post"),
            ("t1_mprage_sag_nativ", "ContrastBolusAgent", "Gadovist"),
            ("t1_mprage_sag_+C", "SeriesDescription", "t1_mprage_sag_ohne_Gadovist"),
            ("t1_mprage_sag_+C", "ProtocolName", "t1_mprage_sag_nativ"),
            ("t1_mprage_sag_+C", "ContrastBolusAgent", "Dotarem 0 ml"),
        ):
            for slice_idx in (0, 2, 4):
                imgs = _meta_images(
                    np.full((4, 4, 5), 221, dtype=np.uint16),
                    description=base_desc,
                    extra_meta={"SeriesDescription": base_desc},
                )
                _with_slice_overrides(imgs, {slice_idx: {conflict_field: conflict_val}})
                a_got, g_got = run_validate(role, imgs)
                assert a_got == "refuse" and g_got == "refuse", (
                    f"conflict not refused: role={role} base={base_desc!r} "
                    f"slice={slice_idx} {conflict_field}={conflict_val!r}: aurora={a_got}, glio={g_got}"
                )


def test_c1_c2_c3_and_f3_astra_r4_regressions(tmp_path: Path, monkeypatch):
    """TDD regression tests for Astra r4 findings (C1-C3 contrast rules and F3 store details)."""
    pytest.importorskip("PIL")
    a_dir, g_dir = tmp_path / "aurora", tmp_path / "gliomoda"
    a_dir.mkdir()
    g_dir.mkdir()
    aurora, _ = _setup_recipe_env(
        "aurora", "aurora", _aurora_contract_descriptor(), a_dir, monkeypatch
    )
    aurora_sha = os.environ["OPENRECON_DESCRIPTOR_SHA256"]
    glio, _ = _setup_recipe_env(
        "gliomoda-webapp",
        "gliomodawebapp",
        _gliomoda_contract_descriptor(),
        g_dir,
        monkeypatch,
    )
    glio_sha = os.environ["OPENRECON_DESCRIPTOR_SHA256"]
    qc_reports = _capture_qc_reports(monkeypatch)

    # 1. Astra r4 case 1: ambiguous/negated agent phrases NEVER silently accept as t1c;
    #    warnings must NOT quote free text (SeriesDescription or ContrastBolusAgent).
    for idx, bad_agent in enumerate(
        (
            "Gadovist: 0 ml",
            "Gadovist nicht verabreicht",
            "Gadovist i.v. 0 ml",
            "Gadovist 1.0 mmol/ml 0 ml",
            "KM: nein",
            "Contrast: None",
            "Kontrastmittelallergie",
            "GadovistPlus",
            "Gadovist (nicht gegeben)",
        )
    ):
        desc = "t1_mprage_sag_p2_iso"
        imgs = _meta_images(
            _volume(200),
            study=f"1.2.840.r4.agent.{idx}",
            description=desc,
            extra_meta={
                "SeriesDescription": desc,
                "ContrastBolusAgent": bad_agent,
                "PatientID": "P01",
            },
        )
        for app_name, sha, fn in (
            (
                "aurora",
                aurora_sha,
                lambda c: aurora.process(
                    c, {"parameters": {"sendoriginal": False}}, None
                ),
            ),
            (
                "gliomoda",
                glio_sha,
                lambda c: glio.process(
                    c,
                    {
                        "parameters": {
                            "scaninput": "t1c",
                            "sequences": "t1c",
                            "sendoriginal": False,
                        }
                    },
                    None,
                ),
            ),
        ):
            monkeypatch.setenv("OPENRECON_DESCRIPTOR_SHA256", sha)
            before = len(qc_reports)
            conn = RecordingConnection(imgs)
            fn(conn)
            err = _errors(conn)
            if not err:
                assert len(qc_reports) > before
                warns = qc_reports[-1]["warnings"]
                assert warns, (
                    f"{app_name} silently accepted t1c with ContrastBolusAgent={bad_agent!r}"
                )
                for w in warns:
                    assert bad_agent not in w and desc not in w, (
                        f"C3 warning must not quote free text: {w!r}"
                    )
                    assert "could not confirm" in w.lower() and "check" in w.lower(), w

    # 2. Astra r4 case 2: hyphenated contrast names + native protocol, and native name + Gd-DTPA -> MUST REFUSE.
    monkeypatch.setenv("OPENRECON_DESCRIPTOR_SHA256", glio_sha)
    for idx, (desc, proto, agent) in enumerate(
        (
            ("T1-KM", "t1_mprage_sag_nativ", ""),
            ("T1-Gd", "t1_mprage_sag_nativ", ""),
            ("T1-CE", "t1_mprage_sag_nativ", ""),
            ("t1_mprage_sag-KM", "t1_mprage_sag_nativ", ""),
            ("T1_MPRAGE_KM-tra", "t1_mprage_sag_nativ", ""),
            ("T1_KM-tra", "t1_mprage_sag_nativ", ""),
            ("T1-MPRAGE-CE", "t1_mprage_sag_nativ", ""),
            ("T1_MPRAGE_Gd-3D", "t1_mprage_sag_nativ", ""),
            ("T1_mprage_sag_post-contrast", "t1_mprage_sag_nativ", ""),
            ("T1_sag_nativ", "", "Gd-DTPA"),
        )
    ):
        extra = {"SeriesDescription": desc, "PatientID": "P01"}
        if proto:
            extra["ProtocolName"] = proto
        if agent:
            extra["ContrastBolusAgent"] = agent
        imgs = _meta_images(
            _volume(201),
            study=f"1.2.840.r4.hyp.{idx}",
            description=desc,
            extra_meta=extra,
        )
        cg = RecordingConnection(imgs)
        glio.process(
            cg,
            {
                "parameters": {
                    "scaninput": "t1n",
                    "sequences": "t1c-t1n",
                    "sendoriginal": False,
                }
            },
            None,
        )
        assert cg.closed and _errors(cg) != "", (
            f"gliomoda failed to refuse t1n for ({desc!r}, proto={proto!r}, agent={agent!r})"
        )

    # 3. Astra r4 case 3 (C1 & operation words): NO false refusals for post_op / T2w / FLAIR.
    for idx, (role, desc, proto, agent, expect_silent) in enumerate(
        (
            ("t1n", "T1_mprage_sag_nativ", "Brain_post_op", "", True),
            ("t2f", "t2_space_dark-fluid_sag", "Brain_post_op", "No Contrast", True),
            ("t2w", "t2_tse_tra", "Kopf_post_OP", "kein KM", True),
            ("t1n", "T1_mprage_sag_pre", "", "Gadovist (not administered)", False),
        )
    ):
        st = f"1.2.840.r4.nofalseref.{idx}"
        seq = f"t1c-{role}"
        c_t1c = RecordingConnection(
            _meta_images(
                _volume(202),
                study=st,
                description="t1_mprage_sag_p2_iso_+C",
                extra_meta={
                    "SeriesDescription": "t1_mprage_sag_p2_iso_+C",
                    "PatientID": "P01",
                },
            )
        )
        glio.process(
            c_t1c,
            {
                "parameters": {
                    "scaninput": "t1c",
                    "sequences": seq,
                    "sendoriginal": False,
                }
            },
            None,
        )
        assert c_t1c.closed and _errors(c_t1c) == ""
        extra = {"SeriesDescription": desc, "PatientID": "P01"}
        if proto:
            extra["ProtocolName"] = proto
        if agent:
            extra["ContrastBolusAgent"] = agent
        c_role = RecordingConnection(
            _meta_images(_volume(203), study=st, description=desc, extra_meta=extra)
        )
        glio.process(
            c_role,
            {
                "parameters": {
                    "scaninput": role,
                    "sequences": seq,
                    "sendoriginal": False,
                }
            },
            None,
        )
        assert c_role.closed and _errors(c_role) == "", (
            f"false refusal for {role} ({desc!r}, {proto!r}, {agent!r}): {_errors(c_role)}"
        )
        if expect_silent:
            assert qc_reports[-1]["warnings"] == [], (
                f"unexpected warning for {role} ({desc!r}, {proto!r}, {agent!r}): {qc_reports[-1]['warnings']}"
            )
        else:
            assert qc_reports[-1]["warnings"], (
                f"expected warning for {role} ({desc!r}, {agent!r})"
            )

    # 4. T1_pre_post_KM_sub refused; subtraction names warn.
    imgs_pp = _meta_images(
        _volume(204),
        description="T1_pre_post_KM_sub",
        extra_meta={"SeriesDescription": "T1_pre_post_KM_sub"},
    )
    with pytest.raises(ValueError):
        aurora.validate_t1c_metadata(imgs_pp, None)
    with pytest.raises(ValueError):
        glio.validate_role_metadata("t1c", imgs_pp, None)
    with pytest.raises(ValueError):
        glio.validate_role_metadata("t1n", imgs_pp, None)
    for sub_name in (
        "T1_MPRAGE_post_subtraction",
        "t1_mprage_sag_subtraction_post_KM",
        "t1_mprage_sag_KM_sub",
        "t1_mprage_sag_T1_KM_Subtraktion",
    ):
        imgs_sub = _meta_images(
            _volume(204),
            description=sub_name,
            extra_meta={"SeriesDescription": sub_name},
        )
        assert aurora.validate_t1c_metadata(imgs_sub, None)[1]
        assert glio.validate_role_metadata("t1c", imgs_sub, None)
        assert glio.validate_role_metadata("t1n", imgs_sub, None)

    # 5. F3 details:
    # 5a. Different PatientID on t1c-only run MUST KEEP the stored older T1c.
    st_diff = "1.2.840.r4.f3.diffpid"
    c1 = RecordingConnection(
        _meta_images(
            _volume(110),
            study=st_diff,
            description="t1_mprage_sag_+C",
            extra_meta={
                "SeriesDescription": "t1_mprage_sag_+C",
                "SeriesNumber": "10",
                "PatientID": "P01",
            },
        )
    )
    glio.process(
        c1,
        {
            "parameters": {
                "scaninput": "t1c",
                "sequences": "t1c-t2f",
                "sendoriginal": False,
            }
        },
        None,
    )
    assert c1.closed and _errors(c1) == ""
    c2 = RecordingConnection(
        _meta_images(
            _volume(120),
            study=st_diff,
            description="t1_mprage_tra_post",
            extra_meta={
                "SeriesDescription": "t1_mprage_tra_post",
                "SeriesNumber": "12",
                "PatientID": "P02",
            },
        )
    )
    glio.process(
        c2,
        {"parameters": {"scaninput": "t1c", "sequences": "t1c", "sendoriginal": False}},
        None,
    )
    assert c2.closed and _errors(c2) == ""
    # P01's stored T1c must still be present so P01's FLAIR completes using series #10!
    c3 = RecordingConnection(
        _meta_images(
            _volume(130),
            study=st_diff,
            description="t2_flair_tra",
            extra_meta={
                "SeriesDescription": "t2_flair_tra",
                "SeriesNumber": "13",
                "PatientID": "P01",
            },
        )
    )
    glio.process(
        c3,
        {
            "parameters": {
                "scaninput": "t2f",
                "sequences": "t1c-t2f",
                "sendoriginal": False,
            }
        },
        None,
    )
    assert c3.closed and _errors(c3) == "" and len(c3.batches) == 3
    assert {r["role"]: r["series_number"] for r in qc_reports[-1]["scans_used"]} == {
        "t1c": "10",
        "t2f": "13",
    }

    # 5b. Matching patient on a FAILING t1c-only run still logs that the stored T1c was removed.
    st_fail = "1.2.840.r4.f3.fail"
    cf1 = RecordingConnection(
        _meta_images(
            _volume(111),
            study=st_fail,
            description="t1_mprage_sag_+C",
            extra_meta={
                "SeriesDescription": "t1_mprage_sag_+C",
                "SeriesNumber": "10",
                "PatientID": "P01",
            },
        )
    )
    glio.process(
        cf1,
        {
            "parameters": {
                "scaninput": "t1c",
                "sequences": "t1c-t2f",
                "sendoriginal": False,
            }
        },
        None,
    )
    assert cf1.closed and _errors(cf1) == ""
    monkeypatch.setenv("FAKE_CLI_FAIL_MSG", "deliberate")
    cf2 = RecordingConnection(
        _meta_images(
            _volume(121),
            study=st_fail,
            description="t1_mprage_tra_post",
            extra_meta={
                "SeriesDescription": "t1_mprage_tra_post",
                "SeriesNumber": "12",
                "PatientID": "P01",
            },
        )
    )
    glio.process(
        cf2,
        {"parameters": {"scaninput": "t1c", "sequences": "t1c", "sendoriginal": False}},
        None,
    )
    monkeypatch.delenv("FAKE_CLI_FAIL_MSG", raising=False)
    assert cf2.closed and "deliberate" in _errors(cf2)
    info_logs = "\n".join(msg for lvl, msg in cf2.logs if lvl != "ERROR")
    assert "removed" in info_logs.lower() and "t1c" in info_logs.lower(), (
        f"Expected removal notice in log on failed t1c-only run, got logs={cf2.logs!r}"
    )

    # 5c. Disappearing .scan file between _entries() listing and open() counts as removed (WAIT, not FileNotFoundError).
    st_race = "1.2.840.r4.f3.race"
    cr1 = RecordingConnection(
        _meta_images(
            _volume(112),
            study=st_race,
            description="t1_mprage_sag_+C",
            extra_meta={
                "SeriesDescription": "t1_mprage_sag_+C",
                "SeriesNumber": "10",
                "PatientID": "P01",
            },
        )
    )
    glio.process(
        cr1,
        {
            "parameters": {
                "scaninput": "t1c",
                "sequences": "t1c-t2f",
                "sendoriginal": False,
            }
        },
        None,
    )
    assert cr1.closed and _errors(cr1) == ""
    store_cls = webapp.multi_input._StudyStore
    real_entries = store_cls._entries
    triggered = {"done": False}

    def racy_entries(self):
        rows = real_entries(self)
        if not triggered["done"] and (self.study_dir / "t2f.scan").exists():
            triggered["done"] = True
            (self.study_dir / "t1c.scan").unlink(missing_ok=True)
        return rows

    monkeypatch.setattr(store_cls, "_entries", racy_entries)
    cr2 = RecordingConnection(
        _meta_images(
            _volume(113),
            study=st_race,
            description="t2_flair_tra",
            extra_meta={
                "SeriesDescription": "t2_flair_tra",
                "SeriesNumber": "11",
                "PatientID": "P01",
            },
        )
    )
    glio.process(
        cr2,
        {
            "parameters": {
                "scaninput": "t2f",
                "sequences": "t1c-t2f",
                "sendoriginal": False,
            }
        },
        None,
    )
    assert triggered["done"]
    assert cr2.closed and _errors(cr2) == "" and len(cr2.batches) == 1


def test_generated_matrix_real_process_and_random_stem_fuzz(
    tmp_path: Path, monkeypatch
):
    """Run >=60 representative matrix combinations (including all conflict positions) through real process(),
    and fuzz random combinations of contrast stems + separators + DE/EN filler words + doses to prove
    no text with a contrast stem can ever give a silent result unless it matches a strict rule."""
    import random

    pytest.importorskip("PIL")
    a_dir, g_dir = tmp_path / "aurora", tmp_path / "gliomoda"
    a_dir.mkdir()
    g_dir.mkdir()
    aurora, _ = _setup_recipe_env(
        "aurora", "aurora", _aurora_contract_descriptor(), a_dir, monkeypatch
    )
    aurora_sha = os.environ["OPENRECON_DESCRIPTOR_SHA256"]
    glio, _ = _setup_recipe_env(
        "gliomoda-webapp",
        "gliomodawebapp",
        _gliomoda_contract_descriptor(),
        g_dir,
        monkeypatch,
    )
    glio_sha = os.environ["OPENRECON_DESCRIPTOR_SHA256"]
    qc_reports = _capture_qc_reports(monkeypatch)

    # Part A: >=60 combinations through real aurora.process() and gliomodawebapp.process()
    wordings = (
        ("native", "nativ"),
        ("native", "ohne_KM"),
        ("native", "pre_Gadovist"),
        ("contrast", "+C"),
        ("contrast", "KM"),
        ("contrast", "post"),
        ("neutral", ""),
    )
    agents = (
        ("positive", "Gadovist 7.5 ml"),
        ("positive", "Gd-DTPA"),
        ("neutral", "N/A"),
        ("negative", "Not administered"),
        ("zero", "Dotarem 0 ml"),
        ("unclear", "Gadovist: 0 ml"),
        ("absent", None),
    )

    def exp_result(role: str, wk: str, ak: str) -> str:
        has_c = wk == "contrast" or ak == "positive"
        has_n = wk == "native" or ak in ("negative", "zero")
        has_u = ak == "unclear"
        if has_c and has_n:
            return "refuse"
        if role == "t1c":
            if has_n:
                return "refuse"
            return "accept" if (has_c and not has_u) else "warn"
        if has_c:
            return "refuse"
        return "accept" if (has_n and not has_u) else "warn"

    def run_proc(role: str, imgs: list[Any], idx: int) -> tuple[str, str]:
        monkeypatch.setenv("OPENRECON_DESCRIPTOR_SHA256", glio_sha)
        before_g = len(qc_reports)
        cg = RecordingConnection(imgs)
        seq = "t1c" if role == "t1c" else "t1c-t1n"
        glio.process(
            cg,
            {
                "parameters": {
                    "scaninput": role,
                    "sequences": seq,
                    "sendoriginal": False,
                }
            },
            None,
        )
        if _errors(cg):
            g_res = "refuse"
        elif role == "t1c":
            assert len(qc_reports) > before_g
            g_res = "warn" if qc_reports[-1]["warnings"] else "accept"
        else:
            # Complete the t1c-t1n study with a clean T1c to observe real assemble warnings/accept
            t1c_imgs = _meta_images(
                _volume(209),
                study=f"1.2.840.procmat.{role}.{idx}",
                description="t1_mprage_sag_+C",
                extra_meta={
                    "SeriesDescription": "t1_mprage_sag_+C",
                    "PatientID": "P-MAT",
                },
            )
            cg2 = RecordingConnection(t1c_imgs)
            glio.process(
                cg2,
                {
                    "parameters": {
                        "scaninput": "t1c",
                        "sequences": seq,
                        "sendoriginal": False,
                    }
                },
                None,
            )
            assert cg2.closed and _errors(cg2) == "" and len(qc_reports) > before_g
            g_res = "warn" if qc_reports[-1]["warnings"] else "accept"

        if role != "t1c":
            return g_res, g_res
        monkeypatch.setenv("OPENRECON_DESCRIPTOR_SHA256", aurora_sha)
        before_a = len(qc_reports)
        ca = RecordingConnection(imgs)
        aurora.process(ca, {"parameters": {"sendoriginal": False}}, None)
        if _errors(ca):
            a_res = "refuse"
        else:
            assert len(qc_reports) > before_a
            a_res = "warn" if qc_reports[-1]["warnings"] else "accept"
        return a_res, g_res

    executed = 0
    for wk, suf in wordings:
        desc = f"t1_mprage_sag_{suf}" if suf else "t1_mprage_sag"
        for ak, aval in agents:
            for role in ("t1c", "t1n"):
                extra: dict[str, Any] = {
                    "SeriesDescription": desc,
                    "PatientID": "P-MAT",
                }
                if aval is not None:
                    extra["ContrastBolusAgent"] = aval
                imgs = _meta_images(
                    _volume(208),
                    study=f"1.2.840.procmat.{role}.{executed}",
                    description=desc,
                    extra_meta=extra,
                )
                a_got, g_got = run_proc(role, imgs, executed)
                exp = exp_result(role, wk, ak)
                assert a_got == exp and g_got == exp, (
                    f"process matrix #{executed} role={role} desc={desc!r} agent={aval!r}: "
                    f"expected={exp}, aurora={a_got}, glio={g_got}"
                )
                executed += 1

    # Also test all conflict placements (description, protocol, agent x slice first/middle/last) via real process()
    for role in ("t1c", "t1n"):
        for base_desc, cfield, cval in (
            ("t1_mprage_sag_nativ", "SeriesDescription", "T1-KM"),
            ("t1_mprage_sag_nativ", "ProtocolName", "t1_mprage_sag_post-contrast"),
            ("t1_mprage_sag_nativ", "ContrastBolusAgent", "Gd-DTPA"),
            ("t1_mprage_sag_+C", "SeriesDescription", "t1_mprage_sag_ohne_Gadovist"),
            ("t1_mprage_sag_+C", "ProtocolName", "t1_mprage_sag_nativ"),
            ("t1_mprage_sag_+C", "ContrastBolusAgent", "Dotarem 0 ml"),
        ):
            for sidx in (0, 2, 4):
                imgs = _meta_images(
                    np.full((4, 4, 5), 211, dtype=np.uint16),
                    study=f"1.2.840.procmat.conf.{executed}",
                    description=base_desc,
                    extra_meta={"SeriesDescription": base_desc, "PatientID": "P-MAT"},
                )
                _with_slice_overrides(imgs, {sidx: {cfield: cval}})
                a_got, g_got = run_proc(role, imgs, executed)
                assert a_got == "refuse" and g_got == "refuse", (
                    f"process conflict #{executed} role={role} slice={sidx} {cfield}={cval!r}: "
                    f"aurora={a_got}, glio={g_got}"
                )
                executed += 1
    assert executed >= 60

    # Part B: Random stem fuzz — NO text with a contrast stem + filler/noise can ever give silent accept!
    rng = random.Random(20261227)
    stems = (
        "Gadovist",
        "Dotarem",
        "Gd",
        "KM",
        "CE",
        "contrast",
        "Kontrastmittel",
        "post",
        "pre",
        "nativ",
        "+C",
        "gadobutrol",
    )
    seps = ("_", "-", " ", "/", ".", ": ", " = ", " (", ") ")
    fillers = (
        "allergie",
        "verabreicht",
        "abgelehnt",
        "nein",
        "gegeben",
        "allergy",
        "maybe",
        "delayed",
        "unbekannt",
        "plus",
        "check",
        "kontrolle",
        "verzicht",
        "sub",
        "subtraction",
        "i.v.",
        "none",
    )
    doses = ("", "0 ml", "0.0 ml", "0,0ml", "7.5 ml", "1.0 mmol/ml", "1 mmol/ml: 0 ml")

    for i in range(250):
        st = rng.choice(stems)
        sep1 = rng.choice(seps)
        fl = rng.choice(fillers)
        dose = rng.choice(doses)
        # Always includes a non-strict filler word -> MUST NEVER silently accept in either agent or name!
        parts = [st, fl] + ([dose] if dose else [])
        rng.shuffle(parts)
        candidate = sep1.join(parts)

        # As ContrastBolusAgent on neutral T1 name
        imgs_a = _meta_images(
            _volume(215),
            description="t1_mprage_sag",
            extra_meta={
                "SeriesDescription": "t1_mprage_sag",
                "ContrastBolusAgent": candidate,
            },
        )
        for role in ("t1c", "t1n"):
            try:
                gw = glio.validate_role_metadata(role, imgs_a, None)
                assert gw, (
                    f"fuzz agent #{i} role={role} silently accepted: {candidate!r}"
                )
            except ValueError:
                pass
            if role == "t1c":
                try:
                    _, aw = aurora.validate_t1c_metadata(imgs_a, None)
                    assert aw, (
                        f"fuzz agent #{i} aurora silently accepted: {candidate!r}"
                    )
                except ValueError:
                    pass

        # As SeriesDescription on T1 name
        desc_cand = f"t1_mprage_sag_{candidate}"
        imgs_n = _meta_images(
            _volume(216),
            description=desc_cand,
            extra_meta={"SeriesDescription": desc_cand},
        )
        for role in ("t1c", "t1n"):
            try:
                gw = glio.validate_role_metadata(role, imgs_n, None)
                assert gw, (
                    f"fuzz name #{i} role={role} silently accepted: {desc_cand!r}"
                )
            except ValueError:
                pass
            if role == "t1c":
                try:
                    _, aw = aurora.validate_t1c_metadata(imgs_n, None)
                    assert aw, f"fuzz name #{i} aurora silently accepted: {desc_cand!r}"
                except ValueError:
                    pass


def test_b1_b2_m1_astra_r5_regressions_and_properties(tmp_path: Path, monkeypatch):
    """TDD regressions + property tests for Astra r5 findings B1, B2, and M1."""
    pytest.importorskip("PIL")
    a_dir, g_dir = tmp_path / "aurora", tmp_path / "gliomoda"
    a_dir.mkdir()
    g_dir.mkdir()
    aurora, a_prof = _setup_recipe_env(
        "aurora", "aurora", _aurora_contract_descriptor(), a_dir, monkeypatch
    )
    aurora_sha = os.environ["OPENRECON_DESCRIPTOR_SHA256"]
    glio, g_prof = _setup_recipe_env(
        "gliomoda-webapp",
        "gliomodawebapp",
        _gliomoda_contract_descriptor(),
        g_dir,
        monkeypatch,
    )
    glio_sha = os.environ["OPENRECON_DESCRIPTOR_SHA256"]
    qc_reports = _capture_qc_reports(monkeypatch)

    def classify(role: str, desc: str, extra: dict[str, Any] | None = None) -> str:
        imgs = _meta_images(
            _volume(200),
            description=desc,
            extra_meta={"SeriesDescription": desc, **(extra or {})},
        )
        try:
            gw = glio.validate_role_metadata(role, imgs, None)
            gres = "warn" if gw else "accept"
        except ValueError:
            gres = "refuse"
        if role == "t1c":
            try:
                _, aw = aurora.validate_t1c_metadata(imgs, None)
                ares = "warn" if aw else "accept"
            except ValueError:
                ares = "refuse"
            assert ares == gres, (
                f"aurora/gliomoda mismatch on {desc!r} {extra}: {ares} vs {gres}"
            )
        return gres

    # 1. B1: Astra compound.py cases — removing post-op / ohne-FS must never leave a dangling hyphen.
    for name in (
        "T1_mprage_sag_post-op-KM",
        "T1_MPRAGE_KM-postOP",
        "T1 MPRAGE post-op-Gd",
        "T1 MPRAGE Gd-post-op",
        "T1_MPRAGE_KM-ohne-FS",
        "T1_MPRAGE_post-op-KM_tra",
        "T1_MPRAGE_post-op-KM-tra",
        "T1_MPRAGE_Gd-no-FS",
    ):
        assert classify("t1c", name) == "accept", f"B1 t1c failed on {name!r}"
        assert classify("t1c", name, {"ContrastBolusAgent": "Gadovist"}) == "accept", (
            f"B1 t1c+Gadovist failed on {name!r}"
        )
        assert classify("t1n", name) == "refuse", f"B1 t1n failed on {name!r}"

    # B1 exception: blank + minus directly before word in ORIGINAL text -> UNCLEAR (warn, never native).
    assert classify("t1c", "T1 -KM") == "warn"
    assert classify("t1n", "T1 -KM") == "warn"

    # 2. B1 property test: inserting operation & fat-sat phrases (with -, _, blank, glued)
    #    at start, middle, and end of clear names keeps the EXACT SAME classification.
    op_fs_phrases = (
        "post-op",
        "post_op",
        "post op",
        "postOP",
        "pre-op",
        "preop",
        "postoperativ",
        "nach-OP",
        "vor_OP",
        "ohne-FS",
        "ohne_FS",
        "ohne FS",
        "ohneFS",
        "no-FS",
        "no_FS",
        "no FS",
        "noFS",
        "no-fat-sat",
        "w/o-FS",
        "FS-off",
        "FSoff",
    )
    clear_bases = (
        ("t1c", ["T1", "MPRAGE", "sag", "KM"], "accept"),
        ("t1c", ["T1", "MPRAGE", "Gd"], "accept"),
        ("t1c", ["T1", "MPRAGE", "+C"], "accept"),
        ("t1n", ["T1", "MPRAGE", "sag", "KM"], "refuse"),
        ("t1n", ["T1", "MPRAGE", "sag", "nativ"], "accept"),
        ("t1n", ["T1", "MPRAGE", "ohne_KM"], "accept"),
        ("t1c", ["T1", "MPRAGE", "nativ"], "refuse"),
        ("t2f", ["t2", "space", "dark-fluid", "sag"], "accept"),
        ("t2w", ["t2", "tse", "tra", "p2"], "accept"),
    )
    for role, parts, base_exp in clear_bases:
        for sep in ("-", "_", " "):
            base_name = sep.join(parts)
            assert classify(role, base_name) == base_exp
            for phrase in op_fs_phrases:
                for pos in range(len(parts) + 1):
                    inserted = sep.join([*parts[:pos], phrase, *parts[pos:]])
                    got = classify(role, inserted)
                    assert got == base_exp, (
                        f"B1 insertion changed result: role={role} base={base_name!r} "
                        f"inserted={inserted!r}: expected {base_exp!r}, got {got!r}"
                    )

    # 3. B2: Agent closed-world rule (placeholder=NOTHING, strict=CONTRAST/NATIVE, everything else=UNCLEAR)
    #    and glued contrast forms in names.
    for pos_agent in ("Gadavist", "GdDTPA", "Gadavist 7.5 ml", "Gd-DTPA", "Gd-DOTA"):
        assert (
            classify("t1c", "t1_mprage_sag", {"ContrastBolusAgent": pos_agent})
            == "accept"
        )
        assert (
            classify("t1n", "T1_sag_nativ", {"ContrastBolusAgent": pos_agent})
            == "refuse"
        )
    for nat_agent in (
        "ohneKM",
        "keinKM",
        "oKM",
        "O.KM",
        "GADAVIST 0mL",
        "GADAVIST 0.0mL",
    ):
        assert (
            classify("t1c", "T1_mprage_sag_post", {"ContrastBolusAgent": nat_agent})
            == "refuse"
        )
        assert (
            classify("t1n", "T1_mprage_sag", {"ContrastBolusAgent": nat_agent})
            == "accept"
        )
    for ph in ("", "N/A", "NA", "n.a.", "-", "none", "unknown", "keine Angabe"):
        assert (
            classify("t1c", "T1_mprage_sag_post", {"ContrastBolusAgent": ph})
            == "accept"
        )
        assert (
            classify("t1n", "T1_mprage_sag_nativ", {"ContrastBolusAgent": ph})
            == "accept"
        )

    # B2 property test: EVERY nonempty agent outside strict & placeholder lists MUST warn (never silent accept).
    non_strict_agents = (
        "Gadavist allergy",
        "Gadavist 10 mL IV",
        "Gadovist 10 mL IV",
        "Gadavist (gadobutrol)",
        "GADAVIST 1 MMOL/ML SOLN",
        "Gad10ml",
        "Gadavist 10cc IV",
        "Gadovist i.v.",
        "Gadavist 10 mL (IV)",
        "GADAVIST10ML",
        "KM0",
        "Gd0",
        "KM-Allergie",
        "CustomSiteTag",
        "UnknownHospitalCode",
        "SiteProtocol42",
        "pending",
        "maybe",
        "bolus_v2",
        "saline flush",
        "dotarem_note",
        "12345",
        "XYZ",
    )
    for agent in non_strict_agents:
        for role, desc in (
            ("t1c", "T1_mprage_sag_+C"),
            ("t1c", "T1_mprage_sag"),
            ("t1n", "T1_mprage_sag_nativ"),
            ("t1n", "T1_mprage_sag"),
        ):
            got = classify(role, desc, {"ContrastBolusAgent": agent})
            assert got == "warn", (
                f"B2 non-strict agent {agent!r} on ({role}, {desc!r}) expected 'warn', got {got!r}"
            )

    # B2 glued forms in names
    for glued_nat in (
        "T1_mprage_sag_ohneKM",
        "T1_mprage_sag_keinKM",
        "T1_mprage_sag_preGd",
        "T1_mprage_sag_preKM",
    ):
        assert classify("t1c", glued_nat) == "refuse", glued_nat
        assert classify("t1n", glued_nat) == "accept", glued_nat
    for glued_pos in (
        "T1_mprage_sag_mitKM",
        "T1_mprage_sag_withKM",
        "T1_mprage_sag_postKM",
        "T1_mprage_sag_postGd",
        "T1_mprage_sag_Gadavist",
        "T1_mprage_sag_GdDTPA",
    ):
        assert classify("t1c", glued_pos) == "accept", glued_pos
        assert classify("t1n", glued_pos) == "refuse", glued_pos
    for glued_unclear in (
        "T1_mprage_sag_CEMR",
        "T1_mprage_sag_KM0",
        "T1_mprage_sag_Gd0",
        "T1_mprage_sag_Gad10ml",
        "T1_mprage_sag_ohneKontrastAllergie",
    ):
        assert classify("t1c", glued_unclear) == "warn", glued_unclear
        assert classify("t1n", glued_unclear) == "warn", glued_unclear
    assert classify("t1c", "T1_mprage_sag_CE-MR") == "warn"
    assert classify("t1n", "T1_mprage_sag_CE-MR") == "refuse"

    # 4. M1: Derived ImageComments includes "Contrast not confirmed." right after fixed short notice
    #    ONLY when a contrast warning is present (originals untouched, clean runs & patient-only warnings unchanged).
    a_notice = a_prof["runtime"]["research_warning"]
    g_notice = g_prof["runtime"]["research_warning"]

    monkeypatch.setenv("OPENRECON_DESCRIPTOR_SHA256", aurora_sha)
    ca_warn = RecordingConnection(
        _meta_images(
            _volume(200),
            study="1.2.840.m1.a.warn",
            description="t1_mprage_sag_p2_iso",
            extra_meta={
                "SeriesDescription": "t1_mprage_sag_p2_iso",
                "ContrastBolusAgent": "KM: nein",
                "PatientID": "P01",
            },
        )
    )
    aurora.process(ca_warn, {"parameters": {"sendoriginal": True}}, None)
    assert ca_warn.closed and _errors(ca_warn) == "" and len(ca_warn.batches) == 4
    orig_ic = MRD.Meta.deserialize(ca_warn.batches[0][0].attribute_string).get(
        "ImageComments", ""
    )
    assert "Contrast not confirmed." not in str(orig_ic)
    for derived in ca_warn.batches[1:]:
        dmeta = MRD.Meta.deserialize(derived[0].attribute_string)
        ic = dmeta["ImageComments"]
        assert ic.startswith(f"{a_notice} Contrast not confirmed."), ic
        assert dmeta["ImageComment"] == ic

    ca_ok = RecordingConnection(
        _meta_images(
            _volume(201),
            study="1.2.840.m1.a.ok",
            description="t1_mprage_sag_p2_iso_+C",
            extra_meta={
                "SeriesDescription": "t1_mprage_sag_p2_iso_+C",
                "PatientID": "P01",
            },
        )
    )
    aurora.process(ca_ok, {"parameters": {"sendoriginal": False}}, None)
    assert ca_ok.closed and _errors(ca_ok) == "" and len(ca_ok.batches) == 3
    for derived in ca_ok.batches:
        dmeta = MRD.Meta.deserialize(derived[0].attribute_string)
        ic = dmeta["ImageComments"]
        assert ic.startswith(a_notice) and "Contrast not confirmed." not in ic, ic
        assert dmeta["ImageComment"] == ic

    monkeypatch.setenv("OPENRECON_DESCRIPTOR_SHA256", glio_sha)
    cg_warn = RecordingConnection(
        _meta_images(
            _volume(202),
            study="1.2.840.m1.g.warn",
            description="t1_mprage_sag_p2_iso",
            extra_meta={
                "SeriesDescription": "t1_mprage_sag_p2_iso",
                "ContrastBolusAgent": "KM: nein",
                "PatientID": "P01",
            },
        )
    )
    glio.process(
        cg_warn,
        {"parameters": {"scaninput": "t1c", "sequences": "t1c", "sendoriginal": True}},
        None,
    )
    assert cg_warn.closed and _errors(cg_warn) == "" and len(cg_warn.batches) == 4
    orig_ic_g = MRD.Meta.deserialize(cg_warn.batches[0][0].attribute_string).get(
        "ImageComments", ""
    )
    assert "Contrast not confirmed." not in str(orig_ic_g)
    for derived in cg_warn.batches[1:]:
        dmeta = MRD.Meta.deserialize(derived[0].attribute_string)
        ic = dmeta["ImageComments"]
        assert ic.startswith(f"{g_notice} Contrast not confirmed."), ic
        assert dmeta["ImageComment"] == ic

    st_pid_only = "1.2.840.m1.g.pidonly"
    cg_p1 = RecordingConnection(
        _meta_images(
            _volume(203),
            study=st_pid_only,
            description="t1_mprage_sag_+C",
            extra_meta={"SeriesDescription": "t1_mprage_sag_+C", "PatientID": "P01"},
        )
    )
    glio.process(
        cg_p1,
        {
            "parameters": {
                "scaninput": "t1c",
                "sequences": "t1c-t1n",
                "sendoriginal": False,
            }
        },
        None,
    )
    cg_p2 = RecordingConnection(
        _meta_images(
            _volume(204),
            study=st_pid_only,
            description="t1_mprage_sag_nativ",
            extra_meta={"SeriesDescription": "t1_mprage_sag_nativ", "PatientID": ""},
        )
    )
    glio.process(
        cg_p2,
        {
            "parameters": {
                "scaninput": "t1n",
                "sequences": "t1c-t1n",
                "sendoriginal": False,
            }
        },
        None,
    )
    assert cg_p2.closed and _errors(cg_p2) == "" and len(cg_p2.batches) == 3
    assert qc_reports[-1]["warnings"]
    for derived in cg_p2.batches:
        dmeta = MRD.Meta.deserialize(derived[0].attribute_string)
        ic = dmeta["ImageComments"]
        assert ic.startswith(g_notice) and "Contrast not confirmed." not in ic, ic
        assert dmeta["ImageComment"] == ic


def test_r6_single_noun_set_fatsat_replay_and_cycle(tmp_path: Path, monkeypatch):
    """TDD regression & exhaustive property tests for Astra r6 findings (1-4)."""
    import gc
    import weakref

    pytest.importorskip("PIL")
    a_dir, g_dir = tmp_path / "aurora_r6", tmp_path / "glio_r6"
    a_dir.mkdir()
    g_dir.mkdir()
    aurora, a_prof = _setup_recipe_env(
        "aurora", "aurora", _aurora_contract_descriptor(), a_dir, monkeypatch
    )
    aurora_sha = os.environ["OPENRECON_DESCRIPTOR_SHA256"]
    glio, g_prof = _setup_recipe_env(
        "gliomoda-webapp",
        "gliomodawebapp",
        _gliomoda_contract_descriptor(),
        g_dir,
        monkeypatch,
    )
    glio_sha = os.environ["OPENRECON_DESCRIPTOR_SHA256"]
    sm = aurora.scan_metadata

    def classify(role: str, desc: str, extra: dict[str, Any] | None = None) -> str:
        imgs = _meta_images(
            _volume(200),
            description=desc,
            extra_meta={"SeriesDescription": desc, **(extra or {})},
        )
        try:
            gw = glio.validate_role_metadata(role, imgs, None)
            g_res = "warn" if gw else "accept"
        except ValueError:
            g_res = "refuse"
        if role == "t1c":
            try:
                _, aw = aurora.validate_t1c_metadata(imgs, None)
                a_res = "warn" if aw else "accept"
            except ValueError:
                a_res = "refuse"
            assert a_res == g_res, (desc, extra, a_res, g_res)
        return g_res

    # 1. Astra r6 concrete cases from more.log / morea.log
    for nat_name in (
        "T1_MPRAGE_sag_pre_GdDTPA",
        "T1_MPRAGE_pre-GdDOTA",
        "T1 MPRAGE pre GdBOPTA",
        "T1_MPRAGE_pre-Gd-DTPA",
        "T1_MPRAGE_vor_GdDTPA",
        "T1_MPRAGE_without_GdDTPA",
        "T1_MPRAGE_no_GdDTPA",
        "T1_MPRAGE_preGd",
        "T1_MPRAGE_pre_Gadavist",
        "T1_MPRAGE_pre_Gad",
        "T1_MPRAGE_pre_Gd",
    ):
        assert classify("t1c", nat_name) == "refuse", nat_name
        assert classify("t1n", nat_name) == "accept", nat_name

    for pos_name in ("T1_MPRAGE_sag_post_GdDTPA", "T1_MPRAGE_+CE"):
        assert classify("t1c", pos_name) == "accept", pos_name
        assert classify("t1n", pos_name) == "refuse", pos_name

    for fatsat_km in ("T1_MPRAGE_noFatSatKM", "T1_TSE_tra_ohneFatSatKM"):
        assert classify("t1c", fatsat_km) == "accept", fatsat_km
        assert classify("t1n", fatsat_km) == "refuse", fatsat_km
        assert (
            classify("t1n", fatsat_km, {"ProtocolName": "T1_mprage_sag_nativ"})
            == "refuse"
        ), fatsat_km
        assert (
            classify("t1c", fatsat_km, {"ProtocolName": "T1_mprage_sag_nativ"})
            == "refuse"
        ), fatsat_km
    assert (
        classify(
            "t1n",
            "T1_MPRAGE_nativ_noFatSatKM",
            {"ProtocolName": "T1_mprage_sag_nativ"},
        )
        == "refuse"
    )
    assert classify("t1c", "T1_MPRAGE_nativ_noFatSatKM") == "refuse"

    # 2. Exhaustive table over the single noun set:
    #    EVERY noun x {standalone, pre, ohne, kein, no, without, post, mit, with} x {_, -, blank, glued}
    nouns = sorted(sm._CONTRAST_NOUNS)
    assert {
        "gddtpa",
        "gddota",
        "gdbopta",
        "gd-dtpa",
        "gadavist",
        "km",
        "gd",
        "ce",
    } <= set(nouns)
    neg_prefixes = ("pre", "ohne", "kein", "no", "without")
    pos_prefixes = ("", "post", "mit", "with")
    for noun in nouns:
        for prefix in (*pos_prefixes, *neg_prefixes):
            is_nat = prefix in neg_prefixes
            exp_t1c = "refuse" if is_nat else "accept"
            exp_t1n = "accept" if is_nat else "refuse"
            seps = ("_", "-", " ", "") if prefix else ("_",)
            for sep in seps:
                phrase = f"{prefix}{sep}{noun}" if prefix else noun
                desc = f"T1_MPRAGE_sag_{phrase}"
                assert classify("t1c", desc) == exp_t1c, (
                    f"noun={noun!r} prefix={prefix!r} sep={sep!r} desc={desc!r}"
                )
                assert classify("t1n", desc) == exp_t1n, (
                    f"noun={noun!r} prefix={prefix!r} sep={sep!r} desc={desc!r}"
                )

    # 3. Exhaustive fat-saturation spelling glued to EVERY noun -> noun MUST still be found.
    fs_spellings = (
        "fatsat",
        "fat sat",
        "fatsaturated",
        "fatsaturation",
        "Fettsättigung",
        "FS",
        "SPIR",
        "SPAIR",
        "STIR",
        "DIXON",
        "waterex",
        "water excitation",
    )
    fs_forms = [
        *[f"no{sp}" for sp in fs_spellings],
        *[f"ohne{sp}" for sp in fs_spellings],
        *[f"no_{sp}" for sp in fs_spellings],
        *[f"{sp} off" for sp in ("fatsat", "FS", "fatsaturation")],
        *fs_spellings,
    ]
    for fs_form in fs_forms:
        for noun in nouns:
            desc = f"T1_MPRAGE_{fs_form}{noun}"
            assert classify("t1c", desc) == "accept", (fs_form, noun, desc)
            assert classify("t1n", desc) == "refuse", (fs_form, noun, desc)
            assert (
                classify("t1n", desc, {"ProtocolName": "T1_mprage_sag_nativ"})
                == "refuse"
            ), (fs_form, noun, desc)

    # 4. Point 3: replaying an AURORA derived result as input with sendoriginal=True
    #    must NOT add "Contrast not confirmed." to the returned original batch.
    a_notice = a_prof["runtime"]["research_warning"]
    g_notice = g_prof["runtime"]["research_warning"]
    monkeypatch.setenv("OPENRECON_DESCRIPTOR_SHA256", aurora_sha)
    c1 = RecordingConnection(
        _meta_images(
            _volume(200),
            study="1.2.840.r6.replay.1",
            description="T1_MPRAGE_post",
            extra_meta={"SeriesDescription": "T1_MPRAGE_post", "PatientID": "P01"},
        )
    )
    aurora.process(c1, {"parameters": {"sendoriginal": True}}, None)
    assert c1.closed and _errors(c1) == "" and len(c1.batches) == 4
    prior_derived = c1.batches[1]
    prior_ic = MRD.Meta.deserialize(prior_derived[0].attribute_string)["ImageComments"]
    assert prior_ic.startswith(a_notice) and "Contrast not confirmed." not in prior_ic

    c2 = RecordingConnection(prior_derived)
    aurora.process(c2, {"parameters": {"sendoriginal": True}}, None)
    assert c2.closed and _errors(c2) == "" and len(c2.batches) == 4
    returned_orig_meta = MRD.Meta.deserialize(c2.batches[0][0].attribute_string)
    assert returned_orig_meta["ImageComments"] == prior_ic
    assert "Contrast not confirmed." not in returned_orig_meta["ImageComments"]
    assert "Contrast not confirmed." not in returned_orig_meta["ImageComment"]
    for derived in c2.batches[1:]:
        dmeta = MRD.Meta.deserialize(derived[0].attribute_string)
        assert dmeta["ImageComments"].startswith(f"{a_notice} Contrast not confirmed.")
        assert dmeta["ImageComment"] == dmeta["ImageComments"]

    monkeypatch.setenv("OPENRECON_DESCRIPTOR_SHA256", glio_sha)
    cg2 = RecordingConnection(prior_derived)
    glio.process(
        cg2,
        {"parameters": {"scaninput": "t1c", "sequences": "t1c", "sendoriginal": True}},
        None,
    )
    assert cg2.closed and _errors(cg2) == "" and len(cg2.batches) == 4
    returned_orig_g = MRD.Meta.deserialize(cg2.batches[0][0].attribute_string)
    assert returned_orig_g["ImageComments"] == prior_ic
    assert "Contrast not confirmed." not in returned_orig_g["ImageComments"]
    for derived in cg2.batches[1:]:
        dmeta = MRD.Meta.deserialize(derived[0].attribute_string)
        assert dmeta["ImageComments"].startswith(f"{g_notice} Contrast not confirmed.")
        assert dmeta["ImageComment"] == dmeta["ImageComments"]

    # 5. Point 4: no reference cycle keeping connection alive after process() returns.
    gc.collect()
    gc.disable()
    try:
        conn_wait = RecordingConnection(
            _meta_images(
                _volume(201),
                study="1.2.840.r6.gc.wait",
                description="T1_MPRAGE_KM",
                extra_meta={"SeriesDescription": "T1_MPRAGE_KM", "PatientID": "P01"},
            )
        )
        glio.process(
            conn_wait,
            {
                "parameters": {
                    "scaninput": "t1c",
                    "sequences": "t1c-t1n",
                    "sendoriginal": True,
                }
            },
            None,
        )
        ref_wait = weakref.ref(conn_wait)
        del conn_wait
        assert ref_wait() is None, (
            "gliomoda wait kept connection alive in reference cycle"
        )

        conn_run = RecordingConnection(
            _meta_images(
                _volume(202),
                study="1.2.840.r6.gc.run",
                description="T1_MPRAGE_KM",
                extra_meta={"SeriesDescription": "T1_MPRAGE_KM", "PatientID": "P01"},
            )
        )
        glio.process(
            conn_run,
            {
                "parameters": {
                    "scaninput": "t1c",
                    "sequences": "t1c",
                    "sendoriginal": True,
                }
            },
            None,
        )
        ref_run = weakref.ref(conn_run)
        del conn_run
        assert ref_run() is None, (
            "gliomoda run kept connection alive in reference cycle"
        )

        monkeypatch.setenv("OPENRECON_DESCRIPTOR_SHA256", aurora_sha)
        conn_a = RecordingConnection(
            _meta_images(
                _volume(203),
                study="1.2.840.r6.gc.aurora",
                description="T1_MPRAGE_KM",
                extra_meta={"SeriesDescription": "T1_MPRAGE_KM", "PatientID": "P01"},
            )
        )
        aurora.process(conn_a, {"parameters": {"sendoriginal": True}}, None)
        ref_a = weakref.ref(conn_a)
        del conn_a
        assert ref_a() is None, "aurora run kept connection alive in reference cycle"
    finally:
        gc.enable()
        gc.collect()


def test_r7_umlaut_folding_german_counterparts_and_non_contrast_enhanced(
    tmp_path: Path, monkeypatch
):
    """TDD regression & table tests for Astra r7 (umlaut folding, prae/pra/vor, non-contrast-enhanced, DE/EN counterparts)."""
    pytest.importorskip("PIL")
    a_dir, g_dir = tmp_path / "aurora_r7", tmp_path / "glio_r7"
    a_dir.mkdir()
    g_dir.mkdir()
    aurora, _ = _setup_recipe_env(
        "aurora", "aurora", _aurora_contract_descriptor(), a_dir, monkeypatch
    )
    aurora_sha = os.environ["OPENRECON_DESCRIPTOR_SHA256"]
    glio, _ = _setup_recipe_env(
        "gliomoda-webapp",
        "gliomodawebapp",
        _gliomoda_contract_descriptor(),
        g_dir,
        monkeypatch,
    )
    glio_sha = os.environ["OPENRECON_DESCRIPTOR_SHA256"]
    qc_reports = _capture_qc_reports(monkeypatch)
    sm = aurora.scan_metadata

    def classify(role: str, desc: str, extra: dict[str, Any] | None = None) -> str:
        imgs = _meta_images(
            _volume(200),
            description=desc,
            extra_meta={"SeriesDescription": desc, **(extra or {})},
        )
        try:
            gw = glio.validate_role_metadata(role, imgs, None)
            g_res = "warn" if gw else "accept"
        except ValueError:
            g_res = "refuse"
        if role == "t1c":
            try:
                _, aw = aurora.validate_t1c_metadata(imgs, None)
                a_res = "warn" if aw else "accept"
            except ValueError:
                a_res = "refuse"
            assert a_res == g_res, (desc, extra, a_res, g_res)
        return g_res

    # 1. Astra r7 cases through REAL handlers:
    #    - AURORA refuses every native scan as t1c
    #    - GlioMODA accepts every native scan as t1n BOTH arriving FIRST (WAIT -> T1c finishes cleanly)
    #      AND arriving SECOND after a stored T1c (finishes cleanly with zero warnings).
    nfd_prae = "pra\u0308"
    nfd_schaedel = "Scha\u0308del"
    r7_native_cases: list[tuple[str, str]] = [
        ("t1_mprage_sag_p2_iso_1mm_prä_KM", ""),
        (f"t1_mprage_sag_p2_iso_1mm_{nfd_prae}_KM", ""),
        ("T1 TSE tra prä-KM", ""),
        ("T1 MPRAGE prae KM", ""),
        ("T1 MPRAGE prae-KM", ""),
        ("T1 MPRAGE pra KM", ""),
        ("T1 MPRAGE pra-KM", ""),
        ("T1 MPRAGE prä Kontrastmittel", ""),
        ("T1 MPRAGE non contrast enhanced", ""),
        ("T1 MPRAGE non-contrast-enhanced", ""),
        ("T1 MPRAGE not enhanced", ""),
        ("T1 MPRAGE unenhanced", ""),
        ("T1 MPRAGE prä-KM", "T1 MPRAGE nativ"),
        ("t1_mprage_sag_p2_iso_1mm_nativ", "T1 MPRAGE prä KM"),
        ("T1 MPRAGE prä KM", "T1 MPRAGE"),
    ]
    for idx, (desc, proto) in enumerate(r7_native_cases):
        extra = {"SeriesDescription": desc, "PatientID": "P01"}
        if proto:
            extra["ProtocolName"] = proto

        # AURORA refuses as t1c
        monkeypatch.setenv("OPENRECON_DESCRIPTOR_SHA256", aurora_sha)
        ca = RecordingConnection(
            _meta_images(
                _volume(200),
                study=f"1.2.840.r7.a.{idx}",
                description=desc,
                extra_meta=extra,
            )
        )
        aurora.process(ca, {"parameters": {"sendoriginal": False}}, None)
        assert ca.closed and _errors(ca) != "", (
            f"aurora failed to refuse native {desc!r} (proto={proto!r})"
        )

        # GlioMODA: t1n arrives FIRST (WAIT) -> T1c arrives SECOND (complete, 0 warnings)
        monkeypatch.setenv("OPENRECON_DESCRIPTOR_SHA256", glio_sha)
        st_first = f"1.2.840.r7.g.first.{idx}"
        cg1 = RecordingConnection(
            _meta_images(
                _volume(201), study=st_first, description=desc, extra_meta=extra
            )
        )
        glio.process(
            cg1,
            {
                "parameters": {
                    "scaninput": "t1n",
                    "sequences": "t1c-t1n",
                    "sendoriginal": False,
                }
            },
            None,
        )
        assert cg1.closed and _errors(cg1) == "", (
            f"gliomoda t1n-first refused {desc!r} (proto={proto!r}): {_errors(cg1)}"
        )
        assert len(cg1.batches) == 1
        cg2 = RecordingConnection(
            _meta_images(
                _volume(202),
                study=st_first,
                description="T1_MPRAGE_sag_KM",
                extra_meta={
                    "SeriesDescription": "T1_MPRAGE_sag_KM",
                    "PatientID": "P01",
                },
            )
        )
        glio.process(
            cg2,
            {
                "parameters": {
                    "scaninput": "t1c",
                    "sequences": "t1c-t1n",
                    "sendoriginal": False,
                }
            },
            None,
        )
        assert cg2.closed and _errors(cg2) == "" and len(cg2.batches) == 3, (
            f"gliomoda t1n-first follow-up failed for {desc!r}: {_errors(cg2)}"
        )
        assert qc_reports[-1]["warnings"] == [], (
            desc,
            proto,
            qc_reports[-1]["warnings"],
        )

        # GlioMODA: T1c arrives FIRST (WAIT) -> t1n arrives SECOND (complete, 0 warnings)
        st_second = f"1.2.840.r7.g.second.{idx}"
        cg3 = RecordingConnection(
            _meta_images(
                _volume(203),
                study=st_second,
                description="T1_MPRAGE_sag_KM",
                extra_meta={
                    "SeriesDescription": "T1_MPRAGE_sag_KM",
                    "PatientID": "P01",
                },
            )
        )
        glio.process(
            cg3,
            {
                "parameters": {
                    "scaninput": "t1c",
                    "sequences": "t1c-t1n",
                    "sendoriginal": False,
                }
            },
            None,
        )
        assert cg3.closed and _errors(cg3) == "" and len(cg3.batches) == 1
        cg4 = RecordingConnection(
            _meta_images(
                _volume(204), study=st_second, description=desc, extra_meta=extra
            )
        )
        glio.process(
            cg4,
            {
                "parameters": {
                    "scaninput": "t1n",
                    "sequences": "t1c-t1n",
                    "sendoriginal": False,
                }
            },
            None,
        )
        assert cg4.closed and _errors(cg4) == "" and len(cg4.batches) == 3, (
            f"gliomoda t1n-second failed for {desc!r}: {_errors(cg4)}"
        )
        assert qc_reports[-1]["warnings"] == [], (
            desc,
            proto,
            qc_reports[-1]["warnings"],
        )

    # Point 3: "T1 MPRAGE Schädel nach KM" (NFC & NFD) silently accepted as t1c, refused as t1n
    for schaedel_name in (
        "T1 MPRAGE Schädel nach KM",
        f"T1 MPRAGE {nfd_schaedel} nach KM",
        "T1 MPRAGE Schaedel nach KM",
    ):
        monkeypatch.setenv("OPENRECON_DESCRIPTOR_SHA256", aurora_sha)
        ca_s = RecordingConnection(
            _meta_images(
                _volume(205),
                study=f"1.2.840.r7.schaedel.{abs(hash(schaedel_name)) % 10**6}",
                description=schaedel_name,
                extra_meta={"SeriesDescription": schaedel_name, "PatientID": "P01"},
            )
        )
        aurora.process(ca_s, {"parameters": {"sendoriginal": False}}, None)
        assert (
            ca_s.closed and _errors(ca_s) == "" and qc_reports[-1]["warnings"] == []
        ), (
            schaedel_name,
            _errors(ca_s),
            qc_reports[-1]["warnings"],
        )
        assert classify("t1n", schaedel_name) == "refuse"

    # Standalone "pra" (dropped dots without a following contrast noun) must warn, NEVER silently accept as native.
    assert classify("t1c", "T1 MPRAGE pra") == "warn"
    assert classify("t1n", "T1 MPRAGE pra") == "warn"

    # 2. English <-> German counterpart table (prefixes, negations, operations, anatomy, orientation, fat-sat, adjectives)
    en_de_counterparts: list[tuple[str, str, str, str]] = [
        # (English, German, expected_t1c, expected_t1n)
        ("T1 MPRAGE pre contrast", "T1 MPRAGE prä KM", "refuse", "accept"),
        ("T1 MPRAGE pre contrast", "T1 MPRAGE prae KM", "refuse", "accept"),
        ("T1 MPRAGE pre contrast", "T1 MPRAGE pra KM", "refuse", "accept"),
        ("T1 MPRAGE pre contrast", "T1 MPRAGE vor KM", "refuse", "accept"),
        ("T1 MPRAGE post contrast", "T1 MPRAGE nach KM", "accept", "refuse"),
        ("T1 MPRAGE without contrast", "T1 MPRAGE ohne KM", "refuse", "accept"),
        ("T1 MPRAGE no contrast", "T1 MPRAGE kein KM", "refuse", "accept"),
        ("T1 MPRAGE no contrast", "T1 MPRAGE keine Kontrastmittel", "refuse", "accept"),
        ("T1 MPRAGE not enhanced", "T1 MPRAGE nicht angereichert", "refuse", "accept"),
        ("T1 MPRAGE with contrast", "T1 MPRAGE mit KM", "accept", "refuse"),
        ("T1 MPRAGE native", "T1 MPRAGE nativ", "refuse", "accept"),
        ("T1 MPRAGE plain", "T1 MPRAGE leer", "refuse", "accept"),
        ("T1 MPRAGE enhanced", "T1 MPRAGE angereichert", "accept", "refuse"),
        ("T1 MPRAGE skull post", "T1 MPRAGE Schädel nach KM", "accept", "refuse"),
        ("T1 MPRAGE head post", "T1 MPRAGE Kopf nach KM", "accept", "refuse"),
        ("T1 MPRAGE brain post", "T1 MPRAGE Hirn nach KM", "accept", "refuse"),
        ("T1 MPRAGE brain post", "T1 MPRAGE Gehirn nach KM", "accept", "refuse"),
        ("T1 MPRAGE coronal post", "T1 MPRAGE koronal nach KM", "accept", "refuse"),
        ("T1 MPRAGE oblique post", "T1 MPRAGE schräg nach KM", "accept", "refuse"),
        (
            "T1 MPRAGE fatsat post",
            "T1 MPRAGE Fettsättigung nach KM",
            "accept",
            "refuse",
        ),
        ("T1 MPRAGE pre-op post", "T1 MPRAGE prä-OP nach KM", "accept", "refuse"),
        ("T1 MPRAGE pre-op native", "T1 MPRAGE vor-OP nativ", "refuse", "accept"),
        ("T1 MPRAGE post-op native", "T1 MPRAGE nach-OP nativ", "refuse", "accept"),
        (
            "T1 MPRAGE non-contrast-enhanced",
            "T1 MPRAGE nicht-kontrast-angereichert",
            "refuse",
            "accept",
        ),
    ]
    for en_name, de_name, exp_t1c, exp_t1n in en_de_counterparts:
        assert classify("t1c", en_name) == exp_t1c, (en_name, exp_t1c)
        assert classify("t1n", en_name) == exp_t1n, (en_name, exp_t1n)
        assert classify("t1c", de_name) == exp_t1c, (de_name, exp_t1c)
        assert classify("t1n", de_name) == exp_t1n, (de_name, exp_t1n)

    # 3. Exhaustive prefix x noun table extended with German prefixes (umlaut NFC, NFD, ae, dropped-dots, vor, nach, ohne, kein, keine, nicht, mit)
    nouns = sorted(sm._CONTRAST_NOUNS)
    neg_prefixes = (
        "pre",
        "prä",
        nfd_prae,
        "prae",
        "pra",
        "vor",
        "ohne",
        "kein",
        "keine",
        "no",
        "without",
        "nicht",
    )
    pos_prefixes = ("", "post", "nach", "mit", "with")
    for noun in nouns:
        for prefix in (*pos_prefixes, *neg_prefixes):
            is_nat = prefix in neg_prefixes
            exp_t1c = "refuse" if is_nat else "accept"
            exp_t1n = "accept" if is_nat else "refuse"
            seps = ("_", "-", " ", "") if prefix else ("_",)
            for sep in seps:
                phrase = f"{prefix}{sep}{noun}" if prefix else noun
                desc = f"T1_MPRAGE_sag_{phrase}"
                assert classify("t1c", desc) == exp_t1c, (
                    f"noun={noun!r} prefix={prefix!r} sep={sep!r} desc={desc!r}"
                )
                assert classify("t1n", desc) == exp_t1n, (
                    f"noun={noun!r} prefix={prefix!r} sep={sep!r} desc={desc!r}"
                )


@pytest.mark.parametrize(
    ("desc", "proto", "agent", "expected"),
    [
        # Blocker: treatment timing with real contrast evidence -> warn as t1c (never refuse), refuse as t1n/t2f/t2w
        (
            "t1_mprage_sag_p2_iso_1mm_KM",
            "Schädel prä-RT",
            "Gadovist",
            {"t1c": "warn", "t1n": "refuse", "t2f": "refuse", "t2w": "refuse"},
        ),
        (
            "T1 MPRAGE prä Biopsie nach KM",
            "",
            "Gadovist",
            {"t1c": "warn", "t1n": "refuse", "t2f": "refuse", "t2w": "refuse"},
        ),
        (
            "T1 TSE tra nach KM",
            "Kopf prä Bestrahlung",
            "",
            {"t1c": "warn", "t1n": "refuse", "t2f": "refuse", "t2w": "refuse"},
        ),
        (
            "T1 MPRAGE prä Chemo nach KM",
            "",
            "",
            {"t1c": "warn", "t1n": "refuse", "t2f": "refuse", "t2w": "refuse"},
        ),
        (
            "T1 MPRAGE pre stroke KM",
            "",
            "",
            {"t1c": "warn", "t1n": "refuse", "t2f": "refuse", "t2w": "refuse"},
        ),
        # Same bare-timing rule for post: non-bare post -> UNCLEAR (warn as t1c, warn/not-refused as t1n)
        (
            "T1 MPRAGE post RT",
            "",
            "",
            {"t1c": "warn", "t1n": "warn", "t2f": "refuse", "t2w": "refuse"},
        ),
        (
            "T1 post Biopsie",
            "",
            "",
            {"t1c": "warn", "t1n": "warn", "t2f": "refuse", "t2w": "refuse"},
        ),
        (
            "T1 MPRAGE nativ",
            "T1 MPRAGE post RT",
            "",
            {"t1c": "refuse", "t1n": "warn", "t2f": "refuse", "t2w": "refuse"},
        ),
        (
            "T1 MPRAGE nativ",
            "T1 post Biopsie",
            "",
            {"t1c": "refuse", "t1n": "warn", "t2f": "refuse", "t2w": "refuse"},
        ),
        # Bare timing words stay NATIVE / CONTRAST
        (
            "T1 pre",
            "",
            "",
            {"t1c": "refuse", "t1n": "accept", "t2f": "refuse", "t2w": "refuse"},
        ),
        (
            "T1_pre_sag",
            "",
            "",
            {"t1c": "refuse", "t1n": "accept", "t2f": "refuse", "t2w": "refuse"},
        ),
        (
            "T1 post",
            "",
            "",
            {"t1c": "accept", "t1n": "refuse", "t2f": "refuse", "t2w": "refuse"},
        ),
        (
            "T1 post sag",
            "",
            "",
            {"t1c": "accept", "t1n": "refuse", "t2f": "refuse", "t2w": "refuse"},
        ),
        (
            "T1 pre injection",
            "",
            "",
            {"t1c": "refuse", "t1n": "warn", "t2f": "refuse", "t2w": "refuse"},
        ),
        (
            "T1 post bolus",
            "",
            "",
            {"t1c": "warn", "t1n": "refuse", "t2f": "refuse", "t2w": "refuse"},
        ),
        (
            "T1 MPRAGE prä KM",
            "",
            "",
            {"t1c": "refuse", "t1n": "accept", "t2f": "refuse", "t2w": "refuse"},
        ),
        (
            "T1 MPRAGE pre Gd",
            "",
            "",
            {"t1c": "refuse", "t1n": "accept", "t2f": "refuse", "t2w": "refuse"},
        ),
        # Bare timing words before another contrast phrase stay bare (preserving contradictions & confirmations)
        (
            "T1 MPRAGE prä nach KM",
            "",
            "",
            {"t1c": "refuse", "t1n": "refuse", "t2f": "refuse", "t2w": "refuse"},
        ),
        (
            "T1 MPRAGE post ohne KM",
            "",
            "",
            {"t1c": "refuse", "t1n": "refuse", "t2f": "refuse", "t2w": "refuse"},
        ),
        (
            "T1 MPRAGE prä ohne KM",
            "",
            "",
            {"t1c": "refuse", "t1n": "accept", "t2f": "refuse", "t2w": "refuse"},
        ),
        (
            "T1 MPRAGE post mit KM",
            "",
            "",
            {"t1c": "accept", "t1n": "refuse", "t2f": "refuse", "t2w": "refuse"},
        ),
        # Existing _OP_RE behaviour preserved
        (
            "T1 MPRAGE prä-OP nach KM",
            "",
            "Gadovist",
            {"t1c": "accept", "t1n": "refuse", "t2f": "refuse", "t2w": "refuse"},
        ),
        # Small point: ASCII fettsattigung / sattigung restored alongside fettsaettigung / saettigung
        (
            "T1 MPRAGE ohne Fettsattigung KM",
            "",
            "",
            {"t1c": "accept", "t1n": "refuse", "t2f": "refuse", "t2w": "refuse"},
        ),
        (
            "T1 MPRAGE Fettsattigung KM",
            "",
            "",
            {"t1c": "accept", "t1n": "refuse", "t2f": "refuse", "t2w": "refuse"},
        ),
        (
            "T1 MPRAGE ohne Fett Sattigung KM",
            "",
            "",
            {"t1c": "accept", "t1n": "refuse", "t2f": "refuse", "t2w": "refuse"},
        ),
    ],
)
def test_r8_bare_timing_and_fettsattigung_all_roles_both_apps(
    desc: str,
    proto: str,
    agent: str,
    expected: dict[str, str],
    monkeypatch,
):
    """Parametrised TDD test for Astra r8 bare-timing rule and ASCII fettsattigung across all 4 roles & both apps."""
    from builder.tests.test_openrecon_webapp_multi_input import _load_recipe_handler

    aurora = _load_recipe_handler("aurora", "aurora", monkeypatch)
    glio = _load_recipe_handler("gliomoda-webapp", "gliomodawebapp", monkeypatch)
    extra: dict[str, Any] = {"SeriesDescription": desc}
    if proto:
        extra["ProtocolName"] = proto
    if agent:
        extra["ContrastBolusAgent"] = agent
    imgs = _meta_images(_volume(200), description=desc, extra_meta=extra)

    for role, exp in expected.items():
        try:
            gw = glio.validate_role_metadata(role, imgs, None, mrd_mod=MRD)
            g_got = "warn" if gw else "accept"
        except ValueError:
            g_got = "refuse"
        assert g_got == exp, (
            f"gliomoda role={role} desc={desc!r} proto={proto!r} agent={agent!r}: "
            f"expected {exp!r}, got {g_got!r}"
        )
        if role == "t1c":
            try:
                _, aw = aurora.validate_t1c_metadata(imgs, None, mrd_mod=MRD)
                a_got = "warn" if aw else "accept"
            except ValueError:
                a_got = "refuse"
            assert a_got == exp, (
                f"aurora desc={desc!r} proto={proto!r} agent={agent!r}: "
                f"expected {exp!r}, got {a_got!r}"
            )

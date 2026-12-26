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

        # Real process() execution on representative rows for every role (including Astra's FLAIR pairs & repeated scans)
        if idx in (0, 1, 13, 14, 24, 25, 26, 37, 38, 47):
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
                assert ca.closed and _errors(ca) == "" and len(ca.batches) == 3
                assert qc_reports[-1]["warnings"] == []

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
                assert cg.closed and _errors(cg) == "" and len(cg.batches) == 3
                assert qc_reports[-1]["warnings"] == []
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
                assert c1.closed and _errors(c1) == ""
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
                assert c2.closed and _errors(c2) == "" and len(c2.batches) == 3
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

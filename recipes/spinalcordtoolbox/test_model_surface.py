import json
from pathlib import Path

import pytest

from sct_model_profile import FULL_TASKS, LITE_TASKS, configure, load_tasks, main
from test_spinalcordtoolbox_openrecon import _load_runtime_helpers_for_test

RECIPE_DIR = Path(__file__).resolve().parent


@pytest.mark.parametrize("profile", ["lite", "full"])
@pytest.mark.parametrize("label_name", ["OpenReconLabel.json", "OpenReconLabel.gpu.json"])
def test_profile_generates_matching_menu_and_runtime(tmp_path, monkeypatch, profile, label_name):
    label = tmp_path / "OpenReconLabel.json"
    label.write_bytes((RECIPE_DIR / label_name).read_bytes())
    gpu = label_name.endswith(".gpu.json")
    if profile == "lite" and gpu:
        with pytest.raises(ValueError, match="CPU-only"):
            configure(profile, label, gpu=gpu)
        return
    configure(profile, label, gpu=gpu)
    tasks = load_tasks(tmp_path / "sct_model_profile.json")
    assert set(tasks) == set(LITE_TASKS if profile == "lite" else FULL_TASKS)
    monkeypatch.setattr("test_spinalcordtoolbox_openrecon.load_tasks", lambda: tasks)
    runtime = _load_runtime_helpers_for_test(
        ["_resolve_requested_analyses", "_supported_analysis_ids"],
        ["SCT_DEEPSEG_TASKS", "SCT_ANALYSIS_REGISTRY", "SCT_ANALYSIS_BUNDLES"],
    )
    metadata = json.loads(label.read_text())
    choices = next(p["values"] for p in metadata["parameters"] if p["id"] == "analysis")
    assert {v["id"] for v in choices} == set(runtime["_supported_analysis_ids"]())
    for choice in choices:
        assert runtime["_resolve_requested_analyses"](choice["id"])
    for excluded in ("sct_deepseg_sc_mouse_t1", "sct_deepseg_gm_mouse_t1", "sct_bundle_mouse_t1"):
        with pytest.raises(ValueError, match="Unsupported SCT analysis"):
            runtime["_resolve_requested_analyses"](excluded)
    if profile == "lite":
        assert metadata["general"]["id"] == "spinalcordtoolboxlite"
        for task in set(FULL_TASKS) - set(LITE_TASKS):
            with pytest.raises(ValueError, match="Unsupported SCT analysis"):
                runtime["_resolve_requested_analyses"](f"sct_deepseg_{task}")
        assert runtime["_resolve_requested_analyses"]("sct_bundle_t2s_gm") == (
            "sct_deepseg_spinalcord", "sct_deepseg_graymatter",
        )


def test_installer_uses_profile_tasks(monkeypatch):
    calls = []
    monkeypatch.setattr("sys.argv", ["sct_model_profile.py", "lite", "--install"])
    monkeypatch.setattr("sct_model_profile.subprocess.run", lambda argv, check: calls.append(argv))
    main()
    assert calls == [["sct_deepseg", task, "-install"] for task in LITE_TASKS]


def test_lite_menu_is_available_to_openrecon_packaging(tmp_path):
    from tools.sync_openrecon import prepare_recipe

    generated = tmp_path / "OpenReconLabel.json"
    generated.write_bytes((RECIPE_DIR / "OpenReconLabel.json").read_bytes())
    configure("lite", generated)
    target = tmp_path / "openrecon"
    result = prepare_recipe(
        RECIPE_DIR.parents[1], target, "spinalcordtoolbox", "7.4.0", variant="lite",
    )
    assert result is not None
    packaged = target / "recipes/spinalcordtoolbox_lite/OpenReconLabel.json"
    assert json.loads(packaged.read_text()) == json.loads(generated.read_text())


def test_lite_gpu_rejected_before_install(monkeypatch):
    monkeypatch.setattr("sys.argv", ["sct_model_profile.py", "lite", "--gpu", "--install"])
    monkeypatch.setattr("sct_model_profile.subprocess.run", lambda *a, **kw: pytest.fail("installer ran"))
    with pytest.raises(SystemExit):
        main()


def test_missing_manifest_fails_closed(tmp_path):
    with pytest.raises(FileNotFoundError):
        load_tasks(tmp_path / "sct_model_profile.json")


@pytest.mark.parametrize("contents", ["not json", '{"profile": "unknown"}', '{}'])
def test_invalid_manifest_fails_closed(tmp_path, contents):
    path = tmp_path / "sct_model_profile.json"
    path.write_text(contents)
    with pytest.raises((ValueError, KeyError)):
        load_tasks(path)


def test_patch_sct_aarch64_handles_sct_74_python311(tmp_path):
    from patch_sct_aarch64 import (
        _read_pinned_versions,
        patch_check_dependencies,
        patch_install_sct,
        patch_requirements_freeze,
    )

    install_sct = tmp_path / "install_sct"
    install_sct.write_text(
        'case $OS in\n'
        'linux)\n'
        '  MINIFORGE_ARTIFACT="Miniforge3-Linux-x86_64.sh"\n'
        '  ;;\n'
        'esac\n'
        'download "$TMP_DIR/miniforge.sh" "${MINIFORGE_DEPOT_BASE_URL}/${MINIFORGE_ARTIFACT}"\n'
        'if [[ $OS == linux ]]; then\n'
        '  python/bin/conda create -y -p "$SCT_DIR/$PYTHON_DIR/envs/venv_sct" -c conda-forge python=3.11 libstdcxx-ng libffi xorg-libxinerama\n'
        'fi\n'
        'SYSTEM_VERSION_COMPAT=0 python/envs/venv_sct/bin/pip install -r "$REQUIREMENTS_FILE" --ignore-installed certifi &&\n',
        encoding="utf-8",
    )
    req_freeze = tmp_path / "requirements-freeze.txt"
    req_freeze.write_text(
        "numpy==1.26.4\n"
        "protobuf==7.36.2\n"
        "flatbuffers==25.12.19\n"
        "PyQt5==5.15.11\n"
        "PyQt5-Qt5==5.15.2\n"
        "PyQt5_sip==12.20.1\n"
        "onnxruntime==1.21.1\n"
        "ultralytics==8.4.227\n",
        encoding="utf-8",
    )
    check_deps = tmp_path / "sct_check_dependencies.py"
    check_deps.write_text(
        'gpu_torch_installed = ("+cpu" not in __torch_version__) and not sys.platform.startswith(\'darwin\')\n'
        '    if sys.platform.startswith(\'win32\'):\n'
        '        print_line("Skipping PropSeg compatibility check ")\n',
        encoding="utf-8",
    )

    pins = _read_pinned_versions(req_freeze, frozenset({"numpy", "protobuf", "flatbuffers"}))
    patch_install_sct(install_sct, pins)
    patch_requirements_freeze(req_freeze)
    patch_check_dependencies(check_deps)

    patched_install = install_sct.read_text(encoding="utf-8")
    assert 'MINIFORGE_ARTIFACT="Miniforge3-Linux-aarch64.sh"' in patched_install
    assert 'cp "${MINIFORGE_INSTALLER:?MINIFORGE_INSTALLER must be set}" "$TMP_DIR/miniforge.sh"' in patched_install
    assert (
        'python=3.11 libstdcxx-ng libffi xorg-libxinerama '
        'pyqt=5.15.11 numpy=1.26.4 protobuf=7.36.2 python-flatbuffers=25.12.19 "onnxruntime=1.29.0=*_cpu"'
    ) in patched_install
    assert "--ignore-installed certifi" not in patched_install

    patched_req = req_freeze.read_text(encoding="utf-8")
    assert "PyQt5" not in patched_req
    assert "onnxruntime" not in patched_req
    assert "ultralytics==8.4.227" in patched_req

    patched_check = check_deps.read_text(encoding="utf-8")
    assert "torch.version.cuda is not None" in patched_check
    assert "platform.machine() in ('aarch64', 'arm64')" in patched_check


def test_verify_sct_models_lite_allows_sc_crop_and_nvidia_ml_py(tmp_path, monkeypatch):
    import sys
    import types

    import verify_sct_models

    sct_dir = tmp_path / "sct"
    deepseg_dir = sct_dir / "data/deepseg_models"
    pam50 = sct_dir / "data/PAM50/template"
    pam50.mkdir(parents=True)
    for name in ("PAM50_t2.nii.gz", "PAM50_cord.nii.gz", "PAM50_levels.nii.gz"):
        (pam50 / name).write_text("ok")

    task_models = {task: [f"model_{task}"] for task in LITE_TASKS}
    for model_list in task_models.values():
        for model in model_list:
            (deepseg_dir / model).mkdir(parents=True)

    crop_model = deepseg_dir / "model_detect_canal_sc_r20261113/model_detect_canal_sc.pt"
    crop_model.parent.mkdir(parents=True)
    crop_model.write_text("weights")

    profile_path = tmp_path / "sct_model_profile.json"
    profile_path.write_text(json.dumps({"profile": "lite"}))

    fake_torch = types.SimpleNamespace(version=types.SimpleNamespace(cuda=None, hip=None))
    fake_models = types.SimpleNamespace(
        TASKS={task: {"models": model_list} for task, model_list in task_models.items()},
        folder=lambda name: str(deepseg_dir / name),
        find_model_folder_paths=lambda path: [path] if Path(path).is_dir() else [],
        is_valid=lambda paths: bool(paths),
        is_cropped_model=lambda name: name == "model_spinalcord",
    )
    fake_crop = types.SimpleNamespace(MODEL_PATH=str(crop_model))
    fake_download = types.SimpleNamespace(DATASET_DICT={})
    fake_deepseg = types.ModuleType("spinalcordtoolbox.deepseg")
    fake_deepseg.models = fake_models
    fake_deepseg.crop = fake_crop
    fake_sct = types.ModuleType("spinalcordtoolbox")
    fake_sct.deepseg = fake_deepseg
    fake_sct.download = fake_download

    monkeypatch.setitem(sys.modules, "torch", fake_torch)
    monkeypatch.setitem(sys.modules, "spinalcordtoolbox", fake_sct)
    monkeypatch.setitem(sys.modules, "spinalcordtoolbox.deepseg", fake_deepseg)
    monkeypatch.setitem(sys.modules, "spinalcordtoolbox.deepseg.models", fake_models)
    monkeypatch.setitem(sys.modules, "spinalcordtoolbox.deepseg.crop", fake_crop)
    monkeypatch.setitem(sys.modules, "spinalcordtoolbox.download", fake_download)
    monkeypatch.setenv("SCT_DIR", str(sct_dir))
    monkeypatch.setattr(verify_sct_models, "PROFILE_PATH", profile_path)
    monkeypatch.setattr(verify_sct_models, "load_tasks", lambda: LITE_TASKS)
    monkeypatch.setattr(sys, "argv", ["verify_sct_models.py"])

    def fake_dists(names):
        return [types.SimpleNamespace(metadata={"Name": n}) for n in names]

    # Passes with nvidia-ml-py and sc-crop detector directory present
    monkeypatch.setattr(verify_sct_models, "distributions", lambda: fake_dists(["numpy", "nvidia-ml-py"]))
    verify_sct_models.main()

    # Rejects real CUDA/GPU packages
    monkeypatch.setattr(
        verify_sct_models,
        "distributions",
        lambda: fake_dists(["numpy", "nvidia-ml-py", "nvidia-cuda-runtime-cu12"]),
    )
    with pytest.raises(AssertionError, match="GPU packages installed"):
        verify_sct_models.main()

    # Rejects unexpected deepseg model directories
    monkeypatch.setattr(verify_sct_models, "distributions", lambda: fake_dists(["numpy", "nvidia-ml-py"]))
    extra_dir = deepseg_dir / "model_unexpected"
    extra_dir.mkdir()
    with pytest.raises(AssertionError, match="Unexpected deepseg model directories"):
        verify_sct_models.main()
    extra_dir.rmdir()

    # Rejects missing sc-crop detector file
    crop_model.unlink()
    with pytest.raises(AssertionError, match="Missing sc-crop detector model"):
        verify_sct_models.main()

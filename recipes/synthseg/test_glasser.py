import importlib.util
from pathlib import Path

import nibabel as nib
import numpy as np
import pytest

spec = importlib.util.spec_from_file_location('glasser', Path(__file__).with_name('glasser.py'))
glasser = importlib.util.module_from_spec(spec)
spec.loader.exec_module(glasser)


def _save(path, data, affine):
    image = nib.Nifti1Image(data, affine)
    image.set_qform(affine, 1)
    sform = affine.copy()
    image.set_sform(sform, 4)
    nib.save(image, path)
    return image


def test_preparation_uses_full_physical_x_and_builds_tissue_reference(tmp_path):
    affine = np.eye(4)
    affine[0] = [0, -2, 0, 2]
    affine[1] = [1, 0, 0, 0]
    labels = np.ones((2, 3, 2), dtype=np.int16)
    gm = np.full((2, 3, 2), 0.5, dtype=np.float32)
    wm = np.full((2, 3, 2), 0.25, dtype=np.float32)
    mask = np.ones((2, 3, 2), dtype=np.int16)
    mask[0, 0, 0] = 0
    _save(tmp_path / 'atlas.nii.gz', labels, affine)
    _save(tmp_path / 'gm.nii.gz', gm, affine)
    _save(tmp_path / 'wm.nii.gz', wm, affine)
    _save(tmp_path / 'mask.nii.gz', mask, affine)
    names = tmp_path / 'names.txt'
    names.write_text(''.join(f'{index} L_Parcel{index}_ROI\n' for index in range(1, 181)))
    glasser.prepare(
        tmp_path / 'atlas.nii.gz', names,
        tmp_path / 'gm.nii.gz', tmp_path / 'wm.nii.gz',
        tmp_path / 'mask.nii.gz', tmp_path / 'prepared',
    )
    output = nib.load(tmp_path / 'prepared/atlas.nii.gz').get_fdata()
    assert np.all(output[:, 0, :] == 181)
    assert np.all(output[:, 1:, :] == 1)
    assert '181 R_Parcel1_ROI' in (tmp_path / 'prepared/labels.txt').read_text()
    tissue_ref = nib.load(tmp_path / 'prepared/tissue.nii.gz').get_fdata()
    assert tissue_ref[0, 0, 0] == 0.0
    np.testing.assert_allclose(tissue_ref[1, 1, 1], 2.0 * 0.5 + 3.0 * 0.25)


def test_complete_cortex_enforces_hemispheres_anisotropy_and_distance_cap():
    tissue = np.zeros((10, 4, 4), dtype=np.int16)
    tissue[0:5, 1, 1] = 3    # left cortex
    tissue[5:10, 1, 1] = 42  # right cortex
    tissue[0, 0, 0] = 2      # white matter (must stay 0)

    warped = np.zeros_like(tissue)
    warped[0, 1, 1] = 7      # left parcel at x=0
    warped[4, 1, 1] = 189    # wrong-side (right) parcel sitting on left cortex
    warped[5, 1, 1] = 189    # right parcel at x=5
    warped[0, 0, 0] = 7      # extracortical seed (must be masked out)

    # Anisotropic spacing: 2.0 mm along axis 0, so x=1 is 2 mm from x=0, x=2 is 4 mm.
    completed, stats = glasser.complete_cortex(
        warped, tissue, zooms=(2.0, 1.0, 1.0), max_fill_mm=3.0,
    )
    assert completed[0, 0, 0] == 0
    # Left cortex: x=0 direct hit, x=1 filled (2 mm <= 3 mm), x=2..4 beyond 3 mm stay 0
    # (and x=4 is NOT given wrong-side label 189!).
    assert list(completed[0:5, 1, 1]) == [7, 7, 0, 0, 0]
    # Right cortex: x=5 direct hit, x=6 filled (2 mm <= 3 mm), x=7..9 stay 0.
    assert list(completed[5:10, 1, 1]) == [189, 189, 0, 0, 0]
    assert stats['raw_coverage'] == pytest.approx(0.2)
    assert stats['filled_coverage'] == pytest.approx(0.4)


def test_complete_cortex_accepts_desikan_labels_and_rejects_missing_hemisphere():
    tissue = np.zeros((4, 4, 4), dtype=np.int16)
    tissue[1, 1, 1] = 1001
    tissue[2, 1, 1] = 2001
    warped = np.zeros_like(tissue)
    warped[1, 1, 1] = 12
    with pytest.raises(ValueError, match='no right-hemisphere parcels'):
        glasser.complete_cortex(warped, tissue, zooms=(1.0, 1.0, 1.0))


@pytest.mark.parametrize('use_desikan', [False, True])
def test_real_registration_aligns_scaled_and_shifted_bilateral_phantom(tmp_path, use_desikan):
    pytest.importorskip('ants')

    shape = (48, 48, 48)
    grid = np.indices(shape).astype(float)
    x, y, z = grid

    def make_brain(center, radii):
        cx, cy, cz = center
        rx, ry, rz = radii
        r2 = ((x - cx) / rx) ** 2 + ((y - cy) / ry) ** 2 + ((z - cz) / rz) ** 2
        wm = r2 < 0.62
        cortex = (r2 >= 0.62) & (r2 < 1.0)
        brain = r2 < 1.0
        return brain, wm, cortex

    angle = 0.22
    affine = np.array([
        [np.cos(angle), -1.2 * np.sin(angle), 0, -24],
        [np.sin(angle), 1.2 * np.cos(angle), 0, -28],
        [0, 0, 1.5, -36],
        [0, 0, 0, 1],
    ])
    t_brain, t_wm, t_cortex = make_brain((24, 24, 24), (13, 12, 11))
    t_tissue = (2.0 * t_cortex + 3.0 * t_wm).astype(np.float32)
    t_labels = np.where(
        t_cortex,
        np.where(x < 24, np.where(z < 24, 7, 15), np.where(z < 24, 187, 195)),
        0,
    ).astype(np.int16)

    assets = tmp_path / 'assets'
    assets.mkdir()
    _save(assets / 'tissue.nii.gz', t_tissue, affine)
    _save(assets / 'mask.nii.gz', t_brain.astype(np.int16), affine)
    _save(assets / 'atlas.nii.gz', t_labels, affine)

    # Larger, translated subject brain (the failure mode that masked affine missed).
    s_brain, s_wm, s_cortex = make_brain((26, 22, 27), (15.5, 14.0, 13.0))
    scan = np.where(s_brain, 50.0, 0.0).astype(np.float32)  # flat intensity: tests contrast-agnosticism
    source = _save(tmp_path / 'scan.nii.gz', scan, affine)
    distinct_qform = affine.copy()
    distinct_qform[0, 3] += 0.25
    source.set_qform(distinct_qform, 1)
    nib.save(source, tmp_path / 'scan.nii.gz')

    seg = np.zeros(shape, dtype=np.int16)
    seg[s_wm & (x < 26)] = 2
    seg[s_wm & (x >= 26)] = 41
    left_label = 1001 if use_desikan else 3
    right_label = 2001 if use_desikan else 42
    seg[s_cortex & (x < 26)] = left_label
    seg[s_cortex & (x >= 26)] = right_label
    _save(tmp_path / 'seg.nii.gz', seg, affine)

    output_path = tmp_path / 'registered.nii.gz'
    glasser.register_glasser(
        tmp_path / 'scan.nii.gz', tmp_path / 'seg.nii.gz', output_path,
        threads=2, assets_dir=assets,
    )
    output = nib.load(output_path)
    actual = np.asarray(output.dataobj)
    assert actual.dtype == np.int16
    assert set(np.unique(actual)) == {0, 7, 15, 187, 195}
    assert not np.any(actual[~s_cortex])
    assert not np.any((actual > 180) & s_cortex & (x < 26))
    assert not np.any((actual > 0) & (actual <= 180) & s_cortex & (x >= 26))
    coverage = np.count_nonzero(actual[s_cortex]) / np.count_nonzero(s_cortex)
    assert coverage >= 0.95
    # Verify superior rim (z >= 35) is covered, not dropped.
    superior = s_cortex & (z >= 35)
    assert np.count_nonzero(actual[superior]) / np.count_nonzero(superior) >= 0.85
    np.testing.assert_array_equal(output.affine, source.affine)
    np.testing.assert_array_equal(output.get_qform(), source.get_qform())
    np.testing.assert_array_equal(output.get_sform(), source.get_sform())
    assert int(output.header['sform_code']) == 4
    assert int(output.header['qform_code']) == 1


def test_failed_registration_does_not_create_output(tmp_path):
    pytest.importorskip('ants')
    affine = np.eye(4)
    _save(tmp_path / 'scan.nii.gz', np.ones((4, 4, 4), np.float32), affine)
    other = affine.copy()
    other[0, 3] = 4
    _save(tmp_path / 'seg.nii.gz', np.full((4, 4, 4), 3, np.int16), other)
    with pytest.raises(ValueError, match='exact scan grid'):
        glasser._register(tmp_path / 'scan.nii.gz', tmp_path / 'seg.nii.gz', tmp_path / 'failed.nii.gz', tmp_path)
    assert not (tmp_path / 'failed.nii.gz').exists()

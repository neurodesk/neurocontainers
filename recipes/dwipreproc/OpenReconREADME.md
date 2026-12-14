# dwipreproc OpenRecon Package

OpenRecon image-to-image DWI preprocessing application combining **MRtrix3**, **FSL** (`topup`, `eddy_cpu`, `eddy_quad`, `bet`, `fslmaths`, `fslmerge`, `fslroi`), and **ANTs** (`N4BiasFieldCorrection`), based on Sjoerd Vos's DWI preprocessing workflow.

> **Research use only.** Not cleared for clinical or diagnostic use.

## Dynamic Magnitude vs. Complex Denoising

The server buffers all incoming reconstructed MRD images for the transaction and automatically selects the denoising pipeline:

| Received input series | Selected denoising path |
| --- | --- |
| AP magnitude + PA (reverse-PE) magnitude | **Magnitude-only MP-PCA denoising** (`mrconvert` -> `dwidenoise`) on both acquisitions |
| AP magnitude + PA magnitude + complete AP phase + complete PA phase | **Complex MP-PCA denoising** (`mrcalc mag phase pi 4096 -div -mult -polar` -> `dwidenoise -noise` -> `mrcalc -abs`) on both acquisitions |
| Phase present for only one polarity or missing slices/volumes | Rejected with an actionable incomplete-phase error |
| AP only (missing reverse-PE PA) | Rejected in full OpenRecon mode (supported with `--stop-after denoise` in the standalone CLI) |

## Pipeline Stages

1. **Dynamic denoising** (MRtrix3 `dwidenoise` - magnitude or complex)
2. **Gibbs ringing removal** (MRtrix3 `mrdegibbs`) + FSL gradient reattachment
3. **Susceptibility distortion correction** (FSL `topup` using `b02b0_1.cnf`)
4. **Eddy current & motion correction** (FSL `eddy_cpu diffusion --data_is_shelled --repol`)
5. **Eddy QC & post-eddy dilated brain masking** (`bet`, `eddy_quad`, `fslmaths`)
6. **N4 bias-field correction** (MRtrix3 `dwibiascorrect ants` with ANTs `N4BiasFieldCorrection`)
7. **Final brain mask & median b=0 extraction** (`dwi2mask`, 2D morphological fill, `mrmath median`)
8. **DTI fitting & metrics** (`dwi2tensor`, `tensor2metric` -> FA, MD/ADC, FA-modulated DEC)
9. **SSST-CSD estimation** (`dwi2response tax`, `dwi2fod csd`)

## Acquisition Parameter Profiles (`peprofile`)

- `reference` *(default)*: Uses `0 1 0 0.050` (AP) and `0 -1 0 0.050` (PA) to match the offline reference workflow exactly. Any discrepancy against incoming MRD metadata is recorded in `OpenReconMetadataPEDiscrepancy`.
- `metadata`: Derives acquisition rows directly from `PhaseEncodingDirection` and `TotalReadoutTime` (or `EffectiveEchoSpacing * (ReconMatrixPE - 1)`).

## Scanner Outputs

| Product | Preferred Series Index | MRD Encoding | Default |
| --- | --- | --- | --- |
| FA (`DWI_FA`) | 100 | `uint16`, scale `10,000` (`RescaleSlope = 1e-4`) | On |
| MD (`DWI_MD`) | 101 | `int16`, scale `1,000,000` mm^2/s (`RescaleSlope = 1e-6`) | On |
| Median b=0 (`DWI_B0`) | 102 | `uint16`, series-wide linear rescale | On |
| Brain mask (`DWI_MASK`) | 103 | `uint16`, binary `{0, 1}` | On |
| Preprocessed DWI (`DWI_PREPROC`) | 104 | `uint16`, series-wide rescale + rotated b-vectors | Off |
| DEC components (`DWI_DEC_X/Y/Z`) | 105-107 | Three `int16` series, scale `10,000` | Off |

All derived series preserve native AP slice geometry (`Keep_image_geometry = 1`) and include `openrecon_metadata` provenance tags.

## Standalone CLI

```bash
# Magnitude-only mode
dwipreproc -dmri AP.nii.gz -rgpm PA.nii.gz -o /path/to/out_magn

# Complex (magnitude + phase) mode
dwipreproc -dmri AP.nii.gz -dmri_ph AP_ph.nii.gz -rgpm PA.nii.gz -rgpm_ph PA_ph.nii.gz -o /path/to/out_cx
```

## Minimal FSL Conda Lock Maintenance

The image installs a minimal CPU-only FSL 6.0.7.24 environment (`fsl-base`, `fsl-avwutils`, `fsl-bet2`, `fsl-topup`, `fsl-eddy`, `fsl-eddy_qc`, `fsl-fdt`, `fsl-libvis`, `fslpy`) via an explicit SHA-256 Conda lock (`fsl-explicit`) without CUDA, FSLeyes, or atlases. Refresh the entire lock together when upgrading FSL and re-run both magnitude-only and complex equivalence verification.

## Licensing & Attribution

- Workflow design credited to Sjoerd Vos (`dMRI_preproc_OpenRecon.sh`).
- Bundles MRtrix3 (MPL-2.0), ANTs (Apache-2.0), FSL components (FSL Licence - non-commercial terms apply; see `/opt/fsl` notices), ISMRMRD, and `python-ismrmrd-server` (MIT).

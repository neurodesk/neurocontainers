# dwipreproc OpenRecon Package

OpenRecon image-to-image DWI preprocessing application combining **MRtrix3**, **FSL** (`topup`, `eddy_cpu`, `eddy_quad`, `bet`, `fslmaths`, `fslmerge`, `fslroi`), and **ANTs** (`N4BiasFieldCorrection`), based on Sjoerd Vos's DWI preprocessing workflow.

> **Research use only.** Not cleared for clinical or diagnostic use.

## Dynamic Magnitude vs. Complex Denoising & Single-PE Fallback

The server buffers all incoming reconstructed MRD images for the transaction and automatically selects both the denoising path and dual-PE vs. single-PE mode:

| Received input series | Selected path |
| --- | --- |
| AP magnitude + PA (reverse-PE) magnitude | **Dual-PE magnitude-only MP-PCA denoising** (`mrconvert` -> `dwidenoise`) + `topup` + `eddy --topup` |
| AP magnitude + PA magnitude + complete AP phase + complete PA phase | **Dual-PE complex MP-PCA denoising** (`mrcalc mag phase pi 4096 -div -mult -polar` -> `dwidenoise -noise` -> `mrcalc -abs`) + `topup` + `eddy --topup` |
| Single-PE magnitude only (no reverse-PE PA) | **Single-PE fallback**: magnitude-only MP-PCA denoising -> `mrdegibbs` -> skip `topup` -> mean b=0 `bet` mask -> `eddy` (without `--topup`) -> N4 bias, DTI, CSD |
| Single-PE magnitude + matching phase (no reverse-PE PA) | **Single-PE fallback**: complex MP-PCA denoising -> `mrdegibbs` -> skip `topup` -> mean b=0 `bet` mask -> `eddy` (without `--topup`) -> N4 bias, DTI, CSD |
| Dual-PE with phase present for only one polarity or missing slices/volumes | Rejected with an actionable incomplete-phase error |

Siemens inline derived maps (`ADC`, `TRACEW`, `EXP`, `ColFA`, `TENSOR`, `FA`) are skipped automatically when source DWI series are present.

Phase series classification follows QSMxT's scanner-tested precedence (`IMTYPE_PHASE`, then `ComplexImageComponent` / `ImageTypeValue3` / `ImageType` / `_Pha` series name, then `IMTYPE_MAGNITUDE`). Phase scaling auto-detects both unsigned 12-bit Siemens phase (`0..4095`, 4096 counts per `2*pi`, matching QSMxT) and signed Siemens ICE phase (`-4096..+4096`, `4096 = pi`, matching `b0mapromeo`), as well as wrapped radians.

## Pipeline Stages

1. **Dynamic denoising** (MRtrix3 `dwidenoise` - magnitude or complex)
2. **Gibbs ringing removal** (MRtrix3 `mrdegibbs`) + FSL gradient reattachment
3. **Susceptibility distortion correction** (FSL `topup` using `b02b0_1.cnf`; skipped automatically in single-PE fallback)
4. **Eddy current & motion correction** (FSL `eddy_cpu diffusion --data_is_shelled --repol`, with `--topup` in dual-PE mode or mean b=0 `bet` mask without `--topup` in single-PE mode)
5. **Eddy QC & post-eddy dilated brain masking** (`bet`, `eddy_quad`, `fslmaths`)
6. **N4 bias-field correction** (MRtrix3 `dwibiascorrect ants` with ANTs `N4BiasFieldCorrection`)
7. **Final brain mask & median b=0 extraction** (`dwi2mask`, 2D morphological fill, `mrmath median`)
8. **DTI fitting & metrics** (`dwi2tensor`, `tensor2metric` -> FA, MD/ADC, FA-modulated DEC)
9. **SSST-CSD estimation** (`dwi2response tax`, `dwi2fod csd`)

## Acquisition Parameter Profiles (`peprofile`)

- `reference` *(default)*: Auto dual/single PE using `0 1 0 0.050` (AP) and `0 -1 0 0.050` (PA) to match the offline reference workflow exactly. Any discrepancy against incoming MRD metadata is recorded in `OpenReconMetadataPEDiscrepancy`.
- `metadata`: Auto dual/single PE deriving acquisition rows directly from `PhaseEncodingDirection` and `TotalReadoutTime` (or `EffectiveEchoSpacing * (ReconMatrixPE - 1)`).
- `reference_single` / `metadata_single`: Force single-PE mode (skip `topup` even if reverse-PE data are present).

## Diagnostics & Logging

Every OpenRecon run writes a PHI-free diagnostic summary to both `/tmp/python-ismrmrd-server.log` and `OpenRecon.utr` before validation/assembly, including incoming series indices, MRD counters, geometry vectors, pixel distributions (`min/p1/p50/p99/max`), whitelisted `IceMiniHead` diffusion/PE tags, resolved phase scaling, selected PE/denoising modes, per-stage elapsed times, and output quantization ranges/clipped counts.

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

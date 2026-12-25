# DSC MRI OpenRecon Adapter

Computes brain perfusion maps (relative CBV, CBF, MTT, Tmax and TTP) from
dynamic susceptibility contrast images inline on Siemens scanners. For
research use only.

**Input:** one single-echo T2*-weighted dynamic series with at least 12
dynamics, starting before contrast arrival. The images are combined on their
original slices and must share one grid. The reconstruction stops with an
error, and still returns the originals, when timing it needs is missing or
images do not belong together.

## Parameters

| Parameter | Type | Default | Description |
| --- | --- | --- | --- |
| `config` | choice | `dscmri` | Selects this reconstruction |
| `sendoriginal` | boolean | `true` | Returns the original images first |
| `tems` | double | `0.0` | Echo time (ms). 0 reads it from the protocol. |
| `trsec` | double | `0.0` | Time between dynamics (s). 0 measures it from the acquisition times. |
| `deconvolution` | choice | `oSVD` | Deconvolution. Singular value decomposition variant. Choices: `oSVD` (Oscillation index (oSVD)), `cSVD` (Block-circulant (cSVD)), `sSVD` (Standard (sSVD)). |
| `leakage` | choice | `bsw` | Leakage correction. Boxerman-Schmainda-Weisskoff correction of blood volume. Choices: `bsw` (Boxerman-Schmainda-Weisskoff), `none` (None). |
| `aifvoxels` | int | `8` | Arterial input voxels. Voxels averaged for the automatic arterial input. |
| `mask` | double | `20.0` | Foreground threshold (%). Voxels below this percentage of the 95th baseline percentile are set to 0. |

## Output

The original images are returned first, then these series on the slices of the
first image set. Pixel values convert to the unit with the DICOM rescale slope
and intercept. Values outside the range are set to its limit and counted in the
series comment metadata. Voxels without a valid fit are 0.

| Series suffix | ImageType value | Unit | Range | Returned |
| --- | --- | --- | --- | --- |
| `_rCBV` | `OR_RCBV` | mL/(100.g) | 0 to 409.5 | always |
| `_rCBV_norm` | `OR_RCBV_NORM` | 1 | 0 to 20.475 | always |
| `_rCBF` | `OR_RCBF` | mL/(100.g)/min | 0 to 2047.5 | always |
| `_MTT` | `OR_MTT` | s | 0 to 102.375 | always |
| `_Tmax` | `OR_TMAX` | s | 0 to 102.375 | always |
| `_TTP` | `OR_TTP` | s | scaled to the data | always |
| `_K2` | `OR_DSC_K2` | s-1 | -0.2047 to 0.2047 | some modes |

## Limits

- Blood volume and flow are relative. Review the maps with the automatic
  arterial input in mind.
- Validated with research datasets replayed through the MRD server, not on a
  scanner.

`OpenReconLabel.json` is generated from `openrecon_profile.json`:

```bash
python3 workflows/openrecon_webapp.py render-label recipes/dsc-mri/openrecon_profile.json --write
```

# Myelin Water Imaging OpenRecon Adapter

Computes myelin water fraction maps from multi-echo T2-weighted images inline
on Siemens scanners. For research use only.

**Input:** one multi-echo spin-echo or GRASE series with evenly spaced echoes.
The images are combined on their original slices and must share one grid. The
reconstruction stops with an error, and still returns the originals, when
timing it needs is missing or images do not belong together.

## Parameters

| Parameter | Type | Default | Description |
| --- | --- | --- | --- |
| `config` | choice | `myelinwater` | Selects this reconstruction |
| `sendoriginal` | boolean | `true` | Returns the original images first |
| `echospacing` | double | `0.0` | Echo spacing (ms). 0 reads it from the protocol. The first echo time must equal the echo spacing. |
| `model` | choice | `epg` | Signal model. The extended phase graph corrects stimulated echoes. Choices: `epg` (Extended phase graph), `exponential` (Pure exponential). |
| `regularization` | choice | `chi2` | Regularization. Smoothing of the T2 distribution. Choices: `chi2` (Chi-squared), `lcurve` (L-curve), `none` (None). |
| `t1` | double | `1000.0` | Tissue T1 (ms). One value for all voxels, used by the extended phase graph. |
| `mask` | double | `10.0` | Foreground threshold (%). Voxels below this percentage of the largest first-echo signal are set to 0. |

## Output

The original images are returned first, then these series on the slices of the
first image set. Pixel values convert to the unit with the DICOM rescale slope
and intercept. Values outside the range are set to its limit and counted in the
series comment metadata. Voxels without a valid fit are 0.

| Series suffix | ImageType value | Unit | Range | Returned |
| --- | --- | --- | --- | --- |
| `_MWF` | `OR_MWF` | % | 0 to 102.375 | always |
| `_IE_T2` | `OR_IE_T2` | ms | 0 to 1023.75 | always |
| `_refocusing` | `OR_REFOC` | deg | 0 to 204.75 | some modes |

## Limits

- Voxels outside the brain are fitted too.
- Validated with research datasets replayed through the MRD server, not on a
  scanner.

`OpenReconLabel.json` is generated from `openrecon_profile.json`:

```bash
python3 workflows/openrecon_webapp.py render-label recipes/myelin-water/openrecon_profile.json --write
```

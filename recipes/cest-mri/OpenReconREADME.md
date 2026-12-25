# CEST MRI OpenRecon Adapter

Computes B0-corrected CEST asymmetry or Lorentzian pool maps from a Z-spectrum
inline on Siemens scanners. For research use only.

**Input:** one series with an image set per saturation offset, including an
unsaturated reference. The images are combined on their original slices and
must share one grid. The reconstruction stops with an error, and still returns
the originals, when timing it needs is missing or images do not belong
together.

## Parameters

| Parameter | Type | Default | Description |
| --- | --- | --- | --- |
| `config` | choice | `cestmri` | Selects this reconstruction |
| `sendoriginal` | boolean | `true` | Returns the original images first |
| `offsets` | string | `auto` | Saturation offsets (ppm). Comma-separated, one per image set in acquisition order, including the unsaturated reference. The protocol header does not hold them, so enter them unless the sequence writes SaturationOffsetPpm metadata. |
| `analysis` | choice | `asymmetry` | Analysis. Asymmetry at the target offset, or a multi-pool Lorentzian fit. Choices: `asymmetry` (MTR asymmetry), `lorentzian` (Lorentzian pools). |
| `target` | double | `3.5` | Target offset (ppm). 3.5 ppm for amide proton transfer. |
| `m0offset` | double | `200.0` | Reference offset limit (ppm). Image sets saturated at least this far from water are used as the unsaturated reference. |
| `pools` | choice | `4pool` | Lorentzian pools. The 4-pool model needs offsets of 20 ppm or more. Choices: `4pool` (Water, amide, Overhauser, MT), `3pool` (Water, amide, Overhauser). |
| `mask` | double | `20.0` | Foreground threshold (%). Voxels below this percentage of the largest reference signal are set to 0. |

## Output

The original images are returned first, then these series on the slices of the
first image set. Pixel values convert to the unit with the DICOM rescale slope
and intercept. Values outside the range are set to its limit and counted in the
series comment metadata. Voxels without a valid fit are 0.

| Series suffix | ImageType value | Unit | Range | Returned |
| --- | --- | --- | --- | --- |
| `_MTRasym` | `OR_MTRASYM` | % | -51.175 to 51.175 | always |
| `_CEST_B0` | `OR_CEST_B0` | [ppm] | -10.235 to 10.235 | always |
| `_MTRrex` | `OR_MTRREX` | % | -102.375 to 102.375 | some modes |
| `_CEST_amide` | `OR_CEST_AMIDE` | % | 0 to 102.375 | some modes |
| `_CEST_NOE` | `OR_CEST_NOE` | % | 0 to 102.375 | some modes |
| `_CEST_MT` | `OR_CEST_MT` | % | 0 to 102.375 | some modes |

## Limits

- Enter the saturation offsets in acquisition order, unless the sequence
  writes them to the image metadata.
- Validated with research datasets replayed through the MRD server, not on a
  scanner.

`OpenReconLabel.json` is generated from `openrecon_profile.json`:

```bash
python3 workflows/openrecon_webapp.py render-label recipes/cest-mri/openrecon_profile.json --write
```

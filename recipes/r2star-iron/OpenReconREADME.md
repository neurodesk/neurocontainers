# R2* and Iron Mapping OpenRecon Adapter

Computes R2* and T2* maps, and optionally liver iron concentration, from
multi-echo gradient-echo images inline on Siemens scanners. For research use
only.

**Input:** one multi-echo gradient-echo magnitude series with at least 3
echoes, in phase for liver. The images are combined on their original slices
and must share one grid. The reconstruction stops with an error, and still
returns the originals, when timing it needs is missing or images do not belong
together.

## Parameters

| Parameter | Type | Default | Description |
| --- | --- | --- | --- |
| `config` | choice | `r2stariron` | Selects this reconstruction |
| `sendoriginal` | boolean | `true` | Returns the original images first |
| `echotimes` | string | `auto` | Echo times (ms). Comma-separated, one per echo in acquisition order. 'auto' reads it from the images or the protocol. |
| `model` | choice | `mono_exp` | Decay model. Offset, squared-exponential and truncation models account for the noise floor at high iron. Choices: `mono_exp` (Mono-exponential), `sqexp` (Squared exponential (noise floor)), `offset` (Exponential plus offset), `truncation` (Truncation), `wls_loglin` (Weighted log-linear). |
| `liccalibration` | choice | `none` | Liver iron calibration. Adds a liver iron concentration map. Choose the calibration of the scanner's field strength. Choices: `none` (None), `hernando_2023_15t` (Hernando 2023, 1.5 T), `hernando_2023_289t` (Hernando 2023, 2.89 T), `hernando_2023_30t` (Hernando 2023, 3.0 T), `wood_2005_15t` (Wood 2005, 1.5 T), `hankins_2009_15t` (Hankins 2009, 1.5 T), `garbowski_2014_15t` (Garbowski 2014, 1.5 T). |
| `mask` | double | `8.0` | Foreground threshold (%). Voxels below this percentage of the 99th percentile of the first echo are set to 0. |
| `minr2` | double | `0.0` | Minimum fit R2. Voxels with a poorer fit are set to 0. |

## Output

The original images are returned first, then these series on the slices of the
first image set. Pixel values convert to the unit with the DICOM rescale slope
and intercept. Values outside the range are set to its limit and counted in the
series comment metadata. Voxels without a valid fit are 0.

| Series suffix | ImageType value | Unit | Range | Returned |
| --- | --- | --- | --- | --- |
| `_R2star` | `OR_R2STAR` | s-1 | 0 to 2047.5 | always |
| `_T2star` | `OR_T2STAR` | ms | 0 to 409.5 | always |
| `_R2star_fitR2` | `OR_R2STAR_FITR2` | 1 | 0 to 1.02375 | always |
| `_LIC` | `OR_LIC` | mg/g | 0 to 102.375 | some modes |

## Limits

- Choose the liver iron calibration of the scanner field strength. The map is
  not computed by default.
- Validated with research datasets replayed through the MRD server, not on a
  scanner.

`OpenReconLabel.json` is generated from `openrecon_profile.json`:

```bash
python3 workflows/openrecon_webapp.py render-label recipes/r2star-iron/openrecon_profile.json --write
```

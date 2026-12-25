# Dixon Fat Fraction OpenRecon Adapter

Computes signal fat fraction, water, fat, R2* and field maps from multi-echo
gradient-echo images inline on Siemens scanners. For research use only.

**Input:** one multi-echo gradient-echo scan with at least 4 echoes, with
magnitude and phase images. The images are combined on their original slices
and must share one grid. The reconstruction stops with an error, and still
returns the originals, when timing it needs is missing or images do not belong
together.

## Parameters

| Parameter | Type | Default | Description |
| --- | --- | --- | --- |
| `config` | choice | `dixonfat` | Selects this reconstruction |
| `sendoriginal` | boolean | `true` | Returns the original images first |
| `mode` | choice | `multi-echo-complex` | Images. Magnitude and phase resolve fat-dominant voxels better than magnitude alone. Choices: `multi-echo-complex` (Magnitude and phase), `multi-echo-mag` (Magnitude only). |
| `echotimes` | string | `auto` | Echo times (ms). Comma-separated, one per echo in acquisition order. 'auto' reads it from the images or the protocol. |
| `frequency` | double | `0.0` | Imaging frequency (MHz). 0 reads it from the protocol. |
| `phasesign` | choice | `auto` | Phase sign. Set it if automatic detection swaps water and fat. Choices: `auto` (Automatic), `+1` (Positive), `-1` (Negative). |
| `fatdominance` | choice | `water-dominant` | Fat range, magnitude only. Magnitude images alone cannot tell a fat-dominant from a water-dominant voxel reliably. Choices: `water-dominant` (Water dominant), `full-range` (Full range), `fat-dominant` (Fat dominant). |
| `maxoffset` | double | `300.0` | Largest off-resonance (Hz). Search limit for magnitude and phase fits. |
| `mask` | double | `5.0` | Foreground threshold (%). Voxels below this percentage of the 99th signal percentile are set to 0. |

## Output

The original images are returned first, then these series on the slices of the
first image set. Pixel values convert to the unit with the DICOM rescale slope
and intercept. Values outside the range are set to its limit and counted in the
series comment metadata. Voxels without a valid fit are 0.

| Series suffix | ImageType value | Unit | Range | Returned |
| --- | --- | --- | --- | --- |
| `_FatFraction` | `OR_FATFRAC` | % | -127.938 to 127.938 | always |
| `_Water` | `OR_WATER` | 1 | scaled to the data | some modes |
| `_Fat` | `OR_FAT` | 1 | scaled to the data | some modes |
| `_Dixon_R2star` | `OR_DIXON_R2STAR` | s-1 | 0 to 2047.5 | some modes |
| `_Dixon_B0` | `OR_DIXON_B0` | Hz | -1023.5 to 1023.5 | some modes |

## Limits

- The fat fraction is a signal fraction. T1 weighting is not corrected.
- If water and fat are swapped, set the phase sign.
- Two- and three-point Dixon images that were already separated into water and
  fat are not supported.
- Validated with research datasets replayed through the MRD server, not on a
  scanner.

`OpenReconLabel.json` is generated from `openrecon_profile.json`:

```bash
python3 workflows/openrecon_webapp.py render-label recipes/dixon-fat/openrecon_profile.json --write
```

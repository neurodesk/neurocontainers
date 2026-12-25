# T1 Mapping OpenRecon Adapter

Computes T1 maps from MOLLI, inversion-recovery or variable flip angle (SPGR)
images inline on Siemens scanners. For research use only.

**Input:** one series with an image set per inversion time or flip angle. The
images are combined on their original slices and must share one grid. The
reconstruction stops with an error, and still returns the originals, when
timing it needs is missing or images do not belong together.

## Parameters

| Parameter | Type | Default | Description |
| --- | --- | --- | --- |
| `config` | choice | `t1mapping` | Selects this reconstruction |
| `sendoriginal` | boolean | `true` | Returns the original images first |
| `mode` | choice | `molli` | Acquisition. Signal model of the acquired series. Choices: `molli` (MOLLI Look-Locker), `ir` (Inversion recovery), `vfa` (Variable flip angle SPGR). |
| `inversiontimes` | string | `auto` | Inversion times (ms). Comma-separated, one per image set in acquisition order. 'auto' reads it from the images or the protocol. |
| `flipangles` | string | `auto` | Flip angles (deg). Comma-separated, one per image set in acquisition order. 'auto' reads it from the images or the protocol. |
| `trms` | double | `0.0` | SPGR repetition time (ms). Excitation repetition time for variable flip angle fits. 0 reads it from the protocol. |
| `mask` | double | `10.0` | Foreground threshold (%). Voxels below this percentage of the 99th signal percentile are set to 0. |

## Output

The original images are returned first, then these series on the slices of the
first image set. Pixel values convert to the unit with the DICOM rescale slope
and intercept. Values outside the range are set to its limit and counted in the
series comment metadata. Voxels without a valid fit are 0.

| Series suffix | ImageType value | Unit | Range | Returned |
| --- | --- | --- | --- | --- |
| `_T1` | `OR_T1` | ms | 0 to 4095 | always |
| `_T1_fitR2` | `OR_T1_FITR2` | 1 | 0 to 1.02375 | always |

## Limits

- Variable flip angle T1 is not corrected for B1.
- Validated with research datasets replayed through the MRD server, not on a
  scanner.

`OpenReconLabel.json` is generated from `openrecon_profile.json`:

```bash
python3 workflows/openrecon_webapp.py render-label recipes/t1-mapping/openrecon_profile.json --write
```

# T2 Mapping OpenRecon Adapter

Computes T2 maps from multi-echo spin-echo images inline on Siemens scanners.
For research use only.

**Input:** one multi-echo spin-echo series with at least 3 echoes. The images
are combined on their original slices and must share one grid. The
reconstruction stops with an error, and still returns the originals, when
timing it needs is missing or images do not belong together.

## Parameters

| Parameter | Type | Default | Description |
| --- | --- | --- | --- |
| `config` | choice | `t2mapping` | Selects this reconstruction |
| `sendoriginal` | boolean | `true` | Returns the original images first |
| `echotimes` | string | `auto` | Echo times (ms). Comma-separated, one per echo in acquisition order. 'auto' reads it from the images or the protocol. |
| `floor` | double | `0.0` | Signal floor. Echoes with a signal at or below this value are not fitted. |
| `minr2` | double | `0.0` | Minimum fit R2. Voxels with a poorer fit are set to 0. |

## Output

The original images are returned first, then these series on the slices of the
first image set. Pixel values convert to the unit with the DICOM rescale slope
and intercept. Values outside the range are set to its limit and counted in the
series comment metadata. Voxels without a valid fit are 0.

| Series suffix | ImageType value | Unit | Range | Returned |
| --- | --- | --- | --- | --- |
| `_T2` | `OR_T2` | ms | 0 to 1023.75 | always |
| `_T2_fitR2` | `OR_T2_FITR2` | 1 | 0 to 1.02375 | always |

## Limits

- The mono-exponential fit does not correct stimulated echoes, which lengthen
  T2.
- Validated with research datasets replayed through the MRD server, not on a
  scanner.

`OpenReconLabel.json` is generated from `openrecon_profile.json`:

```bash
python3 workflows/openrecon_webapp.py render-label recipes/t2-mapping/openrecon_profile.json --write
```

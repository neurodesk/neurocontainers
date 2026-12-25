# Cartilage T1rho OpenRecon Adapter

Computes T1rho maps of articular cartilage from spin-lock prepared images
inline on Siemens scanners. For research use only.

**Input:** one series with an image set per spin-lock time. The images are
combined on their original slices and must share one grid. The reconstruction
stops with an error, and still returns the originals, when timing it needs is
missing or images do not belong together.

## Parameters

| Parameter | Type | Default | Description |
| --- | --- | --- | --- |
| `config` | choice | `cartilaget1rho` | Selects this reconstruction |
| `sendoriginal` | boolean | `true` | Returns the original images first |
| `spinlocktimes` | string | `auto` | Spin-lock times (ms). Comma-separated, one per image set in acquisition order. The protocol header does not hold them, so enter them unless the sequence writes SpinLockTime metadata. |
| `model` | choice | `mono_nls` | Decay model. The offset model adds a constant baseline. Choices: `mono_nls` (Mono-exponential), `mono_offset_nls` (Mono-exponential plus offset), `mono_loglinear` (Log-linear). |
| `minr2` | choice | `0.7` | Minimum fit R2. Voxels with a poorer fit are set to 0. Choices: `0` (0 (keep all)), `0.5` (0.5), `0.7` (0.7), `0.8` (0.8), `0.9` (0.9). |
| `maxtime` | double | `250.0` | Longest T1rho (ms). Voxels that reach this limit are set to 0. |

## Output

The original images are returned first, then these series on the slices of the
first image set. Pixel values convert to the unit with the DICOM rescale slope
and intercept. Values outside the range are set to its limit and counted in the
series comment metadata. Voxels without a valid fit are 0.

| Series suffix | ImageType value | Unit | Range | Returned |
| --- | --- | --- | --- | --- |
| `_T1rho` | `OR_T1RHO` | ms | 0 to 409.5 | always |
| `_T1rho_fitR2` | `OR_T1RHO_FITR2` | 1 | 0 to 1.02375 | always |

## Limits

- Enter the spin-lock times in acquisition order, unless the sequence writes
  them to the image metadata.
- Validated with research datasets replayed through the MRD server, not on a
  scanner.

`OpenReconLabel.json` is generated from `openrecon_profile.json`:

```bash
python3 workflows/openrecon_webapp.py render-label recipes/cartilage-t1rho/openrecon_profile.json --write
```

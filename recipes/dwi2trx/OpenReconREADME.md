# DWI2TRX OpenRecon Adapter

Diffusion tensor maps (FA, MD, AD and S0) from a 4D diffusion series, for research use on Siemens scanners.
Fits the diffusion tensor with niimath inside a MindGrab brain mask. The
tractography of the web app is not part of the command line or this container.

It runs the portable Neurodesk webapps `dwi2trx` command line through the shared
`macros/openrecon_webapp` adapter.

## Input

- One complete diffusion series of magnitude images, with at least 7 volumes. Images
  may arrive in any order.
- Every image needs a b-value and, above b = 50, a gradient direction, from the image
  metadata, the Siemens IceMiniHead or the MRD XML header.
- Inline ADC, trace, FA and phase images are ignored. A series with missing slices,
  or two diffusion series, stops the run after the originals are returned.
- Needs at least 6 directions and one b0. The brain mask limits the maps to the head.

## Parameters

| Parameter | Type | Default | Description |
| --- | --- | --- | --- |
| `config` | choice | `dwi2trx` | Selects this adapter |
| `sendoriginal` | boolean | `true` | Returns the original images before processing starts |

`OpenReconLabel.json` is generated from `openrecon_profile.json`:

```bash
python3 workflows/openrecon_webapp.py render-label recipes/dwi2trx/openrecon_profile.json --write
```

## Output

The original images come first, then these series on the source geometry:

| Series suffix | Image type | Content |
| --- | --- | --- |
| `_fa` | `OR_FA` | Map in dimensionless units, 0 to 1, through `RescaleSlope` and `RescaleIntercept` |
| `_md` | `OR_MD` | Map in mm2/s, 0 to 0.004, through `RescaleSlope` and `RescaleIntercept` |
| `_ad` | `OR_AD` | Map in mm2/s, 0 to 0.004, through `RescaleSlope` and `RescaleIntercept` (when produced) |
| `_s0` | `OR_S0` | Image in the source integer type (when produced) |

Every returned image has a new UID and records the app version, the `scanner.json`
digest, the options and the b-value summary in `OpenReconParameters`.

## Limits

- Processing stops after 30 minutes. The originals have been returned by then.
- Not tested on a physical scanner, including whether it writes the b-values and
  directions of the returned series to DICOM.

# HMC OpenRecon Adapter

Rigid head-motion correction of a 4D diffusion series (NiFreeze and ANTs), for research use on Siemens scanners.
Each volume is predicted from the others with a Gaussian process (NiFreeze) and
registered rigidly to its prediction with ANTs.

It runs the portable Neurodesk webapps `hmc` command line through the shared
`macros/openrecon_webapp` adapter.

## Input

- One complete diffusion series of magnitude images, with at least 7 volumes. Images
  may arrive in any order.
- Every image needs a b-value and, above b = 50, a gradient direction, from the image
  metadata, the Siemens IceMiniHead or the MRD XML header.
- Inline ADC, trace, FA and phase images are ignored. A series with missing slices,
  or two diffusion series, stops the run after the originals are returned.
- Corrects rigid motion only. Use `dwicorrect` for eddy-current distortion and
  slice outliers.
- The returned b-vectors are rotated with the estimated head motion.

## Parameters

| Parameter | Type | Default | Description |
| --- | --- | --- | --- |
| `config` | choice | `hmc` | Selects this adapter |
| `sendoriginal` | boolean | `true` | Returns the original images before processing starts |
| `hmcmethod` | choice | `gp` | Register each volume to its predicted signal, or to the mean b0. |

`OpenReconLabel.json` is generated from `openrecon_profile.json`:

```bash
python3 workflows/openrecon_webapp.py render-label recipes/hmc/openrecon_profile.json --write
```

## Output

The original images come first, then these series on the source geometry:

| Series suffix | Image type | Content |
| --- | --- | --- |
| `_hmc` | `OR_HMC` | 4D diffusion series with a b-value and patient-frame direction on every image; negative values become 0 |

Every returned image has a new UID and records the app version, the `scanner.json`
digest, the options and the b-value summary in `OpenReconParameters`.

## Limits

- Processing stops after 60 minutes. The originals have been returned by then.
- Not tested on a physical scanner, including whether it writes the b-values and
  directions of the returned series to DICOM.

# DWIDenoise OpenRecon Adapter

Patch2Self denoising of a 4D diffusion series (DIPY 1.12.1 port), for research use on Siemens scanners.
Patch2Self learns each diffusion volume from all the others and keeps only
the signal they share, so noise is removed without a noise model.

It runs the portable Neurodesk webapps `dwidenoise` command line through the shared
`macros/openrecon_webapp` adapter.

## Input

- One complete diffusion series of magnitude images, with at least 10 volumes. Images
  may arrive in any order.
- Every image needs a b-value, from the image
  metadata, the Siemens IceMiniHead or the MRD XML header.
- Inline ADC, trace, FA and phase images are ignored. A series with missing slices,
  or two diffusion series, stops the run after the originals are returned.
- Needs at least 10 volumes; more volumes denoise better. Gradient directions are
  not required.
- Run it on the images before any other correction. Interpolated or combined images
  break the independence of noise between volumes that Patch2Self relies on.

## Parameters

| Parameter | Type | Default | Description |
| --- | --- | --- | --- |
| `config` | choice | `dwidenoise` | Selects this adapter |
| `sendoriginal` | boolean | `true` | Returns the original images before processing starts |

`OpenReconLabel.json` is generated from `openrecon_profile.json`:

```bash
python3 workflows/openrecon_webapp.py render-label recipes/dwidenoise/openrecon_profile.json --write
```

## Output

The original images come first, then these series on the source geometry:

| Series suffix | Image type | Content |
| --- | --- | --- |
| `_denoised` | `OR_DWIDENOISE` | 4D diffusion series with a b-value and patient-frame direction on every image; negative values become 0 |

Every returned image has a new UID and records the app version, the `scanner.json`
digest, the options and the b-value summary in `OpenReconParameters`.

## Limits

- Processing stops after 30 minutes. The originals have been returned by then.
- Not tested on a physical scanner, including whether it writes the b-values and
  directions of the returned series to DICOM.

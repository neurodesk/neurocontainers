# DWICorrect OpenRecon Adapter

Motion, eddy-current and outlier correction of a 4D diffusion series, for research use on Siemens scanners.
Each volume is predicted from the others and registered to its prediction,
which corrects head motion and eddy-current distortion and replaces slices that
lost signal to motion.

It runs the portable Neurodesk webapps `dwicorrect` command line through the shared
`macros/openrecon_webapp` adapter.

## Input

- One complete diffusion series of magnitude images, with at least 7 volumes. Images
  may arrive in any order.
- Every image needs a b-value and, above b = 50, a gradient direction, from the image
  metadata, the Siemens IceMiniHead or the MRD XML header.
- Inline ADC, trace, FA and phase images are ignored. A series with missing slices,
  or two diffusion series, stops the run after the originals are returned.
- The phase-encoding direction and total readout time come from the image headers.
  Without them the CLI assumes `j-` and 0.05 s; the eddy-current model absorbs the
  scale, but check the headers if you export the correction parameters.
- Susceptibility distortion is not corrected: that needs a second series with reversed
  phase encoding, and OpenRecon delivers one series per run.
- The returned b-vectors are rotated with the estimated head motion.

## Parameters

| Parameter | Type | Default | Description |
| --- | --- | --- | --- |
| `config` | choice | `dwicorrect` | Selects this adapter |
| `sendoriginal` | boolean | `true` | Returns the original images before processing starts |

`OpenReconLabel.json` is generated from `openrecon_profile.json`:

```bash
python3 workflows/openrecon_webapp.py render-label recipes/dwicorrect/openrecon_profile.json --write
```

## Output

The original images come first, then these series on the source geometry:

| Series suffix | Image type | Content |
| --- | --- | --- |
| `_corrected` | `OR_DWICORRECT` | 4D diffusion series with a b-value and patient-frame direction on every image; negative values become 0 |
| `_meanb0` | `OR_MEANB0` | Image in the source integer type |
| `_mask` | `OR_DWIMASK` | Brain mask, 0 or 1 |

Every returned image has a new UID and records the app version, the `scanner.json`
digest, the options and the b-value summary in `OpenReconParameters`.

## Limits

- Processing stops after 30 minutes. The originals have been returned by then.
- Not tested on a physical scanner, including whether it writes the b-values and
  directions of the returned series to DICOM.

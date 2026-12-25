# NODDI OpenRecon Adapter

NODDI microstructure maps (ICVF, ISOVF, ODI) with tensor FA and MD, for research use on Siemens scanners.
Fits the diffusion tensor and, when the series has two or more shells, the NODDI
model with the AMICO method inside a MindGrab brain mask.

It runs the portable Neurodesk webapps `noddi` command line through the shared
`macros/openrecon_webapp` adapter.

## Input

- One complete diffusion series of magnitude images, with at least 7 volumes. Images
  may arrive in any order.
- Every image needs a b-value and, above b = 50, a gradient direction, from the image
  metadata, the Siemens IceMiniHead or the MRD XML header.
- Inline ADC, trace, FA and phase images are ignored. A series with missing slices,
  or two diffusion series, stops the run after the originals are returned.
- Single-shell data returns only FA, MD and the mask, with a warning for each NODDI map.
- The recipe is called `noddi-webapp` because `noddi` packages the original MATLAB
  toolbox. The command inside this container is `noddi`.

## Parameters

| Parameter | Type | Default | Description |
| --- | --- | --- | --- |
| `config` | choice | `noddiwebapp` | Selects this adapter |
| `sendoriginal` | boolean | `true` | Returns the original images before processing starts |

`OpenReconLabel.json` is generated from `openrecon_profile.json`:

```bash
python3 workflows/openrecon_webapp.py render-label recipes/noddi-webapp/openrecon_profile.json --write
```

## Output

The original images come first, then these series on the source geometry:

| Series suffix | Image type | Content |
| --- | --- | --- |
| `_fa` | `OR_FA` | Map in dimensionless units, 0 to 1, through `RescaleSlope` and `RescaleIntercept` |
| `_md` | `OR_MD` | Map in mm2/s, 0 to 0.004, through `RescaleSlope` and `RescaleIntercept` |
| `_icvf` | `OR_ICVF` | Map in dimensionless units, 0 to 1, through `RescaleSlope` and `RescaleIntercept` (when produced) |
| `_isovf` | `OR_ISOVF` | Map in dimensionless units, 0 to 1, through `RescaleSlope` and `RescaleIntercept` (when produced) |
| `_odi` | `OR_ODI` | Map in dimensionless units, 0 to 1, through `RescaleSlope` and `RescaleIntercept` (when produced) |
| `_mask` | `OR_DWIMASK` | Brain mask, 0 or 1 |

Every returned image has a new UID and records the app version, the `scanner.json`
digest, the options and the b-value summary in `OpenReconParameters`.

## Limits

- Processing stops after 60 minutes. The originals have been returned by then.
- Not tested on a physical scanner, including whether it writes the b-values and
  directions of the returned series to DICOM.

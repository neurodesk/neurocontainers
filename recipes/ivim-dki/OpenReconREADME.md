# IVIM-DKI OpenRecon Adapter

Diffusion kurtosis (MD, FA, MK) or IVIM perfusion (D, f, D*) maps, for research use on Siemens scanners.
Fits one of two voxelwise models: diffusion kurtosis for multi-shell data with
gradient directions, or bi-exponential intravoxel incoherent motion for data with
several low b-values.

It runs the portable Neurodesk webapps `ivim-dki` command line through the shared
`macros/openrecon_webapp` adapter.

## Input

- One complete diffusion series of magnitude images, with at least 4 volumes. Images
  may arrive in any order.
- Every image needs a b-value, from the image
  metadata, the Siemens IceMiniHead or the MRD XML header.
- Inline ADC, trace, FA and phase images are ignored. A series with missing slices,
  or two diffusion series, stops the run after the originals are returned.
- Choose the model that fits the protocol. DKI on data without gradient directions
  stops with an error after the original images are returned.
- In IVIM mode the series may be trace-weighted, as long as it is the only series sent.
- S0 is returned as an image; the maps of the model that was not chosen are not produced.

## Parameters

| Parameter | Type | Default | Description |
| --- | --- | --- | --- |
| `config` | choice | `ivimdki` | Selects this adapter |
| `sendoriginal` | boolean | `true` | Returns the original images before processing starts |
| `ivimdkimode` | choice | `dki` | DKI needs two or more shells with gradient directions; IVIM needs several b-values below 200. |

`OpenReconLabel.json` is generated from `openrecon_profile.json`:

```bash
python3 workflows/openrecon_webapp.py render-label recipes/ivim-dki/openrecon_profile.json --write
```

## Output

The original images come first, then these series on the source geometry:

| Series suffix | Image type | Content |
| --- | --- | --- |
| `_s0` | `OR_S0` | Image in the source integer type |
| `_md` | `OR_MD` | Map in 10^-3 mm2/s, 0 to 5, through `RescaleSlope` and `RescaleIntercept` (when produced) |
| `_fa` | `OR_FA` | Map in dimensionless units, 0 to 1, through `RescaleSlope` and `RescaleIntercept` (when produced) |
| `_mk` | `OR_MK` | Map in dimensionless units, -1 to 3, through `RescaleSlope` and `RescaleIntercept` (when produced) |
| `_ivimD` | `OR_IVIMD` | Map in 10^-3 mm2/s, 0 to 5, through `RescaleSlope` and `RescaleIntercept` (when produced) |
| `_ivimF` | `OR_IVIMF` | Map in %, 0 to 100, through `RescaleSlope` and `RescaleIntercept` (when produced) |
| `_ivimDstar` | `OR_IVIMDSTAR` | Map in 10^-3 mm2/s, 0 to 300, through `RescaleSlope` and `RescaleIntercept` (when produced) |

Every returned image has a new UID and records the app version, the `scanner.json`
digest, the options and the b-value summary in `OpenReconParameters`.

## Limits

- Processing stops after 30 minutes. The originals have been returned by then.
- Not tested on a physical scanner, including whether it writes the b-values and
  directions of the returned series to DICOM.

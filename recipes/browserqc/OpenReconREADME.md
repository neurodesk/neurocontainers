# BrowserQC OpenRecon Adapter

Computes image quality metrics, a brain mask and a tissue segmentation of a
T1-weighted brain scan inline on Siemens scanners. For research use only.

**Input:** one 3D T1-weighted brain series, reconstructed as magnitude images.

## Parameters

| Parameter | Type | Default | Description |
| --- | --- | --- | --- |
| `config` | choice | `browserqc` | Selects this reconstruction |
| `sendoriginal` | boolean | `true` | Returns the original images first |
| `model` | choice | `16chan18cls` | Segmentation model. The metrics use its tissue classes. Choices: `16chan18cls` (18 classes (fastest)), `mindmap-pve` (Tissue fractions), `mindmap` (MindMap labels), `mindsnap` (MindSnap labels). |

## Output

The original images are returned first, then these series on the slices of the
input. Tissue fractions convert to 0 to 1 with the DICOM rescale slope.

| Series suffix | ImageType value | Unit | Range | Returned |
| --- | --- | --- | --- | --- |
| `_qc_brainmask` | `OR_BQC_MASK` | label | - | always |
| `_qc_labels` | `OR_BQC_LABELS` | label | - | label models |
| `_qc_csf_fraction` | `OR_BQC_CSF` | 1 | 0 to 1 | tissue fractions model |
| `_qc_gm_fraction` | `OR_BQC_GM` | 1 | 0 to 1 | tissue fractions model |
| `_qc_wm_fraction` | `OR_BQC_WM` | 1 | 0 to 1 | tissue fractions model |
| `_qc_report` | `OR_BQC_REPORT` | text pages | - | always |

## Limits

- Allow 10 minutes with the default model and up to 20 with the others on 4
  CPU cores.
- The metrics are estimates in the style of MRIQC, not MRIQC values. Compare
  them only between scans of the same protocol and the same segmentation
  model.
- The BIDS sidecar of the command line is not used.
- Validated with research datasets replayed through the MRD server, not on a
  scanner.

`OpenReconLabel.json` is generated from `openrecon_profile.json`:

```bash
python3 workflows/openrecon_webapp.py render-label recipes/browserqc/openrecon_profile.json --write
```

# Degibbs OpenRecon Adapter

Inline Siemens OpenRecon image-to-image container powered by the Neurodesk
webapps portable `degibbs` CLI (MRtrix3 3.0.8 `mrdegibbs` WASM port) through the
shared declarative `macros/openrecon_webapp` engine.

## Input Contract

- Accepts a single magnitude 3D volume or 2D slice stack (`emitter: image`,
  `injector: image`) per OpenRecon transaction.
- Rejects ambiguous multi-contrast / multi-echo / multi-repetition transactions
  so separate volumes are never silently interleaved.
- Maps `(read, phase, slice)` to NIfTI voxel axes `(0, 1, 2)` and fixes
  `sliceAxes="0,1"` so Gibbs removal runs strictly in the acquired in-plane
  slice dimensions regardless of axial, coronal, sagittal, or oblique
  prescription.

## Scanner Parameters

`OpenReconLabel.json` is generated from `openrecon_profile.json` via:

```bash
python3 workflows/openrecon_webapp.py render-label recipes/degibbs/openrecon_profile.json --write
```

| Parameter | Type | Default | Description |
| --- | --- | --- | --- |
| `config` | choice | `degibbs` | Selects the `degibbs` MRD server module |
| `sendoriginal` | boolean | `true` | Emits restamped original images before invoking `degibbs` |

## Output Contract

1. **Restamped originals** (when `sendoriginal=true`): sent in the first MRD
   batch before CLI execution so a timeout or runtime failure never drops the
   acquired scan.
2. **Gibbs-corrected series** (`_degibbs`):
   - `ImageType`: `DERIVED\PRIMARY\M\OR_DEGIBBS`
   - `Keep_image_geometry`: `1`, `DataRole`: `Image`
   - Fresh random `SeriesInstanceUID` and per-slice `OpenReconImageUID`
   - Full provenance in `OpenReconParameters` (webapp version, verified
     `scanner.json` SHA-256, resolved options, and CLI report metrics)
   - Exact source grid (`shape` and `affine` checked before emission)
   - Scalar integer outputs rounded and clamped to the source integer range to
     prevent wrap-around on Gibbs undershoots.

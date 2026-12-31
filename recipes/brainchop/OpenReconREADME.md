# Brainchop OpenRecon Adapter

Inline Siemens OpenRecon image-to-image container powered by the Neurodesk
webapps portable `brainchop` CLI (`@brainchop/core` threaded CPU WASM) through
the shared declarative `macros/openrecon_webapp` engine.

## Scanner Parameters

`OpenReconLabel.json` is generated from `openrecon_profile.json` via:

```bash
python3 workflows/openrecon_webapp.py render-label recipes/brainchop/openrecon_profile.json --write
```

| Parameter | Type | Default | Description |
| --- | --- | --- | --- |
| `config` | choice | `brainchop` | Selects the `brainchop` MRD server module |
| `sendoriginal` | boolean | `true` | Emits restamped original images before invoking `brainchop` |
| `bcmodel` | choice | `mindmap` | Selects `mindmap`, `mindmap-fast`, or `mindsnap` |

Scanner runs always return label maps on the acquired source voxel grid
(conformed output is not exposed in the scanner descriptor).

## Output Contract

1. **Restamped originals** (when `sendoriginal=true`): sent before CLI execution.
2. **Parcellation label map** (`_brainchop`): `DERIVED\PRIMARY\M\OR_BRAINCHOP`,
   `Keep_image_geometry=1`, `int16` discrete region labels, source
   `RescaleSlope`/`RescaleIntercept` stripped, window scaled to label range.

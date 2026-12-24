# BrainExtraction OpenRecon Adapter

Inline Siemens OpenRecon image-to-image container powered by the Neurodesk
webapps portable `brain-extraction` CLI (SynthStrip ONNX, BET WASM, MindGrab
WASM) through the shared declarative `macros/openrecon_webapp` engine.

## Scanner Parameters

`OpenReconLabel.json` is generated from `openrecon_profile.json` via:

```bash
python3 workflows/openrecon_webapp.py render-label recipes/brain-extraction/openrecon_profile.json --write
```

| Parameter | Type | Default | Description |
| --- | --- | --- | --- |
| `config` | choice | `brainextraction` | Selects the `brainextraction` MRD server module |
| `sendoriginal` | boolean | `true` | Emits restamped original images before invoking `brain-extraction` |
| `bemethod` | choice | `synthstrip` | Selects `synthstrip`, `bet`, or `mindgrab` |

## Output Contract

1. **Restamped originals** (when `sendoriginal=true`): sent before CLI execution.
2. **Skull-stripped intensity image** (`_brain`): `DERIVED\PRIMARY\M\OR_BRAIN`,
   `Keep_image_geometry=1`, `DataRole=Image`, source scalar dtype preserved.
3. **Binary brain mask** (`_brain_mask`): `DERIVED\PRIMARY\M\OR_BRAIN_MASK`,
   `Keep_image_geometry=1`, `int16` (`0`/`1`), source `RescaleSlope`/`RescaleIntercept`
   stripped, `WindowCenter=1.0`, `WindowWidth=2`.

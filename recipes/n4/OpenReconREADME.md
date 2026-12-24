# N4 OpenRecon Adapter

Inline Siemens OpenRecon image-to-image container powered by the Neurodesk
webapps portable `n4` CLI (ANTs N4BiasFieldCorrection WASM weighted by a
MindGrab brain mask) through the shared declarative `macros/openrecon_webapp`
engine.

## Scanner Parameters

`OpenReconLabel.json` is generated from `openrecon_profile.json` via:

```bash
python3 workflows/openrecon_webapp.py render-label recipes/n4/openrecon_profile.json --write
```

| Parameter | Type | Default | Description |
| --- | --- | --- | --- |
| `config` | choice | `n4` | Selects the `n4` MRD server module |
| `sendoriginal` | boolean | `true` | Emits restamped original images before invoking `n4` |

## Output Contract

1. **Restamped originals** (when `sendoriginal=true`): sent before CLI execution.
2. **Bias-corrected series** (`_n4`): `DERIVED\PRIMARY\M\OR_N4`,
   `Keep_image_geometry=1`, `DataRole=Image`, exact source grid verified,
   source scalar dtype preserved without integer wrap-around.

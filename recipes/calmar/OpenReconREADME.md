# CALMaR OpenRecon Adapter

Inline Siemens OpenRecon container that proposes a stroke lesion mask on one
T1-weighted head MRI. It runs the `prepare` step of the Neurodesk webapps
`calmar` CLI (SynthStrip, then the SynthStroke baseline network, both ONNX on
CPU) through the shared `macros/openrecon_webapp` engine.

**The mask is a candidate and needs human review.** It can miss lesions or mark
healthy tissue, and an empty mask does not rule out a lesion. The rest of CALMaR
(lesion network mapping) needs the reviewed mask, so it is not run on the
scanner. Correct the returned mask before any further use.

## Scanner Parameters

`OpenReconLabel.json` is generated from `openrecon_profile.json` via:

```bash
python3 workflows/openrecon_webapp.py render-label recipes/calmar/openrecon_profile.json --write
```

| Parameter | Type | Default | Description |
| --- | --- | --- | --- |
| `config` | choice | `calmar` | Selects the `calmar` MRD server module |
| `sendoriginal` | boolean | `true` | Returns the original images before running `calmar` |

## Output Contract

1. **Restamped originals** (when `sendoriginal=true`): sent before CLI execution.
2. **Lesion candidate mask** (`_calmar_candidate`):
   `DERIVED\PRIMARY\M\OR_CALMAR_LESION`, `Keep_image_geometry=1`, `int16`
   (`0`/`1`) on the source grid. The mask can be empty.

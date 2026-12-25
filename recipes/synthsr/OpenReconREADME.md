# SynthSR OpenRecon Adapter

Siemens OpenRecon image-to-image container for the Neurodesk webapps portable
`synthsr` command, run through the shared `macros/openrecon_webapp` engine.

## Input

SynthSR on a single reconstructed magnitude 3D/2D-stack brain MRI series of any contrast.

## Scanner Parameters

`OpenReconLabel.json` is generated from `openrecon_profile.json`:

```bash
python3 workflows/openrecon_webapp.py render-label recipes/synthsr/openrecon_profile.json --write
```

| Parameter | Type | Default | Description |
| --- | --- | --- | --- |
| `config` | choice | `synthsr` | Selects the `synthsr` MRD server module |
| `sendoriginal` | boolean | `true` | Sends the restamped original images first |
| `sharpen` | boolean | `true` | Sharpen the synthetic T1w output |
| `flipaverage` | boolean | `true` | Average predictions of the image and its left-right mirror. Disabling it is faster |

## Output Contract

1. **Restamped originals** (when `sendoriginal=true`): sent before the command runs.
2. **Synthetic T1w** (`_synthsr`): `DERIVED\PRIMARY\M\OR_SYNTHSR`, 1 mm isotropic, on
   the grid SynthSR writes, in patient coordinates.

## Limits

Research use only, not for diagnosis.

The image is synthetic. It can hide or alter lesions, so read it next to the
acquired images.

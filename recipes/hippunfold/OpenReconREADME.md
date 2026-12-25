# HippUnfold OpenRecon Adapter

Siemens OpenRecon image-to-image container for the Neurodesk webapps portable
`hippunfold` command, run through the shared `macros/openrecon_webapp` engine.

## Input

HippUnfold on a single reconstructed magnitude 3D/2D-stack brain series. Choose the model that matches the contrast.

## Scanner Parameters

`OpenReconLabel.json` is generated from `openrecon_profile.json`:

```bash
python3 workflows/openrecon_webapp.py render-label recipes/hippunfold/openrecon_profile.json --write
```

| Parameter | Type | Default | Description |
| --- | --- | --- | --- |
| `config` | choice | `hippunfold` | Selects the `hippunfold` MRD server module |
| `sendoriginal` | boolean | `true` | Sends the restamped original images first |
| `model` | choice | `t1w` | Select the tissue model that matches the input contrast: `t1w`, `t2w`, `synthseg` |
| `hemispheres` | choice | `both` | Hemispheres to unfold: `both`, `L`, `R` |

## Output Contract

1. **Restamped originals** (when `sendoriginal=true`): sent before the command runs.
2. **Subfield labels** (`_hippunfold`): `DERIVED\PRIMARY\M\OR_HIPPUNFOLD`, one label map for
   both hemispheres. 1 subiculum, 2 CA1, 3 CA2, 4 CA3, 5 CA4, 6 dentate gyrus, 7 SRLM,
   8 cyst.
3. **Quality report** (`_hippunfold_qc`): `DERIVED\PRIMARY\M\OR_HIPPUNFOLD_QC`, text pages
   with the settings, warnings and template overlap (Dice) per hemisphere.

## Limits

Research use only, not for diagnosis.

The surfaces and volume tables that the command writes are not sent to the scanner.
Run the `hippunfold` command on the exported images to get them.

Processing is slow. A 1 mm whole-head T1w series took about 30 minutes on a busy
workstation, so expect the results well after the scan ends. The command is stopped
after 60 minutes.

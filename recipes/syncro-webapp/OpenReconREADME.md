# SYNcro OpenRecon Adapter

Siemens OpenRecon image-to-image container for the Neurodesk webapps portable
`syncro` command, run through the shared `macros/openrecon_webapp` engine.

## Input

SYNcro spatial normalization on a single reconstructed magnitude 3D/2D-stack brain MRI series.

## Scanner Parameters

`OpenReconLabel.json` is generated from `openrecon_profile.json`:

```bash
python3 workflows/openrecon_webapp.py render-label recipes/syncro-webapp/openrecon_profile.json --write
```

| Parameter | Type | Default | Description |
| --- | --- | --- | --- |
| `config` | choice | `syncrowebapp` | Selects the `syncrowebapp` MRD server module |
| `sendoriginal` | boolean | `true` | Sends the restamped original images first |

## Output Contract

1. **Restamped originals** (when `sendoriginal=true`): sent before the command runs.
2. **Normalized scan** (`_mni`): `DERIVED\PRIMARY\M\OR_SYNCRO_MNI`.
3. **Normalized brain** (`_mni_brain`): `DERIVED\PRIMARY\M\OR_SYNCRO_BRAIN`.
4. **Synthetic T1w brain** (`_mni_synth_t1`): `DERIVED\PRIMARY\M\OR_SYNCRO_SYNTH`.
5. **Report** (`_syncro_report`): `DERIVED\PRIMARY\M\OR_SYNCRO_QC`, a text page with the
   output grid size, brain extractor, normalization method and run time.

## Limits

Research use only, not for diagnosis.

The normalized images are in MNI152 template space. Their positions are not patient
coordinates, and the image comment says so. Do not copy slice positions from them.

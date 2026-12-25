# TumourReport OpenRecon Adapter

Siemens OpenRecon image-to-image container for the Neurodesk webapps portable
`tumour-report` command, run through the shared `macros/openrecon_webapp` engine.

## Input

TumourReport on a single reconstructed post-contrast T1-weighted 3D brain series that includes the skull.

## Scanner Parameters

`OpenReconLabel.json` is generated from `openrecon_profile.json`:

```bash
python3 workflows/openrecon_webapp.py render-label recipes/tumour-report/openrecon_profile.json --write
```

| Parameter | Type | Default | Description |
| --- | --- | --- | --- |
| `config` | choice | `tumourreport` | Selects the `tumourreport` MRD server module |
| `sendoriginal` | boolean | `true` | Sends the restamped original images first |
| `tumourtype` | choice | `glioblastoma` | Tumour type used in the report. It does not change the segmentation: `glioblastoma`, `meningioma`, `metastasis` |
| `mnireport` | boolean | `true` | Register to MNI space and report laterality and involved lobes |

## Output Contract

1. **Restamped originals** (when `sendoriginal=true`): sent before the command runs.
2. **Tumour mask** (`_tumour`): `DERIVED\PRIMARY\M\OR_TUMOUR`. Empty when no tumour is found.
3. **Brain mask** (`_brain_mask`): `DERIVED\PRIMARY\M\OR_TUMOUR_BRAIN`.
4. **Report** (`_tumour_report`): `DERIVED\PRIMARY\M\OR_TUMOUR_REPORT`, text pages with lesion
   volumes, diameters, laterality and involved lobes.

## Limits

Research use only, not for diagnosis.

The input must be a post-contrast T1w scan that still includes the skull.

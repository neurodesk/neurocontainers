# BISON OpenRecon Adapter

Siemens OpenRecon image-to-image container for the Neurodesk webapps portable
`bison` command, run through the shared `macros/openrecon_webapp` engine.

## Input

BISON on a single reconstructed T1-weighted magnitude 3D brain series with voxels of 2 mm or finer.

## Scanner Parameters

`OpenReconLabel.json` is generated from `openrecon_profile.json`:

```bash
python3 workflows/openrecon_webapp.py render-label recipes/bison/openrecon_profile.json --write
```

| Parameter | Type | Default | Description |
| --- | --- | --- | --- |
| `config` | choice | `bison` | Selects the `bison` MRD server module |
| `sendoriginal` | boolean | `true` | Sends the restamped original images first |

## Output Contract

1. **Restamped originals** (when `sendoriginal=true`): sent before the command runs.
2. **Tissue labels** (`_bison`): `DERIVED\PRIMARY\M\OR_BISON`. 1 ventricles, 2 CSF,
   3 cerebellar GM, 4 cerebellar WM, 5 brainstem, 6 deep GM, 7 cortical GM, 8 WM.
3. **Brain mask** (`_bison_mask`): `DERIVED\PRIMARY\M\OR_BISON_MASK`.
4. **Volume report** (`_bison_volumes`): `DERIVED\PRIMARY\M\OR_BISON_QC`, text pages with the
   volume of each tissue class.

## Limits

Research use only, not for diagnosis.

The scanner sends a T1w series only. BISON labels white matter hyperintensities only
when it also gets a FLAIR image, so they are not labelled here.

Processing is slow. A 1 mm whole-head T1w series took about 30 minutes on a busy
workstation, so expect the results well after the scan ends. The command is stopped
after 60 minutes.

# AriaReport OpenRecon Adapter

Siemens OpenRecon image-to-image container for the Neurodesk webapps portable
`aria-report` command, run through the shared `macros/openrecon_webapp` engine.

## Input

ARIA Report on a single reconstructed T2*-GRE or SWI magnitude brain series.

## Scanner Parameters

`OpenReconLabel.json` is generated from `openrecon_profile.json`:

```bash
python3 workflows/openrecon_webapp.py render-label recipes/aria-report/openrecon_profile.json --write
```

| Parameter | Type | Default | Description |
| --- | --- | --- | --- |
| `config` | choice | `ariareport` | Selects the `ariareport` MRD server module |
| `sendoriginal` | boolean | `true` | Sends the restamped original images first |
| `cmbfolds` | choice | `1` | Number of SHIVA-CMB model folds to average: `1`, `3`, `5` |
| `cmbthreshold` | double | `0.5` | Probability threshold for microbleed candidates |

## Output Contract

1. **Restamped originals** (when `sendoriginal=true`): sent before the command runs.
2. **Microbleed candidates** (`_cmb_candidates`): `DERIVED\PRIMARY\M\OR_ARIA_CMB`, one label
   per candidate. Empty when none are found.
3. **Microbleed probability** (`_cmb_probability`): `DERIVED\PRIMARY\M\OR_ARIA_CMB_PROB`,
   0 to 1 through the DICOM rescale slope.
4. **Siderosis candidates** (`_siderosis_candidates`): `DERIVED\PRIMARY\M\OR_ARIA_CSS`.
5. **Report** (`_aria_report`): `DERIVED\PRIMARY\M\OR_ARIA_REPORT`, text pages with counts,
   the microbleed table and warnings.

## Limits

Research use only, not for diagnosis.

The scanner sends one T2*-GRE or SWI volume, so ARIA-E and new ARIA-H findings are
reported as "Not assessed". Siderosis candidates from one time point have low
confidence and often include cortical veins. Every candidate needs expert review.

The SHIVA-CMB weights are licensed CC BY-NC-SA 4.0: non-commercial use only.

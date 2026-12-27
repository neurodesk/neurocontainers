# AURORA OpenRecon Adapter

Siemens OpenRecon image-to-image container for the Neurodesk webapps portable
`aurora` command (BrainLes AURORA brain metastasis segmentation), run through
the shared `macros/openrecon_webapp` engine.

## Input

A single reconstructed post-contrast T1-weighted (`T1c`) 3D brain MRI series.
Whole-head scans from the scanner are aligned to the SRI24 atlas grid,
skull-stripped on the aligned image, and refined automatically inside the
`aurora` command line (`--preprocess auto`), and output masks are resampled back
onto the input T1c slices.

Before running the CLI, the adapter inspects MRD/DICOM header metadata (protocol
and series names, `TE`, `TR`, `TI`, and `ContrastBolusAgent`):

- Clear contradictions (for example a FLAIR, T2w, DWI, or explicitly pre-contrast/native
  scan) are refused with a clear message naming the header reason; restamped
  originals are still returned.
- Ambiguous or missing contrast metadata (for example an ordinary T1w scan whose
  name has no contrast marker) proceeds normally and adds a visible warning to
  the rendered report (and `"Contrast not confirmed."` in derived `ImageComments`
  after the short research notice).

## Scanner Parameters

`OpenReconLabel.json` is generated from `openrecon_profile.json`:

```bash
python3 workflows/openrecon_webapp.py render-label recipes/aurora/openrecon_profile.json --write
```

| Parameter | Type | Default | Description |
| --- | --- | --- | --- |
| `config` | choice | `aurora` | Selects the `aurora` MRD server module |
| `sendoriginal` | boolean | `true` | Sends the restamped original images first |
| `skullstrip` | choice | `synthstrip` | Brain extraction method (`synthstrip`, `bet`, `mindgrab`, `none`) |
| `threshold` | double | `0.5` | Sigmoid probability threshold (`0.1`..`0.9`) |

## Output Contract

1. **Restamped originals** (when `sendoriginal=true`): sent before the command runs.
   In normal operation and on CLI failure when `sendoriginal=true`, only the
   magnitude series is returned (matching all other deployed single-input
   OpenRecon apps); on handler refusals or failures when `sendoriginal=false`,
   all received images are returned unchanged.
2. **Metastasis segmentation** (`_aurora`): `DERIVED\PRIMARY\M\OR_AURORA_SEG` on the
   input T1c slices (`1` peritumoral oedema, `2` metastasis core). Zero lesions is a
   valid result and produces an empty all-zero mask rather than a failure.
3. **Brain mask** (`_brain_mask`): `DERIVED\PRIMARY\M\OR_AURORA_BRAIN` on the input
   T1c slices (`0`/`1`), returned on all preprocessed runs (including
   `skullstrip=none`, where it reflects the non-background input mask; omitted
   only when atlas-ready input bypasses preprocessing).
4. **Report** (`_aurora_report`): `DERIVED\PRIMARY\M\OR_AURORA_REPORT`, secondary-capture
   text pages with lesion count, whole-lesion and metastasis-core volumes, and
   preprocessing details.

## Limits

Only tissue inside the extracted brain is analysed. Tumours at the skull base or
outside the brain, and very small tumours, can be missed. Check the brain mask.
An empty result does not exclude disease. Research use only, not for diagnosis.

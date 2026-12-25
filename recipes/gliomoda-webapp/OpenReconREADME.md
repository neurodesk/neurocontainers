# GlioMODA OpenRecon Adapter

Inline Siemens OpenRecon image-to-image container for multi-sequence glioma
segmentation (BraTS labels `1` necrotic core, `2` oedema, `3` enhancing tumour),
powered by the Neurodesk webapps portable `gliomoda` CLI and the shared
`macros/openrecon_webapp` engine.

## Input and Study Pairing

Run this app on the post-contrast T1-weighted scan (`t1c`, required) and any
optional T2-FLAIR (`t2f`), pre-contrast T1-weighted (`t1n`), or T2-weighted
(`t2w`) scans of the same study, setting `scaninput` on each scan. Scans may
have different matrices, voxel sizes, and slice positions: `gliomoda` performs
skull stripping, co-registration, and SRI24 atlas alignment internally
(`--preprocess auto`) and maps the outputs back onto the `t1c` input slices.

Scans wait for up to 24 hours in `/tmp/share`, which must be a persistent host
directory so scans of one study can be matched by `StudyInstanceUID`.

### Supported and Unsupported Scan Combinations

GlioMODA bundles six T1c-containing models offline:

- `T1c`
- `T1c + FLAIR`
- `T1c + T1`
- `T1c + T2`
- `T1c + T1 + T2`
- `T1c + FLAIR + T1 + T2`

Combinations without an exact bundled model are **never** run silently on a
reduced subset:

- **Scans without T1c** (e.g., `T1` alone, `T1 + T2`, `FLAIR` alone): kept in
  the study store; the scan returns only its original images and logs that it is
  waiting for `t1c`.
- **`T1c + FLAIR + T1` or `T1c + FLAIR + T2`**: kept in the study store; the
  scan returns only its original images and logs that GlioMODA has no model for
  that 3-sequence set and is waiting for the missing fourth sequence (`T2` or
  `T1`) to run the 4-sequence model.

## Scanner Parameters

`OpenReconLabel.json` is generated from `openrecon_profile.json`:

```bash
python3 workflows/openrecon_webapp.py render-label recipes/gliomoda-webapp/openrecon_profile.json --write
```

| Parameter | Type | Default | Description |
| --- | --- | --- | --- |
| `config` | choice | `gliomodawebapp` | Selects the `gliomodawebapp` MRD server module |
| `sendoriginal` | boolean | `true` | Sends restamped original images before derived outputs |
| `scaninput` | choice | `t1c` | Which sequence this scan contains (`t1c`, `t2f`, `t1n`, `t2w`) |
| `skullstrip` | choice | `synthstrip` | Brain extraction method (`synthstrip`, `bet`, `mindgrab`, `none`) |

Mirror test-time augmentation is fixed off (`--no-mirror`) for inline CPU
turnaround, matching the scanner descriptor default.

## Output Contract

1. **Restamped originals** (when `sendoriginal=true`, and always when a scan is
   held waiting for another sequence).
2. **Glioma segmentation** (`_gliomoda`): `DERIVED\PRIMARY\M\OR_GLIO_SEG` on
   the `t1c` input slices (`1` necrotic core, `2` oedema, `3` enhancing tumour).
   Zero lesions is a valid result and produces an empty all-zero mask rather
   than a failure.
3. **Brain mask** (`_brain_mask`): `DERIVED\PRIMARY\M\OR_GLIO_BRAIN` on the
   `t1c` input slices (`0`/`1`), returned when skull stripping runs.
4. **Report** (`_gliomoda_report`): `DERIVED\PRIMARY\M\OR_GLIO_REPORT`,
   secondary-capture text pages listing the model, channels, subregion volumes,
   and in the footer and `ImageComments` the exact scanner series descriptions
   used (`inputs t1c=..., ...`).

## Limits

Research use only, not for diagnosis or surgical planning. Tumour subregions can
be missed or wrongly outlined, and an empty mask does not rule out disease.

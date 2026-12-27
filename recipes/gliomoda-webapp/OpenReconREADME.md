# GlioMODA OpenRecon Adapter

Inline Siemens OpenRecon image-to-image container for multi-sequence glioma
segmentation (BraTS labels `1` necrotic core, `2` oedema, `3` enhancing tumour),
powered by the Neurodesk webapps portable `gliomoda` CLI and the shared
`macros/openrecon_webapp` engine.

## Input and Study Pairing

Choose the exact scan set for the study in `sequences` (`Scans to use`, default
`t1c` — T1c only) and use that same choice on every scan of the study. On each
scan, explicitly select what it contains in `scaninput` (`This scan contains`,
unselected by default so a scan cannot silently default to T1c).

Scans may arrive in any order and may have different matrices, voxel sizes, and
slice positions: `gliomoda` performs initial SRI24 atlas alignment, brain
extraction on the aligned image, alignment refinement, and multi-sequence
co-registration internally (`--preprocess auto`) and maps outputs back onto the
`t1c` input slices. Segmentation runs once every scan in the chosen set has
arrived; sending a replacement scan later while the study is still stored
replaces that role and starts another segmentation.

Scans wait for up to 24 hours in `/tmp/share`, which must be a persistent host
directory so scans of one study can be matched by `StudyInstanceUID`.

### Supported Scan Sets and Guardrails

Only the six T1c-containing combinations with an exact bundled GlioMODA model
are offered in `sequences`:

- `t1c` (T1c only, default)
- `t1c-t2f` (T1c + FLAIR)
- `t1c-t1n` (T1c + T1)
- `t1c-t2w` (T1c + T2)
- `t1c-t1n-t2w` (T1c + T1 + T2)
- `t1c-t2f-t1n-t2w` (All four: T1c + FLAIR + T1 + T2)

Guardrails enforced by `gliomodawebapp.py`:

- **Unselected scan type (`scaninput=unselected`)**: refused with an explicit
  message telling the operator what to select; original images are returned unchanged.
- **Scan outside the chosen set**: returned unchanged, not stored, and not
  passed to `gliomoda`, with a message naming the scan and chosen set.
- **Latest scan set applies**: scans are kept in the private store for 24 hours;
  repeating a scan replaces the earlier copy, and the `sequences` choice on the
  latest scan governs the study (named in waiting messages and the report). A
  `t1c`-only run removes any older stored T1c for the same study and matching
  patient (logged immediately, including if the run later fails), so a fresh T1c
  must be sent before running a multi-scan set.
- **Patient identifier check**: `PatientID`, `PatientName`, and `PatientBirthDate`
  are compared directly from the stored and incoming images' metadata; any shared
  field that disagrees is refused (without printing values), while missing or
  disjoint identifiers proceed with a visible warning in the report.
- **Header contrast checks**: strict known indicators for each role accept
  silently; clear contradictions (e.g., FLAIR, T2, T2\*, SWI, DWI, or pre-contrast
  `vor KM`/`ohne KM`/`nativ` sent as T1c) are refused; everything else
  proceeds with a visible warning in the report (and `"Contrast not confirmed."`
  in derived `ImageComments` after the short research notice).

## Scanner Parameters

`OpenReconLabel.json` is generated from `openrecon_profile.json`:

```bash
python3 workflows/openrecon_webapp.py render-label recipes/gliomoda-webapp/openrecon_profile.json --write
```

| Parameter | Type | Default | Description |
| --- | --- | --- | --- |
| `config` | choice | `gliomodawebapp` | Selects the `gliomodawebapp` MRD server module |
| `sendoriginal` | boolean | `true` | Sends restamped original images before derived outputs |
| `scaninput` | choice | `unselected` | What this scan contains (`unselected`, `t1c`, `t2f`, `t1n`, `t2w`) |
| `sequences` | choice | `t1c` | Exact scan set to use (`t1c`, `t1c-t2f`, `t1c-t1n`, `t1c-t2w`, `t1c-t1n-t2w`, `t1c-t2f-t1n-t2w`) |
| `skullstrip` | choice | `synthstrip` | Brain extraction method (`synthstrip`, `bet`, `mindgrab`, `none`) |

Mirror test-time augmentation is fixed off (`--no-mirror`) for inline CPU
turnaround, matching the scanner descriptor default.

## Output Contract

1. **Restamped originals** (when `sendoriginal=true`, and always when a scan
   waits, is outside the chosen set, or is refused).
2. **Glioma segmentation** (`_gliomoda`): `DERIVED\PRIMARY\M\OR_GLIO_SEG` on
   the `t1c` input slices (`1` necrotic core, `2` oedema, `3` enhancing tumour).
   Zero lesions is a valid result and produces an empty all-zero mask rather
   than a failure.
3. **Brain mask** (`_brain_mask`): `DERIVED\PRIMARY\M\OR_GLIO_BRAIN` on the
   `t1c` input slices (`0`/`1`), returned on all preprocessed runs (including
   `skullstrip=none`, where it reflects the non-background input mask; omitted
   only when atlas-ready input bypasses preprocessing).
4. **Report** (`_gliomoda_report`): `DERIVED\PRIMARY\M\OR_GLIO_REPORT`,
   secondary-capture text pages listing the selected scan set, every scan used
   (role, series description, series number, acquisition time, acquisition ref),
   model, channels, registration/co-registration metrics, subregion volumes,
   warnings, and research-only footer with `inputs ...`.

## Limits

Only tissue inside the extracted brain is analysed. Tumours at the skull base or
outside the brain, and very small tumours, can be missed. Check the brain mask.
An empty result does not exclude disease. Research use only, not for diagnosis.

Very small coordinate rounding (such as `float32` image orientation headers
during MRD-to-NIfTI conversion) can noticeably affect very small subregions
(measured Dice `0.79`–`0.82` on a `~0.4 mL` necrotic core region, compared with
`0.98`–`0.99` whole-tumour Dice on the same scan).

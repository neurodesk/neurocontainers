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
slice positions: `gliomoda` performs skull stripping, co-registration, and SRI24
atlas alignment internally (`--preprocess auto`) and maps outputs back onto the
`t1c` input slices. Segmentation runs **once**, when every scan in the chosen
set has arrived.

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
  message telling the operator what to select; original images are still returned.
- **Scan outside the chosen set**: returned unchanged, not stored, and not
  passed to `gliomoda`, with a message naming the scan and chosen set.
- **Conflicting `sequences` choices within one study**: refused without mixing.
- **Conflicting patient identifiers under one `StudyInstanceUID`**: refused
  whenever available patient identifiers disagree.
- **Repeated scan of the same role**: the latest copy replaces the earlier one
  and the replacement is visibly noted in the rendered report.
- **Header contrast contradictions**: clear mismatches (e.g., FLAIR or T2 sent
  as T1c, judged from `TE`/`TI`/protocol/series names) are refused with a clear
  reason; ambiguous or missing metadata proceeds with a visible warning in the
  report.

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
   `t1c` input slices (`0`/`1`), returned when skull stripping runs.
4. **Report** (`_gliomoda_report`): `DERIVED\PRIMARY\M\OR_GLIO_REPORT`,
   secondary-capture text pages listing the selected scan set, every scan used
   (role, series description, series number, acquisition time, replacement
   status), model, channels, registration/co-registration metrics, subregion
   volumes, warnings, and research-only footer with `inputs ...`.

## Limits

Research use only, not for diagnosis or surgical planning. Tumour subregions can
be missed or wrongly outlined, and an empty mask does not rule out disease.

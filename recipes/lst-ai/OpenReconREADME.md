# LST-AI OpenRecon Adapter

Inline Siemens OpenRecon container that segments multiple sclerosis lesions, powered by
the Neurodesk webapps `lst-ai` CLI and the shared `macros/openrecon_webapp` engine.

It needs a FLAIR and a T1-weighted scan of the whole head from one study. Run this app on
both scans, in any order, and set `scaninput` to what the scan is. The first scan returns
only its original images. The scan that completes the pair also returns the results, which
are on the FLAIR slices. Images wait for up to 24 hours in `/tmp/share`, which has to be a
persistent host folder for this to work.

The scans do not need the same matrix or slice position; the app aligns them. It needs
about 11 GB of memory and several minutes without a GPU. Set `mode` to `fast` to use one
model instead of three.

## Scanner Parameters

`OpenReconLabel.json` is generated from `openrecon_profile.json` via:

```bash
python3 workflows/openrecon_webapp.py render-label recipes/lst-ai/openrecon_profile.json --write
```

| Parameter | Type | Default | Description |
| --- | --- | --- | --- |
| `config` | choice | `lstai` | Selects the `lstai` MRD server module |
| `sendoriginal` | boolean | `true` | Returns the original images before running `lst-ai` |
| `scaninput` | choice | `flair` | Which of the two scans this is |
| `mode` | choice | `ensemble` | Three models, or one model in less time |
| `annotate` | choice | `atlas` | Sort the lesions into four regions, or not |
| `threshold` | double | `0.5` | Lesion probability threshold |
| `minlesion` | double | `0` | Smallest lesion in mm3 |

## Output Contract

1. **Original images** (when `sendoriginal=true`, and always from a scan that waits
   for the other one).
2. **Lesions** (`_lesions`): `0`/`1`. The mask is empty when no lesion is found.
3. **Lesion regions** (`_lesion_regions`): `1` periventricular, `2` juxtacortical,
   `3` subcortical, `4` infratentorial. Not sent with `annotate=none`.

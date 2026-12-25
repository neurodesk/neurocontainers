# ANTs SyN OpenRecon Adapter

Inline Siemens OpenRecon container that aligns one scan with another scan of the same
study, powered by the Neurodesk webapps `ants` CLI and the shared
`macros/openrecon_webapp` engine.

Run this app on both scans, in any order, and set `scaninput` to `fixed` for the
reference and `moving` for the scan to align. The first scan returns only its original
images. The scan that completes the pair also returns the aligned images, which have the
slice positions, matrix and pixel size of the reference. Images wait for up to 24 hours
in `/tmp/share`, which has to be a persistent host folder for this to work.

ANTs runs an affine and then a deformable (SyN) registration. This takes 5 to 10
minutes. Use `greedy` or `edgereg` when time is short.

**Use it only for two scans with the same contrast**, for example before and after contrast
agent. The CLI does not remove the scalp. In our test it did not align a T1w scan with a
fat-suppressed FLAIR scan; use `edgereg` or `elastix-webapp` for that.

The scans can have different matrices and slice directions, but they need to
show the same body part with the same contrast. Each scan has to be one image volume: no echoes, repetitions or
diffusion directions.

## Scanner Parameters

`OpenReconLabel.json` is generated from `openrecon_profile.json` via:

```bash
python3 workflows/openrecon_webapp.py render-label recipes/ants-webapp/openrecon_profile.json --write
```

| Parameter | Type | Default | Description |
| --- | --- | --- | --- |
| `config` | choice | `ants` | Selects the `ants` MRD server module |
| `sendoriginal` | boolean | `true` | Returns the original images before running `ants` |
| `scaninput` | choice | `fixed` | Whether this scan is the reference or the scan to align |

## Output Contract

1. **Original images** (when `sendoriginal=true`, and always from a scan that waits
   for the other one).
2. **Aligned images** (`_ants`): the scan to align on the slices of the reference.

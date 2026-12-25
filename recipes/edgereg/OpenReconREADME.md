# EdgeReg OpenRecon Adapter

Inline Siemens OpenRecon container that aligns one scan with another scan of the same
study, powered by the Neurodesk webapps `edgereg` CLI and the shared
`macros/openrecon_webapp` engine.

Run this app on both scans, in any order, and set `scaninput` to `fixed` for the
reference and `moving` for the scan to align. The first scan returns only its original
images. The scan that completes the pair also returns the aligned images, which have the
slice positions, matrix and pixel size of the reference. Images wait for up to 24 hours
in `/tmp/share`, which has to be a persistent host folder for this to work.

EdgeReg finds an affine transform (shift, rotation, scale and shear). It does not deform
the images locally.

The scans can have different contrasts, matrices and slice directions, but they need to
show the same body part. Each scan has to be one image volume: no echoes, repetitions or
diffusion directions.

## Scanner Parameters

`OpenReconLabel.json` is generated from `openrecon_profile.json` via:

```bash
python3 workflows/openrecon_webapp.py render-label recipes/edgereg/openrecon_profile.json --write
```

| Parameter | Type | Default | Description |
| --- | --- | --- | --- |
| `config` | choice | `edgereg` | Selects the `edgereg` MRD server module |
| `sendoriginal` | boolean | `true` | Returns the original images before running `edgereg` |
| `scaninput` | choice | `fixed` | Whether this scan is the reference or the scan to align |
| `robustfov` | boolean | `false` | Crop the scan to align to the head first |

## Output Contract

1. **Original images** (when `sendoriginal=true`, and always from a scan that waits
   for the other one).
2. **Aligned images** (`_edgereg`): the scan to align on the slices of the reference.

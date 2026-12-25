# elastix OpenRecon Adapter

Inline Siemens OpenRecon container that aligns one scan with another scan of the same
study, powered by the Neurodesk webapps `elastix` CLI and the shared
`macros/openrecon_webapp` engine.

Run this app on both scans, in any order, and set `scaninput` to `fixed` for the
reference and `moving` for the scan to align. The first scan returns only its original
images. The scan that completes the pair also returns the aligned images, which have the
slice positions, matrix and pixel size of the reference. Images wait for up to 24 hours
in `/tmp/share`, which has to be a persistent host folder for this to work.

elastix finds a shift and a rotation. The affine and B-spline modes of the CLI are not
offered on the scanner, because they did not align the T1w with the FLAIR images in our
test.

The scans can have different contrasts, matrices and slice directions, but they need to
show the same body part. Each scan has to be one image volume: no echoes, repetitions or
diffusion directions.

## Scanner Parameters

`OpenReconLabel.json` is generated from `openrecon_profile.json` via:

```bash
python3 workflows/openrecon_webapp.py render-label recipes/elastix-webapp/openrecon_profile.json --write
```

| Parameter | Type | Default | Description |
| --- | --- | --- | --- |
| `config` | choice | `elastix` | Selects the `elastix` MRD server module |
| `sendoriginal` | boolean | `true` | Returns the original images before running `elastix` |
| `scaninput` | choice | `fixed` | Whether this scan is the reference or the scan to align |
| `resolutions` | int | `3` | Number of resolution levels |

## Output Contract

1. **Original images** (when `sendoriginal=true`, and always from a scan that waits
   for the other one).
2. **Aligned images** (`_elastix`): the scan to align on the slices of the reference.

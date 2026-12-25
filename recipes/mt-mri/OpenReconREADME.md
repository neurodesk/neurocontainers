# MT-MRI OpenRecon Adapter

Inline Siemens OpenRecon container for magnetization transfer maps, powered by the
Neurodesk webapps `mt-mri` CLI and the shared `macros/openrecon_webapp` engine.

The images come from separate scans of one study: MT-weighted, PD-weighted and, for
MTsat, T1-weighted 3D spoiled gradient echo. Run this app on each scan, in any order,
and set `scaninput` to what the scan is. The scans need the same slice position and
matrix. The first scans return only their original images; the scan that completes the
set returns the maps. Images wait for up to 24 hours in `/tmp/share`, which has to be a
persistent host folder for this to work.

- Repetition times and flip angles are read from the scan headers.
- Send one echo per scan. A multi-echo scan stops with an error.
- Scans are not aligned with each other and there is no B1+ correction. The CLI and the
  web app can use a B1+ map.
- Values outside the ranges below, which occur in air and at edges, are limited to them.

## Scanner Parameters

`OpenReconLabel.json` is generated from `openrecon_profile.json` via:

```bash
python3 workflows/openrecon_webapp.py render-label recipes/mt-mri/openrecon_profile.json --write
```

| Parameter | Type | Default | Description |
| --- | --- | --- | --- |
| `config` | choice | `mtmri` | Selects the `mtmri` MRD server module |
| `sendoriginal` | boolean | `true` | Returns the original images before running `mt-mri` |
| `scaninput` | choice | `mtw` | Which of the scans this is |
| `mode` | choice | `mtsat` | MTsat, T1, R1 and MTR from three scans, or MTR from two |
| `angle` | choice | `tangent` | Flip angle approximation |

## Output Contract

1. **Original images** (when `sendoriginal=true`, and always from a scan that waits
   for another one).
2. **MTsat** (`_MTsat`, p.u., -10.24 to 30.71), **T1** (`_T1`, s, 0 to 8.19), **R1**
   (`_R1`, 1/s, 0 to 8.19) and **MTR** (`_MTR`, %, -102.4 to 102.35): 12-bit pixels
   with a DICOM rescale.
3. **Valid voxels** (`_MT_valid`): `0`/`1`.

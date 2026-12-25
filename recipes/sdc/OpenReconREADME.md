# EPI Distortion Correction OpenRecon Adapter

Inline Siemens OpenRecon container for EPI distortion correction, powered by the
Neurodesk webapps `sdc` CLI (PyHySCO) and the shared `macros/openrecon_webapp` engine.

It needs two EPI scans with the same slices and protocol but opposite phase encoding, for
example A>>P and P>>A. Run this app on both, in any order, and set `scaninput` to
`image1` for one and `image2` for the other. The first scan returns only its original
images. The scan that completes the pair also returns both corrected volumes. Images wait
for up to 24 hours in `/tmp/share`, which has to be a persistent host folder for this to
work.

- Only the **first volume** of each scan is used and corrected. For diffusion scans this is
  the b=0 volume. The other volumes are not corrected.
- There is no field map output, because the images do not carry the readout time. The
  corrected images do not depend on it.

## Scanner Parameters

`OpenReconLabel.json` is generated from `openrecon_profile.json` via:

```bash
python3 workflows/openrecon_webapp.py render-label recipes/sdc/openrecon_profile.json --write
```

| Parameter | Type | Default | Description |
| --- | --- | --- | --- |
| `config` | choice | `sdc` | Selects the `sdc` MRD server module |
| `sendoriginal` | boolean | `true` | Returns the original images before running `sdc` |
| `scaninput` | choice | `image1` | Which of the two scans this is |
| `pedir` | choice | `j` | Phase-encoding axis in the images |

## Output Contract

1. **Original images** (when `sendoriginal=true`, and always from a scan that waits
   for the other one).
2. **Corrected volume of `image1`** (`_sdc1`) and **of `image2`** (`_sdc2`), both on the
   slices of the EPI scans.

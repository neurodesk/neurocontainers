# EPI Distortion Correction OpenRecon Adapter

Inline Siemens OpenRecon container for EPI distortion correction, powered by the
Neurodesk webapps `sdc` CLI (PyHySCO) and the shared `macros/openrecon_webapp` engine.

It needs two EPI scans with the same slices, echo spacing and matrix (at least 3 slices) but
opposite phase encoding, for example A>>P and P>>A. Run this app on both, in any order, and set `scaninput` to
`image1` for one and `image2` for the other. The first scan returns only its original
images. The scan that completes the pair also returns both corrected volumes. Images wait
for up to 24 hours in `/tmp/share`, which has to be a persistent host folder for this to
work. A completed pair is then forgotten, so the next pair of the study needs both of its scans.

- Only **one volume** of each scan is used and corrected: the first with b=0 if the images
  carry b-values, otherwise the first one. The other volumes are not corrected. A diffusion
  scan without a b=0 volume, or a scan with several magnitude series, is refused.
- The images usually say how they were phase encoded. The app then refuses two scans with the
  same direction, with different readout times, or with another axis than `pedir`. If the
  images do not say it, the comment of the corrected images states that it was **not
  checked**. A wrong axis or a wrong pair gives plausible but wrong images.
- `pedir` is an axis of the image, not of the patient. A-P is the image columns in an axial
  scan but the image rows in a sagittal one, and rotated images swap them. The value of the
  scan that completes the pair counts.
- PyHySCO scales both images to a common range. The app undoes this, so the corrected images
  have the intensity scale of the scans.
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
| `pedir` | choice | `j` | Phase-encoding axis in the images: `j` columns, `i` rows |

## Output Contract

1. **Original images** (when `sendoriginal=true`, and always from a scan that waits
   for the other one).
2. **Corrected volume of `image1`** (`_sdc1`) and **of `image2`** (`_sdc2`), each with
   the header of the scan it was made from.

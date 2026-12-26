# EPI Distortion Correction OpenRecon Adapter

Inline Siemens OpenRecon container for EPI distortion correction, powered by the
Neurodesk webapps `sdc` CLI (PyHySCO) and the shared `macros/openrecon_webapp` engine.

It needs two EPI scans with the same slices, echo spacing and matrix (at least 3 slices) but
opposite phase encoding, for example A>>P and P>>A. Run this app on both, in any order, and
set `scaninput` to `image1` for one and `image2` for the other. With FIRE, the configuration
that comes with the package says `image1`, so change it to `image2` for the opposite scan.
Two scans with the same value never make a pair: the second replaces the first. The first
scan returns only its original images. The scan that completes the pair returns both
corrected volumes. Images can be paired for up to 24 hours. They wait in `/tmp/share`, which
has to be a persistent host folder for this to work, and older ones are deleted when the
next scan arrives. A completed pair is forgotten, so the next pair of the study needs
both of its scans. If the second scan is refused, the first one keeps waiting and only the
second is repeated.

- Only **one volume** of each scan is used and corrected: the first with b=0 (up to 50
  s/mm²) if the scan carries b-values, otherwise the first one. The other volumes are not
  corrected. A diffusion scan without a b=0 volume, or a scan with several magnitude series,
  is refused.
- The images usually say how they were phase encoded. The app then refuses two scans with
  the same direction, with different readout times, or with another axis than `pedir`. What
  the images do not say is listed as **not checked** in the comment of the corrected images.
  A wrong axis or a wrong pair gives plausible but wrong images.
- `pedir` is an axis of the image, not of the patient. A-P is the image columns in an axial
  scan but the image rows in a sagittal one, and rotated images swap them. The value of the
  scan that completes the pair counts.
- PyHySCO scales both images to a common range. The app undoes this, so the corrected images
  have the intensity scale of the scans.
- There is no field map output, because it needs the readout time and the sign of the phase
  encoding, which images do not always carry. The corrected images depend on neither.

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

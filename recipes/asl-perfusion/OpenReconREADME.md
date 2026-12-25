# ASL Perfusion OpenRecon Adapter

Inline Siemens OpenRecon container for cerebral blood flow (CBF) maps from
single-delay pCASL, powered by the Neurodesk webapps `asl-perfusion` CLI and the
shared `macros/openrecon_webapp` engine.

- The adapter averages the label and the control images. It does not correct motion.
- **The timing comes from the operator.** Enter the post-label delay and labelling
  duration of the protocol; they are not read from the images.
- One post-label delay is used for all slices, which suits 3D readouts. In 2D
  multi-slice scans the later slices have a longer delay, so their CBF is biased.
- The raw images are needed, not the perfusion-weighted images the scanner computes.
- If the CBF map is mostly negative, label and control are swapped: choose the other
  order in `scaninput`.

If M0 is a separate scan, run this app on both scans of the study, in any order. The
first scan returns only its original images. The scan that completes the set returns
the maps. Images wait for up to 24 hours in `/tmp/share`, which has to be a
persistent host folder for this to work.

## Scanner Parameters

`OpenReconLabel.json` is generated from `openrecon_profile.json` via:

```bash
python3 workflows/openrecon_webapp.py render-label recipes/asl-perfusion/openrecon_profile.json --write
```

| Parameter | Type | Default | Description |
| --- | --- | --- | --- |
| `config` | choice | `aslperfusion` | Selects the `aslperfusion` MRD server module |
| `sendoriginal` | boolean | `true` | Returns the original images before running `asl-perfusion` |
| `scaninput` | choice | `m0lc` | What the scan contains: M0 with pairs, pairs alone, or M0 alone, and which image of a pair comes first |
| `delay` | double | `1800` | Post-label delay in ms |
| `duration` | double | `1800` | Labelling duration in ms |
| `efficiency` | choice | `0.85` | Labelling efficiency |
| `bloodt1` | double | `1650` | T1 of blood in ms |
| `partition` | double | `0.9` | Blood-brain partition coefficient in mL/g |
| `floor` | double | `0` | Minimum M0 signal in scanner units |

## Output Contract

1. **Original images** (when `sendoriginal=true`, and always from a scan that waits
   for another one).
2. **CBF map** (`_CBF`): `OR_CBF`, 12-bit pixels with a DICOM rescale to
   ml/100g/min, limited to -100 to 309.5.
3. **Valid voxels** (`_CBF_valid`): `OR_CBF_VALID`, `0`/`1`.

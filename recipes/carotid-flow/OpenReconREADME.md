# Carotid Flow OpenRecon Adapter

Inline Siemens OpenRecon container that finds both carotid arteries in a
phase-contrast cine of the neck and measures their flow, powered by the Neurodesk
webapps `carotid-flow` CLI and the shared `macros/openrecon_webapp` engine.

The app needs the magnitude and the phase images of one retrospectively or
prospectively gated phase-contrast cine: one slice, at least four cardiac frames.
Reconstruct both in the same scan. Speed or complex-difference images do not work.

**Enter the VENC of the protocol.** The images do not carry it, and a wrong VENC
scales every velocity and flow value by the same factor.

Use an axial slice in the usual head-first supine orientation. Check the two labels on
the magnitude images before you use a flow value.

## Scanner Parameters

`OpenReconLabel.json` is generated from `openrecon_profile.json` via:

```bash
python3 workflows/openrecon_webapp.py render-label recipes/carotid-flow/openrecon_profile.json --write
```

| Parameter | Type | Default | Description |
| --- | --- | --- | --- |
| `config` | choice | `carotidflow` | Selects the `carotidflow` MRD server module |
| `sendoriginal` | boolean | `true` | Returns the original images before running `carotid-flow` |
| `venc` | double | `0` | VENC in cm/s. Must be entered; `0` stops the run with an error |
| `candidate` | double | `99.9` | Velocity percentile that a carotid candidate must reach |
| `tiltlimit` | double | `30` | Largest head tilt in degrees |
| `minseparation` | double | `5` | Smallest distance between the arteries in pixels |

## Output Contract

1. **Original magnitude and phase images** (when `sendoriginal=true`).
2. **Carotid labels** (`_carotids`): left `1`, right `2`.
3. **Velocity variability** (`_variability`): one image, rounded to whole numbers.

The measured flow is in the image comments of the results.

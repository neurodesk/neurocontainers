# PC-MRI Flow OpenRecon Adapter

Inline Siemens OpenRecon container for blood and CSF flow from 2D cine phase-contrast
MRI, powered by the Neurodesk webapps `pc-flow` CLI and the shared
`macros/openrecon_webapp` engine.

The app needs the magnitude and the phase images of one retrospectively or
prospectively gated phase-contrast cine: one slice, at least four cardiac frames.
Reconstruct both in the same scan. Speed or complex-difference images do not work.

**Enter the VENC of the protocol.** The images do not carry it, and a wrong VENC
scales every velocity and flow value by the same factor.

Vessels are detected automatically. Check the outlines on the magnitude images before
you use a flow value.

## Scanner Parameters

`OpenReconLabel.json` is generated from `openrecon_profile.json` via:

```bash
python3 workflows/openrecon_webapp.py render-label recipes/pc-flow/openrecon_profile.json --write
```

| Parameter | Type | Default | Description |
| --- | --- | --- | --- |
| `config` | choice | `pcflow` | Selects the `pcflow` MRD server module |
| `sendoriginal` | boolean | `true` | Returns the original images before running `pc-flow` |
| `venc` | string | `auto` | VENC in cm/s. Must be entered; `auto` stops the run with an error |
| `phaseencoding` | choice | `siemens_unsigned_4096` | Pixel range of the phase images |
| `background` | choice | `auto` | Background phase correction |
| `unwrap` | choice | `off` | Aliasing correction |
| `rrinterval` | double | `0` | RR interval in ms, for the stroke volume |
| `vesselthreshold` | double | `15` | Vessel threshold in % of the VENC |
| `minarea` | double | `4` | Smallest vessel in mm2 |

## Output Contract

1. **Original magnitude and phase images** (when `sendoriginal=true`).
2. **Mean velocity** (`_mean_velocity`), **peak speed** (`_peak_speed`) and
   **background offset** (`_background_offset`): one image each, 12-bit pixels with a
   DICOM rescale to cm/s.
3. **Vessels** (`_vessels`): one label per detected vessel.

The measured flow is in the image comments of the results.

# LimbStack OpenRecon Adapter

Inline Siemens OpenRecon container that joins axial slabs of an arm or leg, powered by the
Neurodesk webapps `limbstack` CLI and the shared `macros/openrecon_webapp` engine.

Run this app on every slab with the same protocol and set `scaninput` to the number of the
slab. From the first slab on, each scan returns all slabs received so far as one series, so
the last scan returns the whole limb. Images wait for up to 24 hours in `/tmp/share`,
which has to be a persistent host folder for this to work.

The muscle diffusion and ultrashort-echo-time functions of the CLI and the web app are not
available on the scanner.

## Scanner Parameters

`OpenReconLabel.json` is generated from `openrecon_profile.json` via:

```bash
python3 workflows/openrecon_webapp.py render-label recipes/limbstack/openrecon_profile.json --write
```

| Parameter | Type | Default | Description |
| --- | --- | --- | --- |
| `config` | choice | `limbstack` | Selects the `limbstack` MRD server module |
| `sendoriginal` | boolean | `true` | Returns the original images before running `limbstack` |
| `scaninput` | choice | `slab1` | Which slab this scan is |
| `bodypart` | choice | `leg` | Leg or arm |
| `blend` | choice | `linear` | What to show where slabs overlap |

## Output Contract

1. **Original images** (when `sendoriginal=true`, and always from a scan that waits
   for the first slab).
2. **Joined slabs** (`_stitched`) with their own slice positions.
3. **Limb mask** (`_limb_mask`): `0`/`1` on the same slices.

# ANTs DenoiseImage OpenRecon Adapter

Inline Siemens OpenRecon image filter. It runs the portable `ants-denoise`
command line from neurodesk/webapps (ANTs DenoiseImage in WebAssembly) through
the shared `macros/openrecon_webapp` engine.

## Scanner Parameters

`OpenReconLabel.json` is generated from `openrecon_profile.json` via:

```bash
python3 workflows/openrecon_webapp.py render-label recipes/ants-denoise/openrecon_profile.json --write
```

| Parameter | Type | Default | Description |
| --- | --- | --- | --- |
| `config` | choice | `antsdenoise` | Selects the `antsdenoise` MRD server module |
| `sendoriginal` | boolean | `true` | Emits restamped original images before invoking `ants-denoise` |
| `noisemodel` | choice | `Gaussian` | `Gaussian` is the ANTs default, `Rician` is for low-SNR magnitude images |
| `searchradius` | int | `1` | `1` or `2` voxels. `2` removes more noise and takes about 3 times as long |

The filter uses one CPU core. The command line defaults to a search radius of 2.
The scanner default is 1 to shorten the run time.

On a 160 x 192 x 192 T1w volume on a busy computer, the filter took about
8 minutes with radius 1 and 16 minutes with radius 2. The adapter stops the
command line after 30 minutes. Test larger volumes on the scanner computer
before you use them.

## Output Contract

1. **Restamped originals** (when `sendoriginal=true`): sent before CLI execution.
2. **Denoised series** (`_denoised`): `DERIVED\PRIMARY\M\OR_ANTSDENOISE`,
   `Keep_image_geometry=1`, `DataRole=Image`, exact source grid verified,
   source scalar dtype preserved without integer wrap-around.

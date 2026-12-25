# niimath OpenRecon Adapter

Inline Siemens OpenRecon image filter. It runs the portable `niimath` command
line from neurodesk/webapps through the shared `macros/openrecon_webapp`
engine.

The container holds two niimath builds:

- `niimath` on `PATH` is the native build of rordenlab/niimath. Use it for
  command-line work.
- `/opt/niimath-webapp/niimath` is the WebAssembly build that the adapter runs.
  It ships the `scanner.json` descriptor that the adapter verifies. Its results
  differ from the native build by floating-point rounding.

The adapter is in the x86_64 image only.

## Scanner Parameters

`OpenReconLabel.json` is generated from `openrecon_profile.json` via:

```bash
python3 workflows/openrecon_webapp.py render-label recipes/niimath/openrecon_profile.json --write
```

| Parameter | Type | Default | Description |
| --- | --- | --- | --- |
| `config` | choice | `niimath` | Selects the `niimath` MRD server module |
| `sendoriginal` | boolean | `true` | Emits restamped original images before invoking `niimath` |
| `filter` | choice | `smooth-1mm` | `smooth-1mm` to `smooth-4mm` (Gaussian, sigma in mm), `fmedian` (3 x 3 x 3 median) or `unsharp` |

The `sobel`, `otsu` and `binarize` presets of the command line are not offered.
Their output has a different intensity range from the source, and the returned
series keeps the source window settings.

## Output Contract

1. **Restamped originals** (when `sendoriginal=true`): sent before CLI execution.
2. **Filtered series** (`_niimath`): `DERIVED\PRIMARY\M\OR_NIIMATH`,
   `Keep_image_geometry=1`, `DataRole=Image`, exact source grid verified,
   source scalar dtype preserved without integer wrap-around.

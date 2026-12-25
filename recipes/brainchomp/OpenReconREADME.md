# Brainchomp OpenRecon Adapter

Inline Siemens OpenRecon container for brain extraction on mouse and rat MRI,
powered by the Neurodesk webapps `brainchomp` CLI (MeshNet on CPU WebAssembly)
through the shared `macros/openrecon_webapp` engine.

It is meant for rodent scans on Siemens scanners that support OpenRecon. Bruker
ParaVision has no OpenRecon interface, so use the CLI or the web app for that
data. The network expects true voxel sizes: do not scale the field of view up to
human dimensions. **Do not use it on human images.**

## Scanner Parameters

`OpenReconLabel.json` is generated from `openrecon_profile.json` via:

```bash
python3 workflows/openrecon_webapp.py render-label recipes/brainchomp/openrecon_profile.json --write
```

| Parameter | Type | Default | Description |
| --- | --- | --- | --- |
| `config` | choice | `brainchomp` | Selects the `brainchomp` MRD server module |
| `sendoriginal` | boolean | `true` | Returns the original images before running `brainchomp` |
| `opening` | integer | `4` | Opening radius in 0.1 mm steps (0 to 10; 0 disables it) |

## Output Contract

1. **Restamped originals** (when `sendoriginal=true`): sent before CLI execution.
2. **Extracted brain** (`_brain`): `DERIVED\PRIMARY\M\OR_CHOMP_BRAIN`,
   `Keep_image_geometry=1`, source scalar dtype preserved.
3. **Brain mask** (`_brain_mask`): `DERIVED\PRIMARY\M\OR_CHOMP_MASK`,
   `Keep_image_geometry=1`, `int16` (`0`/`1`).

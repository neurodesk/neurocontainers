# TotalSegmentator MR OpenRecon Adapter

Inline Siemens OpenRecon container that segments a reconstructed body MR series.
It runs the portable `totalsegmentator` command line from neurodesk/webapps
(ONNX Runtime on the CPU) through the shared `macros/openrecon_webapp` engine.
All models are in the image.

This recipe is separate from `recipes/totalsegmentator`, which installs the
original Python package with PyTorch and downloads its weights at run time.

## Scanner Parameters

`OpenReconLabel.json` is generated from `openrecon_profile.json` via:

```bash
python3 workflows/openrecon_webapp.py render-label recipes/totalsegmentator-mr/openrecon_profile.json --write
```

| Parameter | Type | Default | Description |
| --- | --- | --- | --- |
| `config` | choice | `totalsegmentatormr` | Selects the `totalsegmentatormr` MRD server module |
| `sendoriginal` | boolean | `true` | Emits restamped original images before the segmentation starts |
| `resolution` | choice | `fast` | `fast` runs one 3 mm model. `full` runs two 1.5 mm models and is much slower |

The task is fixed to `total_mr` with all structures. The command line also has
a `vertebrae_mr` task and structure subsets. They are not offered, because they
are only valid with some resolutions and a wrong combination would fail on the
scanner.

On a 320 x 144 x 160 abdominal volume with 8 threads on a busy computer, `fast`
took about 1.5 minutes and `full` took 20 minutes. The adapter stops the command
line after 30 minutes, so test `full` on the scanner computer before you use it.

The adapter accepts one magnitude volume per run. For Dixon or multi-echo
protocols, select one contrast.

## Output Contract

1. **Restamped originals** (when `sendoriginal=true`): sent before CLI execution.
2. **Segmentation** (`_totalseg_mr`): `DERIVED\PRIMARY\M\OR_TOTALSEG_MR`,
   `Keep_image_geometry=1`, `int16` label values on the source grid, source
   `RescaleSlope`/`RescaleIntercept` removed, window set to the label range.

Label values are the `total_mr` classes of TotalSegmentator v2, for example 1
spleen, 2 right kidney, 3 left kidney, 5 liver, 19 vertebrae and 23 aorta. The
[class list](https://github.com/wasserth/TotalSegmentator#class-details) has all
50. The per-structure volume table of the command line is not sent to the
scanner.

# Deface OpenRecon Adapter

Inline Siemens OpenRecon container that removes the face from head MRI, powered by the
Neurodesk webapps `deface` CLI and the shared `macros/openrecon_webapp` engine.

**The original images still show the face.** They stay on the scanner, and this app returns
them as well unless `sendoriginal` is off. Share only the series that ends in `_defaced`.
The app changes the pixels only: names, dates and other patient data in the DICOM header are
not removed. Look at every defaced series before you share it.

| `method` | What is left | Eyes, nose and mouth removed |
| --- | --- | --- |
| `allineate` | Most of the head without face, front of the neck and ears | 87 %, 100 %, 100 % |
| `mindgrab8` | The brain with a border of 8 mm | 88 %, 100 %, 100 % |
| `mindgrab` | The brain only | eyes 100 %, only one head tested |

The last column is the median over 14 T1w, T2w and PD-weighted heads of the IXI dataset. The
part of the eye region that is left is mostly behind the eyes, next to the brain. The largest
loss of brain was 0.1 ml. The neural network of the `mindgrab` methods takes 7 to 8 minutes
on four CPU cores.

The `robustfov` methods of the CLI and the web app crop slices of the neck. They would not
fit the slices of the scan and are not available on the scanner.

## Scanner Parameters

`OpenReconLabel.json` is generated from `openrecon_profile.json` via:

```bash
python3 workflows/openrecon_webapp.py render-label recipes/deface/openrecon_profile.json --write
```

| Parameter | Type | Default | Description |
| --- | --- | --- | --- |
| `config` | choice | `deface` | Selects the `deface` MRD server module |
| `sendoriginal` | boolean | `true` | Returns the original images before running `deface` |
| `method` | choice | `allineate` | How to remove the face, see above |

## Output Contract

1. **Original images** (when `sendoriginal=true`), **with the face**.
2. **Defaced images** (`_defaced`) on the slices of the scan. All voxels that are left keep
   their value.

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
loss of brain was 0.1 ml. All methods take about the same time, see below.

The `robustfov` methods of the CLI and the web app crop slices of the neck. They would not
fit the slices of the scan and are not available on the scanner.

## Input

One 3D head scan with at least 10 slices and one magnitude image per slice. A scan with several
magnitude series, for example several echoes, is refused.

The scan has to cover the whole head from front to back and must reach at least 2 cm below both
eyes. When a scan ends at the eyes, the template can land some centimetres too high or too low
and the eyes are left, also in a head with the right orientation. Such a scan is refused.

## Check Before Sending

The template can land on the wrong part of the head, for example because the orientation in the
header is wrong or because the head moved. The face is then left. So the command line checks every
result before it writes it:

- The scan must reach far enough below the eyes, see above.
- The registered template must fit the head, each eye and each slice through the eyes, and clearly
  better than a template that faces backwards.
- The brain found by the neural network, which needs no template, must lie where the template has it.
- At most 25 % of each eye may be left, and 10 % of the rest of the face from the forehead to
  the bottom of the nose. The check does not cover the mouth and the chin.

If one of them fails, the scan returns its original images and an error with the words
`Not defaced` and the reason, and no `_defaced` series. With `sendoriginal` off it then returns no images.
The check needs the neural network for every method, so a run takes about 9 minutes on four CPU
cores. The network is stopped after 15 minutes. On a much slower computer every scan would
therefore end with an error and without a `_defaced` series.

The check is an estimate, so look at every series. An eye that moved by about 1 cm during the
scan can still be left in part. Strong movement, also of 2 cm, can leave a ghost of both eyes
over the front of the brain. Do not share such a series. The check may also refuse a good result, for example from a thin block of
slices, an image with strong wraparound or movement ghosts, a very dark face, or a patient with
strong atrophy or fluid around the brain. Then use another scan.

The field of view must be longer than the head from front to back. Otherwise the face can fold
onto the back of the brain, where no method can remove it, and the check may not notice.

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

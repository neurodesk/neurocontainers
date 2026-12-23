# ME-ICA RS OpenRecon

This adapter receives reconstructed multi-echo fMRI magnitude images, separates
them by echo and repetition, writes one 4D NIfTI time series per echo, and runs
[meica-rs](https://github.com/niivue/meica-rs), the Rust port of
[tedana](https://tedana.readthedocs.io/en/stable/). It returns the denoised BOLD
series and, on request, the optimally combined series, parameter maps and ICA
component maps.

It is separate from the `meica` OpenRecon package, which runs the original
ME-ICA v4. Both can process the same scan.

## Input

The input must be reconstructed magnitude multi-echo EPI with at least three
echoes. ICA needs enough volumes to separate components, so use complete fMRI
runs. The adapter stops with an error if the images contradict each other:

- **Echoes** are separated by `EchoNumber`, MRD `contrast`, `EchoTime` or series
  index, whichever first differs between images. All echoes need the same number
  of volumes, the same repetition counters, and time stamps that agree within half
  a repetition time.
- **Echo times** come from the image `EchoTime`, which must agree within each echo
  and increase from echo to echo. The MRD sequence header is used only if no image
  has an `EchoTime`, or to recover the decimals of rounded values.
- **Repetition time** comes from the spacing of the acquisition time stamps. If
  the time stamps are missing or irregular, the adapter uses the MRD header TR,
  which is in milliseconds. For a 3D EPI the header can hold the excitation TR
  instead of the volume TR. Motion correction stops with an error if the
  repetition time is missing or over 60 s. `MeicaRsRepetitionTimeSource` records
  the source.
- **Geometry** must be the same for every volume of every echo, within 0.1 mm.
  Pixel directions come from `ImageRowDir`, `ImageColumnDir` and `ImageSliceDir`
  if the images have them, and otherwise from the MRD image header. If prospective
  motion correction changes the slice positions during the run, the run is
  rejected.
- **Slices** are ordered by position, not by slice number. They must be complete,
  evenly spaced and without duplicates.
- **Run length** is limited to 65,535 slices x volumes, the largest image number
  that MRD can store. Longer runs are rejected before processing.

The adapter excludes phase images, single-band references (`SBRef`) and
acquisitions marked `NOISE` in `ImageTypeValue4` or the Siemens `IceMiniHead`.

## UI parameters

| GUI label | Parameter id | Default | Description |
| --- | --- | --- | --- |
| config | `config` | `meica_rs` | Selects the ME-ICA RS server module. |
| Send original images | `sendoriginal` | `true` | Return the incoming images before processing starts. |
| Motion correction | `moco` | `true` | Correct head motion in all echoes with niimath, detect dummy scans, and mask the brain with MindGrab. |
| Decision tree | `tree` | `tedana_orig` | Rules that accept or reject components: `tedana_orig`, `meica`, `minimal`, `motion_aroma` or `motion_f`. |
| PCA components | `tedpca` | `aic` | Criterion for the number of components: `aic` keeps the most, then `kic`, then `mdl`. |
| Dummy scans | `dummyscans` | `0` | Volumes to drop from the start, 0 to 9999. See [Dummy scans](#dummy-scans). |
| ICA seed | `seed` | `42` | Random seed, 0 to 2147483647. The same seed repeats a result. |
| ICA iterations | `maxit` | `500` | Maximum iterations for one ICA attempt, 1 to 5000. |
| ICA restarts | `maxrestart` | `10` | Maximum further attempts with a new seed, 0 to 100. |
| CPU threads | `nthreads` | `0` | Threads for the ICA denoising, 0 to 64. `0` uses all available cores. |
| Send optimal combination | `sendoptcom` | `false` | Also return the optimally combined series before denoising. |
| Send maps | `sendmaps` | `t2star` | Maps to return: `none`, `t2star`, `s0`, `mask`, `t2star_s0`, `t2star_mask`, `s0_mask` or `all`. |
| Send ICA components | `sendcomponents` | `none` | Component maps to return: `none`, `accepted` or `all`. |
| Mask | `maskmode` | `auto` | `auto` masks the brain. `phantom` keeps everything brighter than the background. See [Phantoms](#phantoms). |

A value outside these lists stops processing with an error. The original images
are still returned.

### Motion trees

`motion_aroma` and `motion_f` also reject components that follow head motion.
They use the motion confounds that motion correction generates, so they stop
with an error if `moco` is `false`. They apply tedana's demonstration trees,
whose criteria upstream has not validated on real data.

### Dummy scans

| `dummyscans` | `moco=true` | `moco=false` |
| --- | --- | --- |
| `0` | Dummy scans are detected and removed | No volumes are removed |
| 1 or more | Exactly that many volumes are removed | Exactly that many volumes are removed |

The scanner cannot run motion correction and also switch off the detection. If you
need motion correction with every volume kept, run `meica` on the exported images
from the command line.

If N of T volumes are removed, the returned time series have T − N volumes
numbered from repetition 0. Each volume keeps the header and acquisition time
stamp of the volume it came from, so the first one has the time stamp of source
repetition N. Shift the onset times of a task design by `MeicaRsTimeOffsetSeconds`.

### Phantoms

Automatic masking looks for a brain: MindGrab with motion correction, an EPI
intensity mask without it. On a phantom it can fail, or keep only part of the
phantom without an error. Set `maskmode` to `phantom` for a phantom. Motion
correction stays active if `moco` is `true`.

The phantom mask is made from the mean first echo. A triangle threshold on its
histogram separates the phantom from the background noise. Isolated speckles are
removed, one-voxel gaps are closed and enclosed holes are filled, so air bubbles
inside the phantom are part of the mask. If the image has no recognizable
background, for example because the phantom fills it, all nonzero voxels are used
and the server log says so. A dim part of such a phantom can be mistaken for
background and left out. Ghosts and other artifacts brighter than the noise
can be part of the mask.

## Output series

Originals include reference, noise and phase images. They are sent before
processing, so they remain available if processing fails.

| Output | Series name | Product token | Stored values |
| --- | --- | --- | --- |
| Original images | `MEICARS original magnitude te1`, `... SBRef magnitude te1`, `... phase te1` | source | unchanged |
| Denoised BOLD | `MEICARS denoised BOLD` | `OR_MEICARS_BOLD` | Scanner units, scaled to the series maximum |
| Optimal combination | `MEICARS optcom BOLD` | `OR_MEICARS_OPTCM` | Scanner units, same scaling as the denoised series |
| T2* | `MEICARS T2* map` | `OR_MEICARS_T2S` | ms in steps of 0.1, up to 409.5 ms |
| S0 | `MEICARS S0 map` | `OR_MEICARS_S0` | Scanner units, scaled to the 99.5th percentile |
| Good echo count | `MEICARS good echo count` | `OR_MEICARS_MASK` | Number of echoes with good signal, 0 outside the mask |
| Accepted components | `MEICARS ICA accepted` | `OR_MEICARS_ACC` | Standardized regression weights in steps of 0.001 |
| All components | `MEICARS ICA all` | `OR_MEICARS_ICA` | Standardized regression weights in steps of 0.001 |

Original names end with the source series name. They are truncated to leave room
for the scanner's `_openrecon` suffix in the 64-character DICOM limit.

All derived pixels are 12-bit `uint16`. DICOM `RescaleSlope` and
`RescaleIntercept` recover the values, so quantify data only in software that
applies them. `DataRole` marks every derived image as quantitative, which tells the
scanner not to normalize the pixels. Values outside the range are clipped, and
`MeicaRsDisplayClippedVoxels` counts them. In the BOLD series, only negative
values can be clipped. If the optimal combination is also returned, the larger
of the two maxima sets the scaling of both series.

Component maps store zero at pixel 2048, and pixel 0 is padding. Their window shows
weights from -0.5 (black) to 0.5 (white). It needs a viewer that applies the DICOM
`VOILUTFunction` `LINEAR_EXACT`. Other viewers show the maps in black and white
only, so widen the window there. Each component is
one repetition. `MeicaRsComponentName` holds tedana's name (`ICA_00`, `ICA_01`,
...) and `MeicaRsComponentClassification` holds `accepted` or `rejected`. The
accepted series is numbered without gaps, so use the name to identify a component.
The values are regression weights of standardized data on standardized component
time courses. They are not z-statistics. If no component is accepted, the
accepted series is omitted.

If no component is rejected, the denoised series equals the optimal combination.
The server log reports this.

## Output metadata

Derived images carry `DERIVED\PRIMARY\M\<product token>`. Their metadata also
records:

- `MeicaRsInputTimepoints`, `MeicaRsDummyScans`, `MeicaRsOutputTimepoints` and
  `MeicaRsTimeOffsetSeconds`
- `MeicaRsAcceptedComponents` and `MeicaRsRejectedComponents`
- the meica-rs version, container version, all parameters, echo times and
  repetition time

Derived images have no `EchoTime` or echo number, because each combines all echoes.
The echo times are in `OpenReconParameters`.

Each derived series has a new series identity. The scanner allocates the final
SOP Instance UIDs, so that it can combine images into Enhanced MR frames. Check
Image Type, UIDs, rescaling and provenance in scanner exports.

## Scanner and command line

On the scanner, ME-ICA RS processes one complete run with the parameters above and
returns images. The `meica` command line tool in the same container has more options.
These are not available on the scanner: motion correction without dummy scan
detection (see [Dummy scans](#dummy-scans)), `--external` regressors,
custom decision tree files, tedana's `demo_external_*` trees, a custom `--mask`
file and `--denoise`. The adapter also does not return motion confounds, PCA
results or component time courses. Run `meica` from the `meica-rs` container on
exported images to get them.

ME-ICA RS is a research tool and is not intended for standard clinical use.

## Open source development

The source of this OpenRecon package is in the NeuroContainers repository:
https://github.com/neurodesk/neurocontainers/tree/main/recipes/meica-rs

meica-rs documentation and source: https://github.com/niivue/meica-rs

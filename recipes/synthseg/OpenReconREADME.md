# SynthSeg OpenRecon

SynthSeg segments brain MRI scans of any contrast and resolution without
retraining or preprocessing. It is trained purely on synthetic data generated
with domain randomisation, which is what makes a single network usable on
whatever contrast the scanner happens to produce. The OpenRecon configuration
runs `mri_synthseg` inline on the reconstructed image stream and returns a
derived label-map series named `<source>_synthseg`.

The container packages `mri_synthseg` and the trained weights published with
FreeSurfer 8.3.0. The scanner GUI exposes the three MRI networks (SynthSeg 2.0,
SynthSeg-robust 2.0, SynthSeg 1.0), the cortical parcellation network and the
automated QC network. Photo-SynthSeg is installed in the container but is not
offered in the scanner GUI, because it segments 3D-reconstructed dissection
photographs rather than MR images.

## Input and Output

Use this reconstruction pipeline on 3D brain image data. Any contrast works;
no bias correction, skull stripping or intensity normalisation is required.
For an MP2RAGE scan, only the denoised uniform (`UNI-DEN`) contrast is
processed; INV1, INV2, UNI, and other contrasts in the same stream are ignored.
If an MP2RAGE stream has no `UNI-DEN` contrast, the first magnitude image series
is processed instead. Other sequences, including MPRAGE and GRE, are not
filtered by contrast and each magnitude image series is processed normally.

SynthSeg always segments at 1 mm isotropic internally. The wrapper always runs
`mri_synthseg --keepgeom`, so the returned label map is resampled with nearest
neighbour interpolation back onto the incoming MRD slice grid and there is
exactly one output image per source image.

The main derived output is named `<source>_synthseg`, where `<source>` is the
incoming source `SeriesDescription` or, when that is absent, the incoming
`SequenceDescription`. If neither source name is available, the fallback name is
`synthseg`. Most returned scanner series use `OR` as the short OpenRecon suffix.
With `sssegmentheader` enabled (the default), the source-geometry segmentation
stream uses the `openrecon` suffix to mirror `openreconi2iexample`.

By default, OpenRecon returns restamped original images first as
`<source>_original`, then sends one segmentation-header 2D SynthSeg label image
per source image. The originals of every input series go back before SynthSeg
runs, so the scanner keeps them when segmentation fails.

**Pixel values are FreeSurfer label indices, not intensities.** They are passed
through unscaled so they can be looked up in
`$FREESURFER_HOME/FreeSurferColorLUT.txt` (for example 2 = left cerebral white
matter, 17 = left hippocampus, and the 1000/2000 series for cortical parcels).
Only the returned display window is derived from the label range, so the
segmentation is visible without manual windowing.

## GUI Parameters

| GUI label | Parameter id | Type | Default | Description |
| --- | --- | --- | --- | --- |
| config | `config` | choice | `synthseg` | Selects the MRD server configuration. The available GUI option is `synthseg`. |
| Keep original images | `sendoriginal` | boolean | `true` | Return restamped original images before SynthSeg runs. Disable this to return only the derived SynthSeg series. |
| SynthSeg model | `ssmodel` | choice | `synthseg` | Trained network used for segmentation: `synthseg` (SynthSeg 2.0), `robust` (SynthSeg-robust 2.0) or `v1` (SynthSeg 1.0). |
| Cortical parcellation | `ssparc` | choice | `none` | Choose `none`, `desikan`, `glasser`, or `both`. Always return the base SynthSeg map. Add separate Desikan-Killiany, approximate Glasser, or both parcel series. |
| Fast mode | `ssfast` | boolean | `true` | Bypass topological refinement and left/right flipping for a faster prediction. |
| Use GPU | `ssusegpu` | boolean | `false` | Run inference on the reconstruction GPU. CPU inference is the default to avoid GPU memory exhaustion. |
| Crop mode or size | `sscrop` | integer | `0` | Use `-1` to disable cropping, `0` to crop automatically to the non-zero bounding box, or a positive voxel size to crop every RAS axis. Positive values are rounded up to a multiple of 32. |
| CPU threads | `ssthreads` | integer | `8` | TensorFlow inter/intra-op thread count. Valid GUI range: 1 to 64. |
| Region volumes | `ssvolumes` | choice | `none` | `none`, `log`, `report`, `report_female` or `report_male`. `log` writes per-structure volumes in mm3 to the reconstruction log as CSV. The `report` options also return the brain volume report series (research use only). `report` takes the patient sex from the header; `report_female` and `report_male` override it. Saved configs with `true` select `log`. |
| Report QC scores | `ssqc` | boolean | `false` | Run the automated QC network and write per-structure QC scores to the reconstruction log as CSV. |
| Segmentation header | `sssegmentheader` | boolean | `true` | Use the `openreconi2iexample` 2D segmentation-header delivery mode so scanner post-processing targets the segmentation stream. |
| Report age (years) | `ssquantage` | integer | `0` | Patient age for the brain volume report. `0` computes whole years from the header birth date to the study date. Valid GUI range: 0 to 120. |

The Siemens OpenRecon UI accepts at most 14 parameters, so related options
share one choice parameter.

## Model Combinations

| `ssmodel` | `mri_synthseg` flags | Notes |
| --- | --- | --- |
| `synthseg` | (none) | SynthSeg 2.0, the recommended default. |
| `robust` | `--robust` | Slower but more reliable on low-quality clinical scans. `mri_synthseg` forces fast mode for this model, so `ssfast` is reported as enabled regardless of the GUI value. |
| `v1` | `--v1` | The original 2021 SynthSeg model with the 1.0 label set, kept for reproducing older results. |

`ssparc=desikan` or `ssparc=both` adds `--parc` and loads `synthseg_parc_2.0.h5`. `ssqc` adds `--qc` and
loads `synthseg_qc_2.0.h5`. Every model file required by the requested
combination is checked before the subprocess starts, so a missing weight file
fails immediately rather than part-way through inference.

## Runtime Notes

Runtime is dominated by the segmentation network. Fast mode is enabled by
default (`ssfast=true`). Existing scanner protocols that explicitly store
`ssfast=false` must be updated to enable it. Fast mode on a GPU is the quickest
configuration; disabling fast mode, enabling parcellation or QC, or
forcing CPU inference each add a substantial amount of time. `robust` is the
slowest model.

OpenRecon uses CPU inference by default because the parcellation network can
exhaust scanner GPU memory on a full 1 mm volume. Enable `ssusegpu` only when
the reconstruction GPU has enough free memory for the selected model and crop.
If GPU inference exits with an error, the wrapper removes partial outputs and
retries once on CPU with `--cpu` and `CUDA_VISIBLE_DEVICES=-1`. The retry keeps
the model, fast mode, crop, parcellation and QC settings. CPU failures are
reported without another retry.

Each attempt logs its command, device, exit code and elapsed time. While it
runs, the wrapper samples process RAM and, for GPU attempts, GPU name, driver,
total/used/free VRAM and utilization approximately every five seconds. GPU
measurements cover the whole device, including other processes; sampling can
miss short peaks. Missing or unresponsive `nvidia-smi` does not block inference.
Unbuffered stdout and stderr are saved to `synthseg_gpu.stdout.log`,
`synthseg_gpu.stderr.log`, `synthseg_cpu.stdout.log` and
`synthseg_cpu.stderr.log` for the attempts that run, in the run workspace under
`/tmp/share/debug/synthseg_openrecon/`. These files survive a CPU retry, but a
new run using the same workspace replaces them. Output is also copied into
the reconstruction log when each attempt finishes.

Automatic cropping is enabled by the default `sscrop=0` to reduce the 3D
network's peak GPU memory use. It finds the non-zero bounding box after SynthSeg
normalizes the input. Set `sscrop=-1` to disable cropping, or set it to a
positive isotropic size for a predictable memory bound. The wrapper rounds a
positive size up to the next multiple of 32. FreeSurfer restores cropped
predictions to the original image shape, but anatomy outside a manual crop is
returned as background. Start with a crop large enough to contain the full
brain across the expected scanner positioning.

The OpenRecon label declares GPU support and requests at least 1 GPU, 10048 MB
GPU memory, 40096 MB system memory, and 8 CPU cores.

Returned images are always emitted as new scanner-visible series. Restamped
originals are sent first with `Keep_image_geometry = 1` and a patched source
`IceMiniHead`, so scanner-side processing stays attached to the original
geometry. With `sssegmentheader` disabled, the SynthSeg label map follows as a separate
source-image-header 2D stream with `Keep_image_geometry = 1`,
`DataRole = Image`, `SegmentSourceGeometry = 1`, `SegmentSourceImageHeader = 1`,
`SegmentOutputGeometry = 2d`, the scanner post-processing child role, and the
source `ImageType`, `DicomImageType`, and `ImageTypeValue4` identity. In this
mode, the segment stream strips `ImageTypeValue3` from MRD metadata and
`IceMiniHead` so Siemens functors that select `ImageTypeValue3 = M` stay
attached to the original stream.

With `sssegmentheader` enabled (the default), SynthSeg instead mirrors the
`openreconi2iexample` `2d_segment_header` path: the label map is sent as a 2D
source-geometry segmentation-header stream with `DataRole = Segmentation`,
`SegmentSourceGeometry = 1`, `SegmentOutputGeometry = 2d`,
`SequenceDescriptionAdditional = openrecon`, no `SegmentSourceImageHeader`,
scanner post-processing child-role metadata matching the segmentation
`image_series_index`, and no `ImageTypeValue3`. `ImageType` is
`DERIVED\PRIMARY\SEGMENTATION\<PRODUCT>_SEG` with the uppercase DICOM CS tokens
`SYNTHSEG_SEG`, `DESIKAN_SEG` and `GLASSER_SEG` (each at most 16 characters).

Scanner logs include the resolved options on a single
`OpenRecon SynthSeg options: ...` line, a `SynthSeg label map: ...` line with the
distinct label values that were returned, a
`SYNTHSEG_OPENRECON_POSTPROCESSING target=...` marker, and one
`SYNTHSEG_OPENRECON_BATCH ...` marker before every MRD image send. Region volume
and QC CSVs, when requested, are written to the reconstruction log in full.

## Brain volume report

Research use only. Not for diagnostic use.

Set `ssvolumes` to `report`, `report_female` or `report_male` to append one
report series, `<source>_brainquant`, after all label products. It has its own series number, grouping and UIDs.
The series is one grayscale image with two 1024 x 1024 pages:

1. One chart per structure. Each chart shows the 5th-95th and 25th-75th
   percentile bands and the median of the reference cohort against age, and
   the patient's volume as a dot. The title gives the patient percentile.
2. A table with the raw volume, the ICV-adjusted volume, the z score, the
   percentile and a flag for values below the 5th or above the 95th percentile.

The structures are the left and right hippocampus, amygdala and thalamus, the
lateral ventricles (including the inferior lateral ventricles), cortical grey
matter, cerebral white matter and the whole brain (all SynthSeg 2.0 tissue
labels and the brain stem, without ventricles or CSF). Volumes come from the
`mri_synthseg --vol` CSV, which sums the soft segmentation posteriors, not
from counting label voxels.

Each structure's log volume is adjusted to a reference total intracranial
volume and compared with a sex-specific model whose median and spread vary with
age. The reference depends on the scanner field strength in the MRD header.
Below 5 T, or when the header has no field strength, it is the IXI cohort
(1.5 T and 3 T, CC BY-SA 3.0). At 5 T and above it is the AHEAD 7 T cohort
(CC BY 4.0). On 7 T images SynthSeg measures the cortex much larger, so a 7 T
scan compared with IXI would be flagged above the 95th percentile. The cohort,
its field strength, size, sex split and age range are printed on every page,
and a footnote states why that reference was chosen. Both references were
segmented with SynthSeg 2.0 in fast mode.

The shipped norms use 561 healthy IXI adults aged 20 to 86 from three scanners,
with the scanner effect averaged out. In five-fold cross-validation, 87.5% to
90% of held-out subjects fall inside each structure's 5th-95th band, against
the nominal 90%. Across the three IXI scanners the mean z score shifts by up
to 0.47, so expect offsets of that size on a new scanner. The 7 T reference has
105 AHEAD adults aged 18 to 80, with ages published in bins. Its images are
skull-stripped and corrected to whole-head volumes. About 87% of held-out
healthy subjects fall inside its 5th-95th band. The model, its
validation and its limitations are described in
https://github.com/NeuroDesk/neurocontainers/blob/main/recipes/synthseg/BRAINQUANT_NORMS.md

Age is the number of whole years from the header birth date to the study date.
If either date is missing, the age is unknown unless `ssquantage` sets it. Sex comes from the header
patient sex. A nonzero `ssquantage` overrides the header age, and
`report_female` or `report_male` override the header sex. The report page
shows the age and sex. The log records only their sources (header, GUI or
unknown), not the values. If the sex is unknown, the report uses
the combined female and male model and says so. If the age is unknown, the
charts show the patient volume as a horizontal line and the percentiles read
`n/a`. An age outside the reference range is still compared, and every chart
is marked "outside reference age range".

A footnote warns that volumes may be shifted when `ssmodel` is not `synthseg`
or when `ssfast` is off. The report is skipped with a warning with
`ssmodel=v1`, because SynthSeg 1.0 reports no total intracranial volume. If the
norms file is missing or the report fails to render, the wrapper logs the
exception and omits only the report series.

The log has one `SYNTHSEG_BRAINQUANT structure=... volume_ml=... adjusted_ml=...
z=... percentile=...` line per structure.

## Citation

Please cite SynthSeg if you use this reconstruction in research:

```bibtex
@article{billot2023synthseg,
  title = {{SynthSeg}: Segmentation of brain {MRI} scans of any contrast and resolution without retraining},
  author = {Billot, Benjamin and Greve, Douglas N. and Puonti, Oula and Thielscher, Axel and Van Leemput, Koen and Fischl, Bruce and Dalca, Adrian V. and Iglesias, Juan Eugenio},
  journal = {Medical Image Analysis},
  volume = {86},
  pages = {102789},
  year = {2023},
  doi = {10.1016/j.media.2023.102789}
}

@article{billot2023robust,
  title = {Robust machine learning segmentation for large-scale analysis of heterogeneous clinical brain {MRI} datasets},
  author = {Billot, Benjamin and Magdamo, Colin and Cheng, You and Arnold, Steven E. and Das, Sudeshna and Iglesias, Juan Eugenio},
  journal = {Proceedings of the National Academy of Sciences},
  volume = {120},
  number = {9},
  pages = {e2216399120},
  year = {2023},
  doi = {10.1073/pnas.2216399120}
}
```

## Open Source Development

The source for this OpenRecon package is in the NeuroContainers repository:
https://github.com/NeuroDesk/neurocontainers/tree/main/recipes/synthseg

For bugs and feature requests, opening an issue in the NeuroContainers
repository is preferred: https://github.com/NeuroDesk/neurocontainers/issues.
Questions can also be posted in the Neurodesk discussion forum at
https://github.com/orgs/neurodesk/discussions or sent via
https://neurodesk.org/contact/.

## Label display and approximate Glasser parcels

Derived SynthSeg label images and optional Glasser images are greyscale label
maps on the native acquisition grid, windowed over the label range. The wrapper
preserves every integer label value and native 3D slice geometry so orthogonal
views can be inspected directly with scanner MPR (note that scanner MPR
interpolation can introduce intermediate greyscale values along region
boundaries). The label images do not request a scanner palette: with
`LUTFileName` set, in either delivery mode, the scanner exports the labels as
Enhanced MR with `PALETTE COLOR` but no palette data, plus a separate
presentation state, and cannot open the series. Legacy `ssreslicesagittal` and
`ssreslicecoronal` flags in saved configs are ignored with a warning.
SynthSeg names use `/opt/freesurfer-synthseg/FreeSurferColorLUT.txt`.
Glasser names use `/opt/glasser/labels.txt`.

Choose `glasser` or `both` in the `ssparc` selector to append
`<source>_glasser_approx` after all existing output series. The default is `none`.
The base `<source>_synthseg` series is always returned. Choose `desikan` to add
`<source>_desikan`, or `both` for all three label products. Each product has its
own numeric series, grouping, and UIDs, and remains on the native acquisition
grid.

The CLI can save both tissue and Desikan labels from one inference:

```bash
mri_synthseg --i t1w.nii.gz --o desikan.nii.gz --parc --base-output synthseg.nii.gz --keepgeom
```

`--base-output` requires one input image and distinct input and output paths.
It saves the tissue labels underlying that parcellated inference. In upstream
fast mode, the parcellation network uses a different prediction path from
standalone segmentation, so these tissue labels can differ from a separate
run without `--parc`. Omitting `--base-output` retains upstream CLI behavior.

Glasser registration is contrast-agnostic: it builds a smoothed GM/WM tissue
volume from the SynthSeg segmentation, aligns the ICBM2009a GM/WM tissue
reference to it using unmasked rigid, affine and coarse deformable (`SyNOnly`)
registration in ANTsPy, verifies brain-mask Dice and direct cortical coverage
before filling, and maps the atlas with nearest-neighbour interpolation onto
the exact original grid. Labels are constrained strictly to each hemisphere's
SynthSeg cortical grey matter, and small cortical ribbon gaps (up to 5 mm in
physical distance) are extrapolated from the nearest same-hemisphere warped
parcel. `ssthreads` controls the registration CPU thread count. Registration
adds processing time. A registration or QC-gate failure logs the exception,
omits Glasser and retains the original and SynthSeg outputs.

These are approximate volumetric parcel boundaries, and gap-filled voxels are
extrapolated from nearby warped parcels. They are not a replacement for
individual-subject HCP surface parcellation. Inspect the result before using
parcel locations or measurements.

The matched atlas is Andreas Horn's HCP-MMP1.0 volume in asymmetric ICBM2009a
space, licensed CC-BY-4.0. See `/opt/glasser/NOTICE.txt` for attribution and
`/opt/glasser/ICBM-COPYING.txt` for the template redistribution notice.
The published atlas shares IDs 1..180 between hemispheres. This container
retains those IDs at physical MNI RAS x<=0, including labelled midline voxels,
and adds 180 at x>0. IDs 181..360 identify right parcels. It derives right
names from the published left table by replacing `L_` with `R_`.

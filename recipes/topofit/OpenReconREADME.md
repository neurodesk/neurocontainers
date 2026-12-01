# TopoFit OpenRecon

This OpenRecon workflow runs BrainNet TopoFit on a reconstructed 3D anatomical
MR image during the scanner session. It generates bilateral white, pial, and
spherical registration surfaces in FreeSurfer geometry format. It then returns
scanner-visible QC series on the exact source image grid.

This is a research workflow, not a complete FreeSurfer reconstruction. It does
not run `recon-all`, cortical parcellation, or longitudinal processing.

## Input and output

The input must be one reconstructed three-dimensional magnitude image series.
MP2RAGE is not required. MPRAGE and other non-MP2RAGE 3D anatomical GRE series
pass through the input selector unchanged. For an MP2RAGE scan, only the
denoised uniform (`UNI-DEN`) contrast is processed by TopoFit; `INV1`, `INV2`,
`UNI`, and other contrasts in the same stream are not sent to the neural
network. When **Keep original images** (`sendoriginal`) is enabled, all
received original series — including `INV1`, `INV2`, `UNI`, and `UNI-DEN` for
MP2RAGE — are returned as restamped original series first, before TopoFit runs,
so the scanner keeps the full conventional outputs even if reconstruction
fails. An MP2RAGE stream without a `UNI-DEN` contrast is rejected rather than
processed as a different anatomical contrast.

### Returned DICOM series

Depending on the enabled options, OpenRecon returns up to five output types in
order. Derived outputs receive distinct `SeriesDescription`,
`SequenceDescription`, `ProtocolName`, `SequenceDescriptionAdditional`,
`SeriesNumberRangeNameUID`, and `ImageType`/`ImageTypeValue4` values (kept in
sync with `IceMiniHead` on source-grid series) so the scanner labels each
output intuitively instead of numbering generic `TopoFit` collisions. Returned
originals keep their native `SequenceDescription`/`ProtocolName` (with
`SeriesDescription` suffixed `_original` and fresh series/instance UIDs) so
conventional contrasts remain recognizable:

1. **Original input series** (`<source>_original`, when **Keep original images**
   is enabled): restamped copies of all received input series — for MP2RAGE,
   this returns all received contrasts (such as `INV1`, `INV2`, `UNI`, and
   `UNI-DEN`, so a full MP2RAGE run can return four original series before the
   derived TopoFit series).
2. **Cortical surfaces** (`<source>_topofit_surf`,
   `SequenceDescriptionAdditional = TopoFit_surf`): source anatomy with white
   (4095) and pial (3500) surfaces overlaid.
3. **Cortical patches** (`<source>_topofit_patches`,
   `SequenceDescriptionAdditional = TopoFit_patches`, when **Find cortical
   patches** is enabled): source anatomy with selected mid-cortical patches
   (3000), white/pial patch boundaries (2400/2700), normal glyphs, and patch
   IDs (`LH01`, `RH01`, …).
4. **Search region / ROI** (`<source>_topofit_ROI_<region>` or
   `<source>_topofit_ROI` for long region names,
   `SequenceDescriptionAdditional = TopoFit_ROI_<region>` or `TopoFit_ROI`,
   when a named **Patch search region** such as `wang2015:V1` is selected):
   source anatomy with the mapped fsaverage atlas region drawn at 50% cortical
   depth (3000).
5. **Spatial coordinate and orientation table** (`TopoFit_table`,
   `SequenceDescriptionAdditional = TopoFit_table`, when **Find cortical
   patches** is enabled): paginated table with patient LPH patch centers (mm),
   primary Siemens plane tilts, area/RMS/score, and all six Siemens plane tilt
   orderings in degrees.

### Retro recon and offline re-runs

The TopoFit OpenRecon container is stateless and will run with any updated
parameters sent by the scanner. However, whether Siemens Retro Recon allows
modifying OpenRecon parameters and re-invoking an OpenRecon app depends on the
scanner's syngo MR software version and may not be supported on all systems;
check your scanner software version. To test different TopoFit parameters on an
existing acquisition without re-scanning, export the anatomical volume (for
MP2RAGE, export the `UNI-DEN` volume, since the CLI bypasses scanner contrast
filtering) to NIfTI and run the identical workflow offline with
`topofit-openrecon` (see [Standalone test](#standalone-test) below).

The adapter sorts slices by physical position, converts center-based MRD/LPS
geometry and reconstructed pixel directions to NIfTI RAS, and writes one
NIfTI volume for BrainNet. By default, BrainNet conforms the data internally
to its expected 1 mm RAS grid.

Each successful run writes these artifacts below `/tmp/share/topofit`:

- `surf/lh.white` and `surf/rh.white`
- `surf/lh.pial` and `surf/rh.pial`
- `surf/lh.registration` and `surf/rh.registration`
- `topofit_qc.nii.gz`
- `topofit_patch_qc.nii.gz` when flat-patch analysis is enabled
- `topofit_patch_geometry.npz` with selected ribbon coordinates and local normals
- `topofit_sulcal_middepth_mask.nii.gz` when sulcal analysis is enabled
- `topofit_manifest.json`

The QC volume preserves the input dimensions and affine. It displays the
source anatomy with pial vertices at intensity 3500 and white vertices at
intensity 4095. The surface thickness control sets the in-plane dilation
radius. A value of zero keeps only the projected vertices. A value of one
retains the previous width. OpenRecon sends that volume back as
`<source>_topofit_surf` (`SequenceDescriptionAdditional = TopoFit_surf`). When
**Keep original images** is enabled, restamped `<source>_original` copies of
all received input series are sent first, before TopoFit runs, so the scanner
keeps them even when reconstruction fails.

When **Find cortical patches** is enabled, the workflow searches the middle
of the cortical ribbon: `white + 0.5 * (pial - white)`.
It maps the fsaverage cortex labels through TopoFit's registration spheres,
excludes a 5 mm mesh-edge margin around the medial-wall closure, and rejects
white-to-pial separations below 0.5 mm. These conservative eligibility guards
are not validated tissue-classification or cortical-thickness thresholds.
They do not exclude all medial cortex by a midline coordinate cutoff.

Candidates grow along mesh edges within the configured radius, default 10 mm.
The default search returns up to three non-overlapping patches per hemisphere.
It evaluates up to `max(64, 32 * requested_count)` seeds per hemisphere.
This is a heuristic search, not an exhaustive count of all suitable cortex.
Accepted patches have area-weighted plane-fit RMS at most 0.5 mm, area at least
`0.25 * pi * radius^2`, and signed normal coherence at least 0.9. The default
minimum area is 78.5 mm². RMS and area cutoffs are configurable research settings,
not clinically validated thresholds. Scoring combines RMS and normal coherence.
Ranked candidates that share any mesh vertex with an accepted patch are removed.
Fewer patches, or none, are returned if the criteria cannot be met. A failed
quality search produces `NO_PATCH_MEETS_CRITERIA`, not a relaxed fallback.
An orientation filter retains a connected part of one cortical bank. The
reported center is an actual mid-surface vertex, not a centroid in CSF.
The workflow returns a separate
`<source>_topofit_patches` (`SequenceDescriptionAdditional = TopoFit_patches`)
series with each selected patch filled on the source
grid (intensity 3000), its white boundary (2400), and its pial boundary (2700).
A center ring shows the true in-plane normal component at physical scale (4095).
A dot means that the normal points toward increasing slice positions. A cross
means that it points toward decreasing slice positions. This convention keeps
a through-plane normal visible without drawing a false in-plane arrow. The
result manifest stores the centers and normals in both NIfTI world RAS and
patient LPH. QC image comments include LPH centers and Siemens signed plane
angles up to the comment length limit. The separate `TopoFit_table` series contains all
accepted patches.

Patch IDs such as `LH01` and `RH03` appear beside their normal glyphs. They are
ranked within each hemisphere for that run, not longitudinal anatomical labels.
All patches share one source-grid QC series. The JSON manifest records accepted
counts, IDs, scores, areas, RMS errors, normal coherence, and local geometry paths.
The offline preview groups the patches into a ranked contact sheet with cortex zooms.

`topofit_patch_geometry.npz` contains `<patch_id>_vertex_indices`, local triangle
indices in `<patch_id>_faces`, and paired `<patch_id>_white_ras_mm`,
`<patch_id>_mid_ras_mm`, and `<patch_id>_pial_ras_mm` arrays. The
`<patch_id>_normals_ras` array contains unit, area-weighted local mid-surface
normals oriented from white matter toward pial. Diffusion analysis needs these
local normals, not the single representative plane normal drawn for QC.

`--patch-roi roi.nii.gz` restricts selection to positive mask values on the
input NIfTI grid. The affine and shape must match the scan. The OpenRecon
configuration uses `tfpatchregion=roi` and the container-side path `tfpatchroi`.
Whole-cortex mode ignores a previously supplied ROI path. The package does not
upload or register a mask; it must be supplied through a container volume mount.
A unilateral mask returns only that hemisphere. An empty cortical ROI fails
without falling back to whole-brain selection.

**Patch search region** can instead name a cortical area, as in the TopoFit web
app: Wang et al. 2015 visual areas (`wang2015:visual`, the union of every Wang
area except FEF; `wang2015:V1`, V2 and V3 merging their ventral and dorsal
halves; hV4 to SPL1 and FEF; or a half such as `wang2015:V1v`), the
Desikan-Killiany lobes (`aparc:lobe-occipital`, FreeSurfer's `--lobesStrict`
plus the insula), or the 34 Desikan-Killiany regions (`aparc:pericalcarine`).
Each reconstructed vertex takes the label of its nearest fsaverage vertex on the
registration sphere, the same lookup that maps the cortex mask. The region
removes every vertex outside it after the cortex mask, medial-wall erosion and
ribbon check, so every patch vertex lies in the region; the region itself is not
eroded. A named region requires **Find cortical patches** and cannot be combined
with an ROI. A region with no acceptable patch reports `NO_PATCH_MEETS_CRITERIA`
instead of failing; try a smaller radius. The manifest records `region` and
`region_atlas` in `flat_patch_definition`, and each searched hemisphere gets the
mapped parcellation as `surf/lh.wang2015.annot` or `surf/lh.aparc.annot`. These
are atlas estimates, not an individual's retinotopy or parcellation.

With a named region, the scanner also receives a `_topofit_ROI_<region>` (or
`_topofit_ROI` for long region names; `SequenceDescriptionAdditional = TopoFit_ROI_<region>`
or `TopoFit_ROI`) series:
the anatomy with the searched region drawn at 50% cortical depth (intensity
3000) on the source grid, for each searched hemisphere. It is returned even when
no patch is accepted, so the region can be checked against the anatomy. The run
directory keeps it as `topofit_region_qc.nii.gz`, and the manifest records its
path as `region_qc_image`.

The Wang 2015 maps are the fsaverage maximum-probability maps from the HCP 7T
retinotopy dataset (Wang L, Mruczek REB, Arcaro MJ, Kastner S. Cerebral Cortex
2015;25(10):3911-3931; Benson NC et al. Journal of Vision 2018;18(13):23;
https://osf.io/bw9ec/, CC BY 4.0; NaN set to 0 and stored as uint8). The
Desikan-Killiany labels are FreeSurfer's fsaverage `aparc` annotation (Desikan RS
et al. NeuroImage 2006;31(3):968-980) under the FreeSurfer software license.

McNab et al. (2013), *Surface based analysis of diffusion orientation for
identifying architectonic domains in the in vivo human cortex*, Tian et al.'s
OHBM 2017 poster *In Vivo Identification of Granular Cortices using Whole-brain
Cortical Diffusion MRI Analysis*, and the supplied 2026 FCD draft motivate
ribbon sampling and local normals. This workflow provides the
structural geometry, not a reproduction of their diffusion results. It does
not identify FCD, register diffusion or FLAIR, compute radiality or directional
ADC, or generate matched contralateral controls. Without an ROI, the
automatic patches are independent candidates and need anatomical review.

Surface artifacts stay in the run workspace so later research analysis can
consume them. Flat-patch coordinates are candidates only. They are not
motion-cleared prescription coordinates.

When **Find sulcal mid-depth voxels** is enabled, the workflow computes signed
cotangent mean curvature on each pial mesh. Negative curvature is concave and
sulcal. The same cortical eligibility mask excludes the medial-wall transition
and collapsed ribbon. Faces whose three vertices meet the threshold are moved to
50% cortical depth using the corresponding white and pial vertices. The
workflow writes every source-grid voxel cell intersected by those faces to
`topofit_sulcal_middepth_mask.nii.gz`. Labels 1 and 2 mark the left and right
hemispheres; 3 marks overlap. The mask keeps the source shape and affine.

## Parameters

| GUI label | Parameter | Default | Meaning |
| --- | --- | --- | --- |
| Keep original images | `sendoriginal` | `true` | Return restamped copies of all received original series (including `INV1`, `INV2`, `UNI`, and `UNI-DEN` for MP2RAGE) before TopoFit runs. |
| Inference device | `tfdevice` | `cuda` | Run on the scanner GPU or use CPU for compatibility testing. |
| TopoFit model | `tfmodel` | `t1w_1mm` | Select the T1w or synthetic pretrained model. |
| Conform input | `tfconform` | `true` | Resample internally to the model grid. |
| Find cortical patches | `tfflatpatches` | `false` | Find connected mid-cortical candidates and return patch-and-normal QC with LPH centers and Siemens signed plane angles in image comments and a DICOM table. |
| Maximum patches per hemisphere | `tfpatchcount` | `3` | Return up to 1–100 accepted patches per selected hemisphere. |
| Cortical patch radius | `tfpatchradius` | `10 mm` | Mesh-edge radius, 2–20 mm. |
| Patch hemisphere | `tfpatchhemisphere` | `both` | Both, `lh`, or `rh`. Reconstruction remains bilateral. |
| Patch search region | `tfpatchregion` | `cortex` | Whole eligible cortex, `roi`, or a named Wang 2015 visual area, Desikan-Killiany lobe or region, such as `wang2015:V1`. |
| Native-space ROI path | `tfpatchroi` | empty | Container-visible NIfTI mask path, used only in ROI mode. |
| Configuration-only maximum plane-fit error | `tfpatchmaxrms` | `0.5 mm` | Advanced acceptance cutoff, 0.01–2 mm RMS. |
| Configuration-only minimum area fraction | `tfpatchminarea` | `0.25` | Advanced area cutoff as a fraction of `pi * radius^2`, 0.1–1. |
| Find sulcal mid-depth voxels | `tfsulcalmiddepth` | `false` | Write a source-grid label mask for curvature-defined sulci at 50% cortical depth. |
| Sulcal curvature threshold | `tfsulcalthreshold` | `0.1 mm^-1` | Set the minimum magnitude of negative mean curvature. |
| Surface thickness | `tfoverlaythickness` | `1` voxel | Set the in-plane dilation radius from 0 to 3 voxels. |

## Safety boundary

The scanner label uses all 14 parameter slots allowed by OpenRecon schema 1.1.0.
The existing controls are retained. `tfpatchmaxrms` and `tfpatchminarea` are
advanced JSON configuration or CLI options, not additional scanner controls.
The schema permits only 0.1 steps for doubles, so it cannot represent an area
fraction of 0.25 as a numeric control without changing the parameter's units.

Every QC image and manifest is marked:

`RESEARCH ONLY - NOT MOTION-CLEARED - NOT FOR PRESCRIPTION`

The manifest explicitly keeps `prescription_coordinates` set to `null`, even
when it records research-only flat-patch candidates. A later stage must assess
motion and surface quality and pass independent validation before any
coordinate can be actionable.

The adapter fails closed: it buffers outputs until every required bilateral
surface has been written and parsed successfully. If validation or inference
fails, it sends an MRD error and no derived image series.

## Standalone test

The container exposes the same workflow as a command-line tool:

```bash
topofit-openrecon mprage.nii.gz output --device cuda
topofit-openrecon mprage.nii.gz transport-test --device cpu --mock
topofit-openrecon mprage.nii.gz flat-patches --find-flat-patches --overlay-thickness 0
topofit-openrecon mprage.nii.gz multiple-patches --find-flat-patches --patch-count 3 --patch-radius 10 --patch-max-rms 0.5 --patch-min-area 0.25
topofit-openrecon mprage.nii.gz roi-patch --find-flat-patches --patch-roi roi.nii.gz
topofit-openrecon mprage.nii.gz v1-patches --find-flat-patches --patch-region wang2015:V1
topofit-openrecon mprage.nii.gz sulci --find-sulcal-middepth --sulcal-curvature-threshold 0.1
```

The first command runs the real model. The second tests the artifact and QC
path in seconds. The third enables flat-patch analysis and uses the thinnest
surface trace.

The repository includes two offline verification scripts. `verify_dicom.py`
reads one Enhanced MR volume, creates MRD frames, and runs the real adapter.
It verifies the returned geometry and pixels before exporting a derived QC
DICOM. It does not test the scanner connection or replace the scanner's DICOM
converter. `preview_patch_qc.py` renders the selected geometry over source
anatomy in a contact sheet with one selected plane and cortex zoom per patch.
It requires Pillow.

The multi-patch manifest uses schema version 4 in `flat_patch_definition`.
Its `flat_patches` dictionary and NPZ arrays are keyed by patch ID rather than
hemisphere. The default count is three when analysis is enabled. A count of one
restores the previous output count without restoring the old manifest schema.

## Citation

Please cite the BrainNet/TopoFit publication and software release used by your
study. BrainNet source and release information is available at
https://github.com/simnibs/brainnet.

### Patch numbering and coordinate table

The patch count accepts 1 to 100 per hemisphere and acts as an **upper limit**,
not a guaranteed output count. The mesh-edge radius accepts 2 to 20 mm (a 10 mm
radius is roughly a 20 mm diameter on a flat surface; a 2 mm radius is
approximately a 4 mm diameter). Fewer patches than requested — including a
single patch or none — are expected whenever candidates overlap (any candidate
sharing a mesh vertex with a higher-ranked accepted patch is skipped), fail the
RMS/area/coherence/ribbon-separation criteria, or are constrained to a small
search region such as `wang2015:V1` at the default 10 mm radius. Phantoms
lacking real cortical anatomy and folding commonly yield zero or very few
acceptable patches. Reducing **Cortical patch radius** (for example to `5 mm`)
typically allows more non-overlapping patches to fit inside small cortical
regions such as V1.

IDs start at `LH01` and `RH01` independently. Candidates are sorted by increasing
`RMS plane-fit error + radius * (1 - normal coherence)`, then by seed face index
for ties. Candidates that share vertices with an accepted patch are skipped.
The score favors flat patches with consistent normals; it is not RMS alone.

When patch search is enabled, `TopoFit_table` returns all accepted patches
as a paginated DICOM image series using the OpenMSK, MuscleMap, SynthSeg,
QSMxT, and WhiteMatterLesions explicit-volume report convention (`DataRole =
Segmentation`, `Keep_image_geometry = 0`, canonical LPS identity axes, stale
source header/metadata stripped, and each page stored pre-rotated 180° for
Siemens scanner display). A viewer that displays stored pixels without the
scanner's display transform will show the table upside down; behavior under
non-HFS patient or phantom registrations is not independently verified. Columns
contain the patch ID, center coordinates in millimeters,
the primary Siemens plane orientation, area, RMS error, and ranking score.
Each nonempty batch has an additional page with all six equivalent ordered
angle pairs. These descriptions refer to the same unoriented plane.
An empty result returns a page stating that no patch met the criteria.

The table and image comments use patient **LPH**: positive left, posterior, and
head. This is equivalent to DICOM LPS, where superior means toward the head.
RAS centers and normals convert to LPH by negating their first two components.
Normals are dimensionless directions. The table derives plane tilt angles
from them without changing their outward polarity in the manifest or geometry.
The manifest includes `center_lph_mm` and `normal_lph` alongside the RAS fields
used for mesh calculations. These remain research outputs under the existing
TopoFit validation status.

### Siemens plane angles

The primary orientation starts with the largest absolute LPH normal component.
The second plane uses the next largest component. Ties use Sag, then Cor, then
Tra. The text uses Siemens parentheses notation, for example
`Tra>Sag(+6.3)>Cor(-3.8)`. Angles appear in degrees with one decimal place.
Primary text omits angles that round to zero. Detail pages always show both
angles, with the order named in the column header.

The six orders are `Sag>Cor>Tra`, `Sag>Tra>Cor`, `Cor>Sag>Tra`, `Cor>Tra>Sag`,
`Tra>Sag>Cor`, and `Tra>Cor>Sag`. Each order canonicalizes the normal separately.
The base direction is negative L for Sag, positive P for Cor, and positive H
for Tra. A normal and its reversal therefore describe the same plane.
When the base component is exactly zero, the first nonzero ordered target
component determines the polarity and becomes positive. This boundary rule is
an explicit TopoFit convention, not a scanner-validated choice.

Let `b`, `t`, and `r` be the canonicalized base, first target, and remaining
components. Sag uses `atan2(t, -b)` and `atan2(r, hypot(b, t))`.
Cor and Tra use `-atan2(t, b)` and `-atan2(r, hypot(b, t))`.
The converter expresses both results in degrees. If `b` and `t` are both zero,
the first angle is undefined. Detail cells show `undef*` with an explanation;
the structured result stores zero and `first_angle_defined=false`.

Each patch's `siemens_plane_orientation` manifest object contains the primary
text, `primary_order`, all six `variants`, and `in_plane_rotation_deg=null`.
Each variant stores its `order`, unrounded `first_angle_deg` and
`second_angle_deg`, and `first_angle_defined`. A normal determines plane tilt,
but cannot determine FOV rotation around that normal. Reports and comments
state that in-plane rotation is unknown. The synthetic table image geometry
does not supply that missing anatomical direction.

The notation follows Siemens [off-center imaging examples](https://academy.siemens-healthineers.com/_/en-us/off-center-imaging-usa/).
The sign conventions follow the
[hcpre Siemens orientation reference](https://github.com/beOn/hcpre/blob/master/hcpre/duke_siemens/util_dicom_siemens.py).
Two [published transverse acquisition examples](https://mvpa.blogspot.com/2016/09/multiband-acquisition-sequence-testing.html)
independently verify the rounded Tra signs. Sag and Cor signs follow the
reference convention and do not have equivalent measured scanner fixtures in
this test suite. These outputs retain the research-only status and do not
provide prescription coordinates.

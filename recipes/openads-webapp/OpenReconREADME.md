# OpenADS OpenRecon Adapter

Inline Siemens OpenRecon image-to-image container for acute ischemic stroke core
segmentation (DAGMNet) on diffusion MRI with JHU-ICBM arterial territory and
MCA-ASPECTS reporting, powered by the Neurodesk webapps portable `openads` CLI
and the shared `macros/openrecon_webapp` engine.

**Research use only, not for diagnosis.**

## License & Attribution

© The Johns Hopkins University (OpenADS, ADSWeb, DAGMNet, JHU-ICBM Arterial
Territories Atlas, StrokeView / StrokeFAIR). Derived from
[OpenADS (ADSWeb)](https://github.com/farialab/OpenADS) and
[StrokeView / StrokeFAIR](https://strokefair.org) developed by the Faria Lab at
the Johns Hopkins University School of Medicine (Andreia V. Faria, Chin-Fu Liu,
et al.).

Licensed under the **JHU Non-Profit Research Software License Agreement** —
non-commercial academic and non-profit research use only. Commercial use,
including research use by for-profit entities, requires a separately executed
written license agreement with The Johns Hopkins University.

Bundled third-party components:

- JHU-ICBM MNI152 atlases: CC-BY-NC-4.0
- SynthStrip weights (FreeSurfer / MGH): CC-BY-4.0; `@neurodesk/synthstrip` wrapper: Apache-2.0
- ANTs WASM / ITK (`@neurodesk/registration`): Apache-2.0
- ONNX Runtime, Node.js runtime, `@neurodesk/node-drivers`: MIT
- `global-agent`: BSD-3-Clause; `semver`: ISC

## Input Contract (Version 1)

Version 1 accepts **one transaction** containing a single magnitude diffusion
series with **explicit numeric b-values** (`DiffusionBValue` / `BValue` /
`B_value`, Siemens `IceMiniHead` `B_value`, or MRD XML `<diffusion>`):

- **Low-b volume**: `b <= 50 s/mm2` (multiple repeats averaged arithmetically).
- **High-b volume**: `500 <= b <= 2000 s/mm2`. If multiple high-b shells in
  `[500, 2000]` are present, the shell nearest `1000 s/mm2` is selected and
  reported on the QC page. High-b must be either:
  - an **explicit trace image** (`ImageType` containing `TRACEW`/`TRACE`, or
    `DiffusionDirectionality=ISOTROPIC`), or
  - **at least 3 distinct, non-collinear 3D gradient directions** with numeric
    gradient vectors (repeats of the same direction are averaged arithmetically
    first and do not count as separate directions; distinct directions are then
    combined by geometric mean).
- **ADC calculation from real b-values**: `scanner.json` in `openads 0.2.20261223`
  does not declare a `.bval` CLI input, and passing separate 3D `dwi` + `b0`
  files causes the CLI to assume `b = 0 / 1000`. The adapter therefore applies
  per-volume `RescaleSlope` and `RescaleIntercept` and computes native-space
  ADC in `mm2/s` as `ln(S_low / S_high) / (b_high - b_low)`, passing both high-b
  DWI and computed ADC (`--adc`) to `openads`.

### Guardrails

- **No silent guessing or separate-series pairing**: separate series pairing,
  standalone ADC/b0 inputs, and role/b-value inference from series/protocol names
  are not supported in version 1.
- **Inline derived and phase images ignored**: inline `ADC`, `FA`, `EXP`,
  `eADC`, `COLFA`, `TENSOR` (checked across `ImageType`, `ImageComments`,
  `SeriesDescription`, and `ProtocolName`) and phase images are never used as
  DWI input and are returned as originals.
- **Conflicting evidence refused**: transactions with conflicting b-values
  across metadata places, conflicting magnitude vs phase metadata, unclear or
  invalid rescale calibration, or more than one `PatientID` (exact match),
  `PatientName`, `PatientBirthDate`, `StudyInstanceUID`, or
  `FrameOfReferenceUID` are refused with originals returned and a clear error
  message.

## Scanner Parameters

`OpenReconLabel.json` is generated from `openrecon_profile.json`:

```bash
python3 workflows/openrecon_webapp.py render-label recipes/openads-webapp/openrecon_profile.json --write
```

| Parameter | Type | Default | Description |
| --- | --- | --- | --- |
| `config` | choice | `openadswebapp` | Selects the `openadswebapp` MRD server module |
| `sendoriginal` | boolean | `true` | Returns original images before derived outputs |
| `threshold` | double | `0.5` | DAGMNet stroke core probability threshold (`0.1`–`0.9`) |

Nonlinear MNI152 SyN (`--syn`) and TreeSHAP (`--no-shap`) are fixed off in
version 1.

## Output Contract

1. **Originals**: returned first when `sendoriginal=true` (and on refusals/CLI
   errors). Original images preserve their pixels and geometry; series UIDs,
   series indices, and series descriptions are restamped by the shared
   `macros/openrecon_webapp` engine as in all Neurodesk OpenRecon webapp
   containers.
2. **Acute stroke core mask** (`_openads_core`):
   `DERIVED\PRIMARY\M\OR_OPENADS_CORE`, binary `0`/`1` on the native `dwi` voxel
   grid. Zero lesions is a valid completed outcome (empty mask).
3. **Brain mask** (`_openads_brain`): `DERIVED\PRIMARY\M\OR_OPENADS_BRAIN`,
   binary `0`/`1` SynthStrip mask on the native `dwi` voxel grid.
4. **Report** (`_openads_report`): `DERIVED\PRIMARY\M\OR_OPENADS_QC`,
   secondary-capture text pages displaying the research-only and JHU license
   notices, abbreviated attribution pointing to this README, completion status
   (including `"Analysis completed. No stroke core was detected. This does not
   exclude acute stroke."` on empty stroke masks), b-values used (and shell
   selection when multiple high-b shells were present), ADC calculation,
   native/MNI lesion volumes, intracranial volume measured in MNI space,
   Random Forest model-predicted affected arterial territories and ASPECTS
   regions, and elapsed time.

## Limits & Known Numerical Sensitivity

Research use only, not for diagnosis. Non-commercial academic and non-profit
research use only under the JHU Non-Profit Research Software License Agreement.
Check the brain mask and stroke core mask against the original DWI and ADC
images. An empty mask does not exclude acute stroke; small, brainstem, or
skull-base lesions can be missed. All models run offline on CPU; a typical
analysis takes roughly 6–8 minutes on 4 CPU cores and uses ~4.5–5 GiB peak RAM.

**Numerical sensitivity**: ISMRMRD image headers store slice position and
orientation in 32-bit float. On the StrokeFAIR validation scan (`sub-02e8eb42`),
a `0.0000076 mm` (`7.6e-6 mm`) rounding in scan position changed ANTs MNI152
affine registration brain volume from `1995 mL` to `1980 mL` and the resulting
stroke core mask Dice overlap to `0.98` relative to the 64-bit NIfTI plain CLI
run.

## Citations (README vs Report)

- **This README and `build.yaml`** include all 5 complete bibliographic
  citations required by `packages/openads/NOTICE` (listed below).
- **The secondary-capture QC report page** displays a condensed attribution line
  referencing all 5 Liu et al. papers (`Commun Med 2021;1:61`, `Sci Rep
  2023;13:3784`, `Commun Med 2023;3:95`, `Sci Data 2023;10:74`, `Sci Data
  2023;10:548`) and directing readers to this README for full bibliographic
  citations.

### Required Citations

1. Liu C-F, Hsu J, Xu X, Ramachandran S, Wang V, Miller MI, Hillis AE, Faria AV.
   Deep learning-based detection and segmentation of diffusion abnormalities in
   acute ischemic stroke. *Communications Medicine*. 2021;1:61.
   https://doi.org/10.1038/s43856-021-00062-8
2. Liu C-F, Li J, Kim G, Miller MI, Hillis AE, Faria AV.
   Automatic comprehensive ASPECTS reports in clinical acute stroke MRIs.
   *Scientific Reports*. 2023;13:3784.
   https://doi.org/10.1038/s41598-023-30242-6
3. Liu C-F, Zhao Y, Yedavalli V, Leigh R, Falcao V, Miller MI, Hillis AE, Faria AV.
   Automatic comprehensive radiological reports for clinical acute stroke MRIs.
   *Communications Medicine*. 2023;3:95.
   https://doi.org/10.1038/s43856-023-00327-4
4. Liu C-F, Hsu J, Xu X, et al.
   Digital 3D Brain MRI Arterial Territories Atlas.
   *Scientific Data*. 2023;10:74.
   https://doi.org/10.1038/s41597-022-01923-0
5. Liu C-F, Leigh R, Johnson B, Urrutia V, Hsu J, Xu X, Li X, Mori S, Hillis AE, Faria AV.
   A large public dataset of annotated clinical MRIs and metadata of patients with acute stroke.
   *Scientific Data*. 2023;10:548.
   https://doi.org/10.1038/s41597-023-02457-9
   (Dataset ICPSR 38464: https://doi.org/10.3886/ICPSR38464.v5)

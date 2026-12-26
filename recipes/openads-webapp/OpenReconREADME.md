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

## Inputs, Role Detection, and Study Pairing

OpenADS requires a native-space high-b DWI trace volume (`dwi`, `b >= 500 s/mm2`,
typically `b = 1000`) together with either a same-grid `b = 0` volume (`b0`) or
a same-grid apparent diffusion coefficient map (`adc`).

Supported Siemens delivery patterns:

1. **Single multi-b-value scan (`scaninput=auto`)**: one diffusion series
   carrying both `b <= 50` and `b >= 500` volumes (identified via
   `DiffusionBValue` / `BValue` / `B_value`, Siemens `IceMiniHead` `B_value`, or
   MRD XML `<diffusion>`). Multiple `b = 0` volumes are averaged arithmetically;
   multiple highest-b directional volumes (`>= 3` directions) or trace volumes
   are combined by geometric mean.
2. **Single multi-series transaction (`scaninput=auto`)**: one transaction
   carrying both a high-b `TRACEW` series and an inline `ADC` or `b = 0` series
   on the same voxel grid. Inline phase images and non-ADC derived maps (`EXP`,
   `EADC`, `FA`, `COLFA`, `TENSOR`) are skipped while still returned unchanged
   among originals.
3. **Separate series in the same study (`scaninput=auto`, `dwi`, `b0`, or
   `adc`)**: high-b DWI and `b0`/`adc` sent in separate transactions of the same
   study, matched by `StudyInstanceUID` and verified for patient identity,
   `FrameOfReferenceUID`, and identical voxel grid (`<= 0.01 mm` corner drift).
   Waiting scans are stored privately in `/tmp/share` for up to 24 hours and
   consumed once paired.

### Guardrails

- **No silent guessing**: in `auto` mode, roles are assigned only from explicit
  b-values, `ImageType` (`ADC`, `TRACEW`), or unambiguous series/protocol names
  evaluated per text field. Unknown text is never positive evidence. Multi-volume
  series without b-values are refused.
- **Exact identity and study checks**: `StudyInstanceUID` and `SeriesInstanceUID`
  must be single-valued (mixed empty+UID lists are refused). `PatientID` is
  compared exactly (case- and whitespace-sensitive after trimming); `PatientName`
  and `PatientBirthDate` (including XML `XmlDate` scalars) must also agree within
  and across paired scans. Missing common patient identifiers across paired scans
  produce a visible report warning.
- **Refusals and errors always return originals**: every original series is
  returned unchanged on waiting, refusal, or CLI error, regardless of
  `sendoriginal`.

## Scanner Parameters

`OpenReconLabel.json` is generated from `openrecon_profile.json`:

```bash
python3 workflows/openrecon_webapp.py render-label recipes/openads-webapp/openrecon_profile.json --write
```

| Parameter | Type | Default | Description |
| --- | --- | --- | --- |
| `config` | choice | `openadswebapp` | Selects the `openadswebapp` MRD server module |
| `sendoriginal` | boolean | `true` | Sends restamped original images before derived outputs |
| `scaninput` | choice | `auto` | Role mode (`auto`, `dwi`, `b0`, `adc`) |
| `threshold` | double | `0.5` | DAGMNet stroke core probability threshold (`0.1`–`0.9`) |
| `runsyn` | boolean | `false` | Optional ANTs SyN nonlinear MNI152 warp for atlas reporting |

TreeSHAP (`--no-shap`) is fixed off because OpenRecon delivers native masks and
the QC summary report rather than per-feature SHAP tables.

## Output Contract

1. **Restamped originals**: returned first when `sendoriginal=true`, and always
   returned when a scan waits, is refused, or encounters an error.
2. **Acute stroke core mask** (`_openads_core`):
   `DERIVED\PRIMARY\M\OR_OPENADS_CORE`, binary `0`/`1` on the native `dwi` voxel
   grid. Zero lesions is a valid outcome (empty mask).
3. **Brain mask** (`_openads_brain`): `DERIVED\PRIMARY\M\OR_OPENADS_BRAIN`,
   binary `0`/`1` SynthStrip mask on the native `dwi` voxel grid.
4. **Report** (`_openads_report`): `DERIVED\PRIMARY\M\OR_OPENADS_QC`,
   secondary-capture text pages displaying the research-only and JHU license
   notices, input mode and scan provenance, MNI152/native lesion volumes, ICV,
   predicted affected arterial territories and MCA-ASPECTS regions, elapsed time,
   and any warnings.

## Limits

Research use only, not for diagnosis. Non-commercial academic and non-profit
research use only under the JHU Non-Profit Research Software License Agreement.
Check the brain mask and stroke core mask against the original DWI and ADC
images. An empty mask does not exclude acute stroke; small, brainstem, or
skull-base lesions can be missed. All models run offline on CPU; a typical
analysis takes roughly 6–8 minutes on 4 CPU cores and uses ~4.5–5 GiB peak RAM.

## Required Citations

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

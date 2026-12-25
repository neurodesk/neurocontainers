# DCE MRI OpenRecon Adapter

Computes contrast-enhancement and permeability maps from dynamic
contrast-enhanced images inline on Siemens scanners. For research use only.

**Input:** one dynamic T1-weighted series with at least 6 dynamics, starting
before contrast arrival. The images are combined on their original slices and
must share one grid. The reconstruction stops with an error, and still returns
the originals, when timing it needs is missing or images do not belong
together.

## Parameters

| Parameter | Type | Default | Description |
| --- | --- | --- | --- |
| `config` | choice | `dcemri` | Selects this reconstruction |
| `sendoriginal` | boolean | `true` | Returns the original images first |
| `model` | choice | `iAUC` | Model. iAUC needs no T1 or arterial input. The pharmacokinetic models need the SPGR signal conversion. Choices: `iAUC` (Initial area under the curve), `ExtendedTofts` (Extended Tofts), `Tofts` (Tofts), `Patlak` (Patlak). |
| `signal` | choice | `relative` | Signal conversion. Relative enhancement, or gadolinium concentration from the SPGR signal equation. Choices: `relative` (Relative enhancement), `spgr` (SPGR concentration). |
| `bolusarrival` | double | `20.0` | Bolus arrival (s). Time from the start of the first dynamic to contrast arrival. |
| `baseline` | int | `5` | Baseline dynamics. Dynamics averaged before contrast arrival. |
| `trms` | double | `0.0` | SPGR repetition time (ms). Excitation spacing for the SPGR conversion. 0 reads it from the protocol; enter it for sequences whose protocol TR is the partition loop. |
| `t10` | double | `1500.0` | Tissue T1 before contrast (ms). One value for all voxels, used by the SPGR conversion. |
| `relaxivity` | double | `3.7` | Contrast relaxivity (1/(mM s)). r1 of the contrast agent at the scanner's field strength. |
| `dose` | double | `1.0` | Dose relative to 0.1 mmol/kg. Scales the Parker population arterial input. |
| `minr2` | double | `0.5` | Minimum fit R2. Voxels with a poorer model fit are set to 0. |

## Output

The original images are returned first, then these series on the slices of the
first image set. Pixel values convert to the unit with the DICOM rescale slope
and intercept. Values outside the range are set to its limit and counted in the
series comment metadata. Voxels without a valid fit are 0.

| Series suffix | ImageType value | Unit | Range | Returned |
| --- | --- | --- | --- | --- |
| `_iAUC` | `OR_IAUC` | min | -4.094 to 4.094 | some modes |
| `_DCE_peak` | `OR_DCE_PEAK` | 1 | 0 to 20.475 | some modes |
| `_Ktrans` | `OR_KTRANS` | min-1 | 0 to 2.0475 | some modes |
| `_ve` | `OR_VE` | 1 | 0 to 1.02375 | some modes |
| `_vp` | `OR_VP` | 1 | 0 to 0.4095 | some modes |
| `_kep` | `OR_KEP` | min-1 | 0 to 20.475 | some modes |
| `_DCE_TTP` | `OR_DCE_TTP` | s | scaled to the data | some modes |
| `_DCE_fitR2` | `OR_DCE_FITR2` | 1 | 0 to 1.02375 | some modes |

## Limits

- Set the bolus arrival time for each scan.
- The pharmacokinetic models use a population arterial input and one tissue T1
  for all voxels.
- The hematocrit is fixed at 0.42.
- Validated with research datasets replayed through the MRD server, not on a
  scanner.

`OpenReconLabel.json` is generated from `openrecon_profile.json`:

```bash
python3 workflows/openrecon_webapp.py render-label recipes/dce-mri/openrecon_profile.json --write
```

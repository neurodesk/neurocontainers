# B1 and B0 Mapping OpenRecon Adapter

Computes B0 field maps from dual-echo field-map scans, or relative transmit B1
maps from AFI or double-angle scans inline on Siemens scanners. For research
use only.

**Input:** one gradient-echo field map with phase difference and magnitude, or
one scan with the two magnitude volumes of an AFI or double-angle acquisition.
The images are combined on their original slices and must share one grid. The
reconstruction stops with an error, and still returns the originals, when
timing it needs is missing or images do not belong together.

## Parameters

| Parameter | Type | Default | Description |
| --- | --- | --- | --- |
| `config` | choice | `b1b0mapping` | Selects this reconstruction |
| `sendoriginal` | boolean | `true` | Returns the original images first |
| `mode` | choice | `b0_dual_echo` | Acquisition. What the scan contains. Choices: `b0_dual_echo` (B0: phase difference and magnitude), `b1_afi` (B1: actual flip angle (AFI)), `b1_dam` (B1: double angle (DAM)). |
| `deltate` | double | `0.0` | Echo time difference (ms). 0 reads it from the protocol. |
| `flipangle` | double | `0.0` | Nominal flip angle (deg). The smaller angle for the double-angle method. 0 reads it from the protocol. |
| `tr1` | double | `0.0` | AFI short repetition time (ms). 0 reads it from the protocol. |
| `tr2` | double | `0.0` | AFI long repetition time (ms). 0 reads it from the protocol. |
| `mask` | double | `0.1` | Foreground threshold. Voxels below this fraction of the 99th signal percentile are set to 0. |
| `smoothing` | double | `6.0` | B1 smoothing (mm). Width of the Gaussian filter within the mask. 0 turns it off. |

## Output

The original images are returned first, then these series on the slices of the
first image set. Pixel values convert to the unit with the DICOM rescale slope
and intercept. Values outside the range are set to its limit and counted in the
series comment metadata. Voxels without a valid fit are 0.

| Series suffix | ImageType value | Unit | Range | Returned |
| --- | --- | --- | --- | --- |
| `_B0_Hz` | `OR_B0_HZ` | Hz | -1023.5 to 1023.5 | some modes |
| `_B0_ppm` | `OR_B0_PPM` | [ppm] | -10.235 to 10.235 | some modes |
| `_B1_relative` | `OR_B1REL` | 1 | 0 to 2.0475 | some modes |

## Limits

- Select the acquisition that was scanned. The default is a B0 field map.
- Bloch-Siegert B1 mapping of the web app is not offered on the scanner.
- Validated with research datasets replayed through the MRD server, not on a
  scanner.

`OpenReconLabel.json` is generated from `openrecon_profile.json`:

```bash
python3 workflows/openrecon_webapp.py render-label recipes/b1-b0-mapping/openrecon_profile.json --write
```

# SPM bias field correction

OpenRecon config `spmbiasfield` removes the smooth intensity bias from reconstructed
magnitude images with SPM unified segmentation (Ashburner & Friston 2005). At 7T the
transmit field (B1+) is strongly inhomogeneous; clinical images then show bright and
dark regions, for example a left-right asymmetry in DWI, and T1-weighted images have
varying grey/white contrast. The corrected images make visual reading and downstream
processing more uniform.

The container runs the official compiled SPM standalone on the free MATLAB Runtime,
so the scanner does not need a MATLAB licence.

## Inputs

Single-channel 2D magnitude images forming a regular volume: a 3D acquisition sent
partition by partition, or a contiguous multi-slice stack. Each source volume
(series, echo, repetition) is corrected separately. The field of view should cover
the head, because SPM registers the volume to its tissue probability maps.

## Outputs

| Series | Content | Parameter |
| --- | --- | --- |
| 100 `<series>-original` | the unchanged input images | `sendoriginal` (default on) |
| 200 `<series>-SPM_BICO` | bias field corrected images, same data type and geometry as the input | always |
| 201-205 `<series>-SPM_C1_GM` ... `SPM_C5_SOFT` | SPM tissue probability maps c1-c5 (grey matter, white matter, CSF, bone, soft tissue), probability x 1000 | `sendsegmentation` (default off) |

The original images are sent first, so they arrive even if SPM fails. Derived
series are `DERIVED\PRIMARY\M\<suffix>` images with new series and instance UIDs and
keep the source slice geometry (`Keep_image_geometry=1`). Further volumes in the
same connection use series numbers +10, +20, ...

## Parameters

`biasfwhm` (default 20 mm) and `biasreg` (default 0.001, SPM's "medium") are the SPM
bias settings. The 20 mm FWHM is shorter than SPM's 30-150 mm menu (SPM accepts it in
a batch) so that the field follows the strong spatial B1+ variation at 7T. The
remaining settings match the bias field batch the protocol was tuned
with: tissue probability maps `TPM.nii` with 1, 1, 2, 3, 4, 2 Gaussians, MRF 1, no
clean-up, warping regularisation `[0 0.001 0.5 0.05 0.2]`, MNI affine
regularisation, smoothness 0 and sampling distance 3 mm.

## Command line

```sh
spmbiasfield T1w.nii output_folder --tissues --biasfwhm 20 --biasreg 0.001
```

writes `mT1w.nii` and, with `--tissues`, `c1T1w.nii` ... `c5T1w.nii`.

## Offline scanner simulation

Inside the container, convert a DICOM series to MRD, run the OpenRecon server and
client, and convert the returned images back to DICOM:

```sh
cd /opt/code/python-ismrmrd-server
python enhanceddicom2mrd.py /data/dicom_series -o /tmp/input.h5
python main.py -v -H=0.0.0.0 -p=9002 -l=/tmp/server.log &
cd /tmp
# UI parameters as the scanner sends them; client.py -c NAME reads NAME.json
echo '{"parameters": {"config": "spmbiasfield", "sendoriginal": true, "sendsegmentation": true}}' > spmbiasfield.json
python /opt/code/python-ismrmrd-server/client.py -p 9002 -c spmbiasfield -o /tmp/output.h5 /tmp/input.h5
python /opt/code/python-ismrmrd-server/mrd2dicom.py /tmp/output.h5 -o /data/output_dicom
```

`enhanceddicom2mrd.py` stores the DICOM ImagePositionPatient (first voxel) as the MRD
position and marks it with `OpenReconPositionConvention=first_voxel`; scanner images
carry the slice centre, which is the default.

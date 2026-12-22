import ismrmrd
import csv
import copy
import glob
import os
import itertools
import json
import logging
import shutil
import traceback
import numpy as np
import numpy.fft as fft
import xml.dom.minidom
import base64
import ctypes
import re
import tempfile
import uuid
import mrdhelper
import constants
from time import perf_counter
import nibabel as nib
import subprocess


# Folder for debug output files
debugFolder = "/tmp/share/debug"
mmSegmentInputPath = "/opt/input.nii.gz"
mmSegmentOutputPath = "/opt/input_dseg.nii.gz"
mmSegmentInputFilename = "input.nii.gz"
mmSegmentOutputFilename = "input_dseg.nii.gz"
mmMetricsSegmentationPath = "/tmp/musclemap_input_dseg_metrics.nii.gz"
mmMetricsSegmentationFilename = "musclemap_input_dseg_metrics.nii.gz"
mmMetricsFatFilename = "musclemap_metrics_fat.nii.gz"
mmMetricsWaterFilename = "musclemap_metrics_water.nii.gz"
mmMetricsOutputDir = "/tmp/musclemap_metrics"
mmMetricsMethod = "average"
metricsMethodParameterId = "metricsmethod"
metricsMethodLegacyAliasParameterId = "fatquantification"
metricsMethodDefault = "auto"
metricsMethodAliases = {
    "": metricsMethodDefault,
    "AUTO": "auto",
    "AUTOMATIC": "auto",
    "DIXON": "dixon",
    "FAT_FRACTION": "dixon",
    "FATFRACTION": "dixon",
    "GMM": "gmm",
    "KMEANS": "kmeans",
    "K_MEANS": "kmeans",
    "AVERAGE": "average",
    "AVG": "average",
    "INTENSITY": "average",
}
metricsClusteringComponents = 3
companionPositionToleranceMm = 0.1
companionFovToleranceMm = 0.1
companionDirectionDotMin = 0.9999
fatWaterSwapMedianThresholdPct = 50.0
metricsFallbackReasonDescriptions = {
    "not_dixon": "non-Dixon input",
    "no_companions": "no Fat/Water companions",
    "no_fat_companion": "no Fat companion",
    "no_water_companion": "no Water companion",
    "ambiguous_companion": "ambiguous companion volume",
    "geometry_mismatch": "companion geometry mismatch",
    "invalid_companion_intensity": "invalid companion intensity",
    "water_source": "Water contrast unsupported for clustering",
    "opposed_phase_source": "Opposed-Phase contrast unsupported for clustering",
    "method_failed": "extraction failed",
}
muscleMapWholebodyModelVersionEnv = "MUSCLEMAP_WHOLEBODY_MODEL_VERSION"
metricsSeriesIndex = 120
muscleMapDisplayLabel = "Musclemap"
muscleMapImageTypeToken = "MUSCLEMAP"
segmentSourceGeometryMetaKey = "SegmentSourceGeometry"
segmentOutputGeometryMetaKey = "SegmentOutputGeometry"
segmentSourceGeometryImageTypeValue4 = muscleMapImageTypeToken
segmentSourceGeometryImageType = (
    f"DERIVED\\PRIMARY\\SEGMENTATION\\{segmentSourceGeometryImageTypeValue4}"
)
segmentPostProcessingMetaKey = "SegmentPostProcessing"
segmentPostProcessingChildRoleMetaKey = "SegmentPostProcessingChildRole"
segmentPostProcessingImageTypeValue4 = f"{muscleMapImageTypeToken}_postprocessing"
segmentPostProcessingImageType = (
    f"DERIVED\\PRIMARY\\SEGMENTATION\\{segmentPostProcessingImageTypeValue4}"
)
originalImageTypeValue3 = "M"
reservedScannerSeriesIndices = {99}
scannerPartitionIndex = 0
scannerWriteUnsafeMetaKeys = {
    "ImageTypeValue3",
}
sourceGroupHeaderFields = (
    "contrast",
    "phase",
    "repetition",
    "set",
    "average",
)
singlePartitionScannerFields = (
    "Actual3DImagePartNumber",
    "AnatomicalPartitionNo",
)
partitionCountMetaKeys = (
    "partition_count",
    "PartitionCount",
    "NoOfPartitions",
)
miniheadStorageFieldSpecs = (
    ("Actual3DImagePartNumber", "DICOM", "Actual3DImagePartNumber"),
    ("Actual3DImaPartNumber", "DICOM", "Actual3DImagePartNumber"),
    ("NumberInSeries", "DICOM", "NumberInSeries"),
    ("ProtocolSliceNumber", "DICOM", "ProtocolSliceNumber"),
    ("SliceNo", "DICOM", "SliceNo"),
    ("AnatomicalPartitionNo", "CONTROL", "AnatomicalPartitionNo"),
    ("AnatomicalSliceNo", "CONTROL", "AnatomicalSliceNo"),
    ("ChronSliceNo", "CONTROL", "ChronSliceNo"),
    ("IsmrmrdSliceNo", "CONTROL", "IsmrmrdSliceNo"),
)
sourceParentReferenceMetaKeys = {
    "DicomEngineDimString",
    "MFInstanceNumber",
    "MultiFrameSOPInstanceUID",
    "PSMultiFrameSOPInstanceUID",
    "PSSeriesInstanceUID",
    "SOPInstanceUID",
}
sourceParentReferenceMetaPrefixes = (
    "ReferencedGSPS",
    "ReferencedImageSequence",
)
dixonImageTypeDisplayOrder = (
    "WATER",
    "IN_PHASE",
    "OPPOSED_PHASE",
    "FAT",
)
dixonImageTypeParameterIds = {
    "WATER": "segmentwater",
    "IN_PHASE": "segmentinphase",
    "OPPOSED_PHASE": "segmentopposedphase",
    "FAT": "segmentfat",
}
dixonImageTypeDefaultSelections = {
    "WATER": False,
    "IN_PHASE": False,
    "OPPOSED_PHASE": True,
    "FAT": False,
}
dixonImageTypeAliases = {
    "W": "WATER",
    "WATER": "WATER",
    "F": "FAT",
    "FAT": "FAT",
    "IN": "IN_PHASE",
    "INPHASE": "IN_PHASE",
    "IN_PHASE": "IN_PHASE",
    "OPP": "OPPOSED_PHASE",
    "OPP_PHASE": "OPPOSED_PHASE",
    "OPPOSED": "OPPOSED_PHASE",
    "OPPOSED_PHASE": "OPPOSED_PHASE",
    "OUT": "OPPOSED_PHASE",
    "OUTPHASE": "OPPOSED_PHASE",
    "OUT_PHASE": "OPPOSED_PHASE",
}
# Whole-body Fat-Fraction composing mode (GUI checkbox: off/native).
# Fat-Fraction is the most expendable Dixon contrast (recomputable offline from
# composed Water/Fat), so the segmentation hijacks the FAT_FRACTION inline compose
# channel and is combined across stations:
#   native  - reuse the genuine Fat-Fraction images as carriers, overwrite their
#             pixel data with the labels, and patch display names to MuscleMap
#             while preserving FF routing identity.
# See OpenReconREADME.md for the trade-off and the Adaptive-blending re-threshold
# caveat. The legacy `composesegmentationnativeff` boolean remains accepted as a
# programmatic fallback.
composeSegmentationParameterId = "composesegmentation"
composeSegmentationNativeFfParameterId = "composesegmentationnativeff"
composeSegmentationModeAliases = {
    "": "off",
    "OFF": "off",
    "NO": "off",
    "NONE": "off",
    "DISABLED": "off",
    "FALSE": "off",
    "TRUE": "native",
    "YES": "native",
    "ON": "native",
    "ENABLED": "native",
    "NATIVE": "native",
    "NATIVE_FF": "native",
    "REUSE": "native",
    "REUSE_FAT_FRACTION": "native",
    "VERBATIM": "native",
}
composeNativeFfMarkerMetaKey = "MuscleMapComposeNativeFF"
composeFatFractionTypeToken = "FAT_FRAC"
composeFatFractionTargetImageTypeValue3 = "DIXON"
composeFatFractionImageType = (
    f"DERIVED\\PRIMARY\\{composeFatFractionTargetImageTypeValue3}\\{composeFatFractionTypeToken}"
)
composeFatFractionTokenAliases = {
    "FAT_FRAC",
    "FAT_FRACTION",
    "FATFRAC",
    "FATFRACTION",
    "F_FRACTION",
}
dixonDerivedNonAnatomicalTokenAliases = composeFatFractionTokenAliases | {
    "FF",
    "EFF_FF",
    "WATER_FRAC",
    "WATER_FRACTION",
    "W_FRACTION",
}
metricsOutputModeDefault = "all"
metricsOutputModeAliases = {
    "": metricsOutputModeDefault,
    "ALL": "all",
    "DICOM": "dicom",
    "DICOM_SERIES": "dicom",
    "BURN_SERIES": "dicom",
    "BURNSERIES": "dicom",
    "COMMENTS": "comments",
    "IMAGE_COMMENTS": "comments",
    "IMAGECOMMENTS": "comments",
    "MINIHEAD": "minihead",
    "ICE_MINIHEAD": "minihead",
    "ICEMINIHEAD": "minihead",
    "METADATA": "metadata",
    "NONE": "none",
    "NO": "none",
    "OFF": "none",
    "DISABLED": "none",
}
metricsOutputModeFlags = {
    "all": (True, True, True, True),
    "dicom": (True, True, False, False),
    "comments": (True, False, True, False),
    "minihead": (True, False, False, True),
    "metadata": (True, False, True, True),
    "none": (False, False, False, False),
}


def process(connection, config, metadata):
    logging.info("Config: \n%s", config)
    selectedDixonImageTypes = _resolve_selected_dixon_image_types(config)
    logging.info(
        "MuscleMap Dixon segmentation input selection: %s",
        _format_selected_dixon_image_types(selectedDixonImageTypes),
    )

    # The FAT_FRACTION inline compose container is pre-sized to a single
    # contrast's slot count (m_iNumberTotal). Emitting more than one
    # FAT_FRAC-tagged segmentation series (e.g. Water and Fat both selected)
    # would overfill it and switch composing off for the whole measurement
    # (the COCOS "internal inconsistency" abort). In compose mode, restrict
    # segmentation to a single Dixon contrast.
    if _resolve_compose_segmentation_mode(config) != "off" and len(selectedDixonImageTypes) > 1:
        kept = next(
            image_type
            for image_type in dixonImageTypeDisplayOrder
            if image_type in selectedDixonImageTypes
        )
        logging.warning(
            "compose_segmentation: %d segmentation contrasts selected (%s); restricting "
            "to %s so only one FAT_FRAC-tagged series is produced and the FAT_FRACTION "
            "compose channel is not overfilled",
            len(selectedDixonImageTypes),
            _format_selected_dixon_image_types(selectedDixonImageTypes),
            kept,
        )
        selectedDixonImageTypes = {kept}

    # Metadata should be MRD formatted header, but may be a string
    # if it failed conversion earlier
    try:
        # Disabled due to incompatibility between PyXB and Python 3.8:
        # https://github.com/pabigot/pyxb/issues/123
        # # logging.info("Metadata: \n%s", metadata.toxml('utf-8'))

        logging.info("Incoming dataset contains %d encodings", len(metadata.encoding))
        logging.info(
            "First encoding is of type '%s', with a matrix size of (%s x %s x %s) and a field of view of (%s x %s x %s)mm^3",
            metadata.encoding[0].trajectory,
            metadata.encoding[0].encodedSpace.matrixSize.x,
            metadata.encoding[0].encodedSpace.matrixSize.y,
            metadata.encoding[0].encodedSpace.matrixSize.z,
            metadata.encoding[0].encodedSpace.fieldOfView_mm.x,
            metadata.encoding[0].encodedSpace.fieldOfView_mm.y,
            metadata.encoding[0].encodedSpace.fieldOfView_mm.z,
        )

    except:
        logging.info("Improperly formatted metadata: \n%s", metadata)

    # Continuously parse incoming data parsed from MRD messages
    acqGroup = []
    imgGroup = []
    processableImageGroups = {}
    inputVolumeSummaries = {}
    passthroughImages = []
    inputImagesForSeriesRegistry = []
    sentImagesForSummary = []
    waveformGroup = []
    try:
        for item in connection:
            # ----------------------------------------------------------
            # Raw k-space data messages
            # ----------------------------------------------------------
            if isinstance(item, ismrmrd.Acquisition):
                # Accumulate all imaging readouts in a group
                if (
                    not item.is_flag_set(ismrmrd.ACQ_IS_NOISE_MEASUREMENT)
                    and not item.is_flag_set(ismrmrd.ACQ_IS_PARALLEL_CALIBRATION)
                    and not item.is_flag_set(ismrmrd.ACQ_IS_PHASECORR_DATA)
                    and not item.is_flag_set(ismrmrd.ACQ_IS_NAVIGATION_DATA)
                ):
                    acqGroup.append(item)

                # When this criteria is met, run process_raw() on the accumulated
                # data, which returns images that are sent back to the client.
                if item.is_flag_set(ismrmrd.ACQ_LAST_IN_SLICE):
                    logging.info("Processing a group of k-space data")
                    # image = process_raw(acqGroup, connection, config, metadata)
                    acqGroup = []

            # ----------------------------------------------------------
            # Image data messages
            # ----------------------------------------------------------
            elif isinstance(item, ismrmrd.Image):
                inputImagesForSeriesRegistry.append(item)

                # Only process the selected magnitude Dixon image type(s).
                # Phase/complex images and unselected Dixon contrasts are returned
                # as source-native original/passthrough images.
                tmpMeta = ismrmrd.Meta.deserialize(item.attribute_string)
                inputDecision = _resolve_segmentation_input_decision(
                    item,
                    tmpMeta,
                    selectedDixonImageTypes,
                )
                dicomImageType = inputDecision["dicom_image_type"]
                imageTypeValue3 = inputDecision["image_type_value3"]
                imageTypeValue4 = inputDecision["image_type_value4"]
                dixonImageType = inputDecision["dixon_image_type"]
                itemVolumeKey = _build_image_volume_key(item)
                itemProcessGroupKey = _build_process_group_key(item, tmpMeta, dixonImageType)
                
                # Check ISMRMRD image type for magnitude vs phase/complex (data representation).
                # image_type=0 is not standard, but some generators leave it unset.
                if item.image_type == 0:
                    logging.warning(
                        "Received non-standard MRD image_type=0 for volume key %s; treating it as magnitude",
                        itemVolumeKey,
                    )
                
                shouldProcess = inputDecision["should_process"]
                logging.info(
                    "Resolved image typing: volume_key=%s, process_group_key=%s, dicom_type=%s, value3=%s, value4=%s, dixon_type=%s, selected_dixon_types=%s, image_type=%s, is_magnitude=%s, is_dixon=%s, should_process=%s",
                    itemVolumeKey,
                    itemProcessGroupKey,
                    dicomImageType,
                    imageTypeValue3 or "N/A",
                    imageTypeValue4 or "N/A",
                    dixonImageType or "N/A",
                    sorted(selectedDixonImageTypes),
                    item.image_type,
                    inputDecision["is_magnitude"],
                    inputDecision["is_dixon"],
                    shouldProcess,
                )
                _record_input_volume_summary(
                    inputVolumeSummaries,
                    item,
                    tmpMeta,
                    dicomImageType,
                    imageTypeValue3,
                    imageTypeValue4,
                    shouldProcess,
                    dixon_image_type=dixonImageType,
                    selected_dixon_image_types=selectedDixonImageTypes,
                    summary_key=itemProcessGroupKey,
                )
                
                if shouldProcess:
                    processableImageGroups.setdefault(itemProcessGroupKey, []).append(item)
                else:
                    tmpMeta["Keep_image_geometry"] = 1
                    item.attribute_string = tmpMeta.serialize()
                    passthroughImages.append(item)
                    continue

            # ----------------------------------------------------------
            # Waveform data messages
            # ----------------------------------------------------------
            elif isinstance(item, ismrmrd.Waveform):
                waveformGroup.append(item)

            elif item is None:
                break

            else:
                logging.error("Unsupported data type %s", type(item).__name__)

        logging.info(
            "Input stream drained before MuscleMap processing: passthrough_images=%d processable_volumes=%d processable_images=%d",
            len(passthroughImages),
            len(processableImageGroups),
            sum(len(group) for group in processableImageGroups.values()),
        )

        derivedSeriesAllocator = _build_connection_series_allocator(inputImagesForSeriesRegistry)
        opre_sendoriginal = _as_config_bool(
            mrdhelper.get_json_config_param(config, 'sendoriginal', default=True, type='bool')
        )
        compose_mode = _resolve_compose_segmentation_mode(config)
        if compose_mode == "restamp":
            logging.info(
                "compose_segmentation=restamp: the MuscleMap label volume will be stamped "
                "as the Fat-Fraction Dixon contrast (%s) and the genuine Fat-Fraction "
                "passthrough images will be suppressed so the segmentation occupies the "
                "FAT_FRACTION inline compose channel",
                composeFatFractionImageType,
            )
        elif compose_mode == "native":
            logging.info(
                "compose_segmentation=native: the genuine Fat-Fraction images will be "
                "reused as carriers with their pixel data replaced by the segmentation "
                "labels and their display names patched to MuscleMap, so the segmentation "
                "inherits the real Fat-Fraction ComposingGroup routing",
            )

        # Genuine Fat-Fraction images, kept aside for native-carrier compose.
        composeNativeFfCarriers = (
            [image for image in inputImagesForSeriesRegistry if _is_compose_fat_fraction_image(image)]
            if compose_mode == "native"
            else None
        )
        metricsOutputConfig = _resolve_metrics_output_config(config)
        dixonCompanionGroups = None
        if metricsOutputConfig["compute_metrics"]:
            try:
                dixonCompanionGroups = _build_dixon_companion_groups(inputImagesForSeriesRegistry)
                logging.info(
                    "Built Dixon companion index before segmentation: water_volumes=%d fat_volumes=%d",
                    len(dixonCompanionGroups.get("WATER") or []),
                    len(dixonCompanionGroups.get("FAT") or []),
                )
            except Exception:
                logging.warning(
                    "Failed to build Dixon companion index; continuing without companions:\n%s",
                    traceback.format_exc(),
                )
                dixonCompanionGroups = None

        def _suppress_compose_target(images, label):
            if compose_mode == "off":
                return images
            kept = [image for image in images if not _is_compose_fat_fraction_image(image)]
            suppressed = len(images) - len(kept)
            if suppressed:
                logging.info(
                    "compose_segmentation: suppressed %d Fat-Fraction %s image(s) of %d so "
                    "the segmentation can occupy the FAT_FRACTION compose channel",
                    suppressed,
                    label,
                    len(images),
                )
            else:
                logging.warning(
                    "compose_segmentation: no Fat-Fraction %s images detected to suppress; "
                    "the segmentation will be stamped as FAT_FRACTION but the inline composer "
                    "only combines it when the protocol declares a Fat-Fraction contrast",
                    label,
                )
            return kept

        passthroughOutputImages = []
        if opre_sendoriginal:
            originals_for_send = _suppress_compose_target(inputImagesForSeriesRegistry, "original")
            logging.info(
                "Restamping %d input image(s) as source-native original passthrough output before derived MuscleMap outputs",
                len(originals_for_send),
            )
            passthroughOutputImages.extend(
                _restamp_passthrough_groups(
                    originals_for_send,
                    "ORIGINAL",
                    derivedSeriesAllocator,
                )
            )
        elif passthroughImages:
            passthrough_for_send = _suppress_compose_target(passthroughImages, "passthrough")
            logging.info(
                "Restamping %d non-processed passthrough image(s) as source-native passthrough output",
                len(passthrough_for_send),
            )
            passthroughOutputImages.extend(
                _restamp_passthrough_groups(
                    passthrough_for_send,
                    "PASSTHROUGH",
                    derivedSeriesAllocator,
                )
            )

        # Stream validated originals/passthrough before running MuscleMap
        # inference so the scanner keeps them even if segmentation fails.
        if passthroughOutputImages:
            _log_and_validate_output_series_contract(
                passthroughOutputImages,
                inputImagesForSeriesRegistry,
                context="before_passthrough_send",
            )
            _send_images_with_summary(
                connection,
                passthroughOutputImages,
                "validated_passthrough_output",
                sentImagesForSummary,
                log_now=False,
            )

        for volume_key, imgGroup in processableImageGroups.items():
            logging.info(
                "Processing buffered image volume after input drain: volume_key=%s images=%d",
                volume_key,
                len(imgGroup),
            )
            image = process_image(
                imgGroup,
                connection,
                config,
                metadata,
                derived_series_allocator=derivedSeriesAllocator,
                compose_native_ff_carriers=composeNativeFfCarriers,
                dixon_companion_groups=dixonCompanionGroups,
            )
            derivedOutputImages = _as_image_list(image)
            if derivedOutputImages:
                _log_and_validate_output_series_contract(
                    sentImagesForSummary + derivedOutputImages,
                    inputImagesForSeriesRegistry,
                    context="before_derived_send",
                )
                _send_images_with_summary(
                    connection,
                    derivedOutputImages,
                    "validated_derived_output",
                    sentImagesForSummary,
                    log_now=False,
                )

        processableImageGroups.clear()

    except Exception as e:
        logging.error(traceback.format_exc())
        connection.send_logging(constants.MRD_LOGGING_ERROR, traceback.format_exc())

    finally:
        _log_input_volume_summaries(inputVolumeSummaries)
        _log_send_batch_summary(sentImagesForSummary, "connection_total")
        connection.send_close()

# from https://github.com/benoitberanger/openrecon-template/blob/main/app/i2i-save-original-images.py
def compute_nifti_affine(image_header, voxel_size, slice_axis=None):
    # MRD stores geometry in DICOM/LPS (x=Left, y=Posterior, z=Superior).
    # NIfTI uses RAS (x=Right, y=Anterior, z=Superior).
    # Convert by negating x and y components.
    lps_to_ras = np.array([-1, -1, 1], dtype=float)

    position  = np.array(image_header.position)  * lps_to_ras
    read_dir  = np.array(image_header.read_dir)   * lps_to_ras
    phase_dir = np.array(image_header.phase_dir)  * lps_to_ras
    raw_slice_dir = np.array(image_header.slice_dir, dtype=float)
    if np.linalg.norm(raw_slice_dir) < 1e-8 and slice_axis is not None:
        raw_slice_dir = np.asarray(slice_axis, dtype=float)
    slice_dir = raw_slice_dir * lps_to_ras

    # Construct rotation-scaling matrix
    rotation_scaling_matrix = np.column_stack([
        voxel_size[0] * read_dir,
        voxel_size[1] * phase_dir,
        voxel_size[2] * slice_dir,
    ])

    # Construct affine matrix
    affine = np.eye(4)
    affine[:3, :3] = rotation_scaling_matrix
    affine[:3,  3] = position

    return affine


def _get_first_sequence_param(metadata, name):
    try:
        seq = metadata.sequenceParameters
        values = getattr(seq, name)
        if values is None:
            return None
        if isinstance(values, (list, tuple)):
            if len(values) == 0:
                return None
            return float(values[0])
        return float(values)
    except Exception:
        return None


def _format_acq_time_from_stamp(stamp):
    try:
        total_seconds = float(stamp) * 2.5e-3
    except Exception:
        return None

    if total_seconds < 0:
        return None

    hours = int(total_seconds // 3600) % 24
    minutes = int((total_seconds % 3600) // 60)
    seconds = total_seconds - (hours * 3600 + minutes * 60)
    return f"{hours:02d}{minutes:02d}{seconds:06.3f}"


def _get_first_meta_float(meta_obj, keys):
    for key in keys:
        try:
            value = meta_obj.get(key)
            if value is None:
                continue
            if isinstance(value, (list, tuple)):
                if len(value) == 0:
                    continue
                return float(value[0])
            return float(value)
        except Exception:
            continue
    return None


def _get_first_meta_int(meta_obj, keys):
    for key in keys:
        try:
            value = meta_obj.get(key)
            if value is None:
                continue
            if isinstance(value, (list, tuple)):
                if len(value) == 0:
                    continue
                return int(value[0])
            return int(value)
        except Exception:
            continue
    return None


def _meta_text_values(value):
    if value is None:
        return []

    if isinstance(value, (list, tuple)):
        raw_values = value
    else:
        raw_values = str(value).split("\\")

    values = []
    for raw_value in raw_values:
        text = str(raw_value).strip()
        if text:
            values.append(text.upper())
    return values


def _extract_dicom_image_type_values(meta_obj):
    dicom_values = _meta_text_values(meta_obj.get("DicomImageType"))
    if dicom_values:
        return dicom_values

    image_type_values = _meta_text_values(meta_obj.get("ImageType"))
    if not image_type_values:
        return []

    # If ImageType already contains 3+ backslash-separated components
    # (e.g. "DERIVED\PRIMARY\DIXON\OPP_PHASE"), it is a complete DICOM
    # image type string and should be used directly without padding.
    if len(image_type_values) >= 3:
        return image_type_values

    value3 = _meta_text_values(meta_obj.get("ImageTypeValue3"))
    prefix = ["", "", value3[0] if value3 else ""]
    return prefix + image_type_values


def _get_dicom_image_type_value(meta_obj, index):
    values = _extract_dicom_image_type_values(meta_obj)
    if len(values) > index:
        return values[index]
    return ""


def _first_non_empty_text(*values):
    for value in values:
        if isinstance(value, (list, tuple)):
            for item in value:
                text = _first_non_empty_text(item)
                if text:
                    return text
            continue

        if value is None:
            continue

        text = str(value).strip()
        if text and text.upper() != "N/A":
            return text

    return ""


def _get_meta_text(meta_obj, key):
    try:
        return _first_non_empty_text(meta_obj.get(key))
    except Exception:
        return ""


def _as_config_bool(value):
    if isinstance(value, str):
        return value.strip().lower() in ("1", "true", "yes", "on")
    return bool(value)


def _config_parameters(config):
    if isinstance(config, str):
        try:
            config = json.loads(config)
        except Exception:
            return {}

    if not isinstance(config, dict):
        return {}

    parameters = config.get("parameters")
    if isinstance(parameters, dict):
        return parameters
    return config


def _get_config_bool(config, key, default=False):
    parameters = _config_parameters(config)
    return _as_config_bool(parameters.get(key, default))


def _resolve_selected_dixon_image_types(config):
    selected = set()
    for image_type in dixonImageTypeDisplayOrder:
        parameter_id = dixonImageTypeParameterIds[image_type]
        default = dixonImageTypeDefaultSelections[image_type]
        if _get_config_bool(config, parameter_id, default):
            selected.add(image_type)
    return selected


def _format_selected_dixon_image_types(selected_image_types):
    selected_image_types = set(selected_image_types or [])
    labels = [
        image_type
        for image_type in dixonImageTypeDisplayOrder
        if image_type in selected_image_types
    ]
    return ", ".join(labels) if labels else "none"


def _normalize_metrics_output_mode(value):
    raw_value = _first_non_empty_text(value)
    normalized = re.sub(r"[\s-]+", "_", raw_value.strip().upper())
    normalized = re.sub(r"_+", "_", normalized).strip("_")
    mode = metricsOutputModeAliases.get(normalized)
    if mode:
        return mode
    logging.warning(
        "Unknown MuscleMap metrics output mode %s; using default %s",
        raw_value,
        metricsOutputModeDefault,
    )
    return metricsOutputModeDefault


def _resolve_metrics_output_config(config):
    parameters = _config_parameters(config)
    if "metricsoutput" in parameters:
        mode = _normalize_metrics_output_mode(parameters.get("metricsoutput"))
        (
            compute_metrics,
            metrics_burn_series,
            metrics_in_comments,
            metrics_in_minihead,
        ) = metricsOutputModeFlags[mode]
        return {
            "mode": mode,
            "compute_metrics": compute_metrics,
            "metrics_burn_series": metrics_burn_series,
            "metrics_in_comments": metrics_in_comments,
            "metrics_in_minihead": metrics_in_minihead,
            "legacy_compute_metrics_flag": None,
        }

    legacy_compute_metrics_flag = _get_config_bool(config, "computemetrics", True)
    metrics_burn_series = _get_config_bool(config, "metricsburnseries", True)
    metrics_in_comments = _get_config_bool(config, "metricsincomments", True)
    metrics_in_minihead = _get_config_bool(config, "metricsinminihead", True)
    compute_metrics = (
        legacy_compute_metrics_flag
        or metrics_burn_series
        or metrics_in_comments
        or metrics_in_minihead
    )
    return {
        "mode": "legacy",
        "compute_metrics": compute_metrics,
        "metrics_burn_series": metrics_burn_series,
        "metrics_in_comments": metrics_in_comments,
        "metrics_in_minihead": metrics_in_minihead,
        "legacy_compute_metrics_flag": legacy_compute_metrics_flag,
    }


def _normalize_metrics_method(value):
    raw_value = _first_non_empty_text(value)
    normalized = re.sub(r"[\s-]+", "_", raw_value.strip().upper())
    normalized = re.sub(r"_+", "_", normalized).strip("_")
    method = metricsMethodAliases.get(normalized)
    if method:
        return method
    logging.warning(
        "Unknown MuscleMap metrics method %s; using default %s",
        raw_value,
        metricsMethodDefault,
    )
    return metricsMethodDefault


def _resolve_metrics_method(config):
    parameters = _config_parameters(config)
    if metricsMethodParameterId in parameters:
        return _normalize_metrics_method(parameters.get(metricsMethodParameterId))
    if metricsMethodLegacyAliasParameterId in parameters:
        return _normalize_metrics_method(parameters.get(metricsMethodLegacyAliasParameterId))
    return metricsMethodDefault


def _format_metrics_fallback_reason(reason):
    reason = _first_non_empty_text(reason)
    if not reason:
        return ""
    return metricsFallbackReasonDescriptions.get(reason, reason.replace("_", " "))


def _image_measurement_uid(image):
    header = image.getHead() if hasattr(image, "getHead") else image
    return int(getattr(header, "measurement_uid", 0))


def _build_process_group_key(image, meta_obj, dixon_image_type):
    minihead_text = _decode_ice_minihead(meta_obj)
    source_identity = _resolve_source_series_identity(meta_obj, minihead_text)
    return (
        _image_measurement_uid(image),
        source_identity["series_instance_uid"],
        *_build_image_volume_key(image),
        dixon_image_type or "NON_DIXON",
    )


def _extract_frame_of_reference_uid(meta_obj, minihead_text=None):
    if meta_obj is None:
        return ""
    if minihead_text is None:
        minihead_text = _decode_ice_minihead(meta_obj)
    return _first_non_empty_text(
        _get_meta_text(meta_obj, "FrameOfReferenceUID"),
        _extract_minihead_string_value(minihead_text, "FrameOfReferenceUID"),
    )


def _non_dixon_image_type_tokens(meta_obj, minihead_text=None):
    if meta_obj is None:
        return frozenset()
    if minihead_text is None:
        minihead_text = _decode_ice_minihead(meta_obj)
    candidate_groups = [
        _extract_dicom_image_type_values(meta_obj)[3:],
        meta_obj.get("ImageTypeValue4"),
        _extract_minihead_array_tokens(minihead_text, "ImageTypeValue4"),
    ]
    tokens = set()
    for group in candidate_groups:
        for text in _meta_text_values(group):
            normalized = _normalize_dixon_token_text(text)
            if not normalized:
                continue
            if normalized in dixonImageTypeAliases or normalized in dixonDerivedNonAnatomicalTokenAliases:
                continue
            tokens.add(normalized)
    return frozenset(tokens)


def _dixon_companion_role(image, meta_obj=None):
    if not _is_magnitude_image(image):
        return ""
    if meta_obj is None:
        try:
            meta_obj = ismrmrd.Meta.deserialize(image.attribute_string)
        except Exception:
            return ""
    if _is_dixon_derived_non_anatomical_image(meta_obj):
        return ""
    minihead_text = _decode_ice_minihead(meta_obj)
    dicom_values = _extract_dicom_image_type_values(meta_obj)
    candidate_groups = [
        dicom_values[3:],
        meta_obj.get("ImageTypeValue4"),
        _extract_minihead_array_tokens(minihead_text, "ImageTypeValue4"),
    ]
    matched_types = set()
    for group in candidate_groups:
        for text in _meta_text_values(group):
            normalized = _normalize_dixon_token_text(text)
            canonical = dixonImageTypeAliases.get(normalized)
            if canonical:
                matched_types.add(canonical)
    if len(matched_types) != 1:
        return ""
    role = next(iter(matched_types))
    return role if role in ("WATER", "FAT") else ""


def _build_dixon_companion_groups(images):
    grouped = {"WATER": {}, "FAT": {}}
    for image in _as_image_list(images):
        try:
            meta_obj = ismrmrd.Meta.deserialize(image.attribute_string)
        except Exception:
            continue
        role = _dixon_companion_role(image, meta_obj=meta_obj)
        if not role:
            continue
        minihead_text = _decode_ice_minihead(meta_obj)
        source_identity = _resolve_source_series_identity(meta_obj, minihead_text)
        group_key = (
            _image_measurement_uid(image),
            source_identity["series_instance_uid"],
            *_build_image_volume_key(image),
        )
        grouped[role].setdefault(group_key, []).append(image)
    return {
        "WATER": list(grouped["WATER"].values()),
        "FAT": list(grouped["FAT"].values()),
    }


def _extract_single_slice_spatial_shape(image):
    arr = np.asarray(image.data)
    if arr.ndim == 2:
        return (int(arr.shape[0]), int(arr.shape[1]))
    if arr.ndim == 3 and int(arr.shape[0]) == 1:
        return (int(arr.shape[1]), int(arr.shape[2]))
    if arr.ndim == 4 and int(arr.shape[0]) == 1 and int(arr.shape[1]) == 1:
        return (int(arr.shape[2]), int(arr.shape[3]))
    return None


def _validate_companion_pixel_intensities(ordered_images):
    for image in ordered_images:
        arr = np.asarray(image.data)
        if arr.size == 0 or not np.all(np.isfinite(arr)):
            return False, "invalid_companion_intensity"
        if float(np.min(arr)) < 0.0:
            return False, "invalid_companion_intensity"
    return True, ""


def _order_companion_to_segmentation(
    seg_headers,
    seg_images,
    seg_meta,
    companion_images,
):
    if not seg_headers or not companion_images:
        return None, "empty_volume"
    if len(companion_images) != len(seg_headers):
        return None, "slice_count_mismatch"

    cand_headers = [image.getHead() for image in companion_images]
    seg_uid = int(getattr(seg_headers[0], "measurement_uid", 0))
    cand_uids = {int(getattr(header, "measurement_uid", 0)) for header in cand_headers}
    if len(cand_uids) != 1 or next(iter(cand_uids)) != seg_uid:
        return None, "measurement_uid_mismatch"

    for field_name in ("average", "phase", "repetition"):
        seg_val = int(getattr(seg_headers[0], field_name, 0))
        if any(int(getattr(header, field_name, 0)) != seg_val for header in cand_headers):
            return None, f"{field_name}_mismatch"

    seg_for_uid = _extract_frame_of_reference_uid(seg_meta[0]) if seg_meta else ""
    try:
        cand_meta_0 = ismrmrd.Meta.deserialize(companion_images[0].attribute_string)
    except Exception:
        cand_meta_0 = ismrmrd.Meta()
    cand_for_uid = _extract_frame_of_reference_uid(cand_meta_0)
    if seg_for_uid and cand_for_uid and seg_for_uid != cand_for_uid:
        return None, "frame_of_reference_mismatch"

    seg_positions = []
    cand_positions = []
    for header in seg_headers:
        pos = _header_vector(header, "position")
        if pos.shape != (3,) or not np.all(np.isfinite(pos)):
            return None, "nonfinite_source_geometry"
        seg_positions.append(pos)
    for header in cand_headers:
        pos = _header_vector(header, "position")
        if pos.shape != (3,) or not np.all(np.isfinite(pos)):
            return None, "nonfinite_companion_geometry"
        cand_positions.append(pos)

    ordered = [None] * len(seg_headers)
    used_candidate_indices = set()
    for seg_idx, seg_pos in enumerate(seg_positions):
        matching_indices = [
            cand_idx
            for cand_idx, cand_pos in enumerate(cand_positions)
            if float(np.linalg.norm(cand_pos - seg_pos)) <= companionPositionToleranceMm
        ]
        if len(matching_indices) != 1:
            return None, "position_mismatch"
        cand_idx = matching_indices[0]
        if cand_idx in used_candidate_indices:
            return None, "duplicate_slice_position"
        used_candidate_indices.add(cand_idx)

        seg_header = seg_headers[seg_idx]
        cand_header = cand_headers[cand_idx]
        seg_shape = _extract_single_slice_spatial_shape(seg_images[seg_idx])
        cand_shape = _extract_single_slice_spatial_shape(companion_images[cand_idx])
        if seg_shape is None or cand_shape is None or seg_shape != cand_shape:
            return None, "pixel_shape_mismatch"

        try:
            seg_matrix = [int(seg_header.matrix_size[0]), int(seg_header.matrix_size[1])]
            cand_matrix = [int(cand_header.matrix_size[0]), int(cand_header.matrix_size[1])]
        except Exception:
            return None, "matrix_size_mismatch"
        if seg_matrix != cand_matrix:
            return None, "matrix_size_mismatch"

        seg_fov = _header_vector(seg_header, "field_of_view")
        cand_fov = _header_vector(cand_header, "field_of_view")
        if (
            seg_fov.size < 2
            or cand_fov.size < 2
            or not np.all(np.isfinite(seg_fov[:2]))
            or not np.all(np.isfinite(cand_fov[:2]))
            or float(np.max(np.abs(seg_fov[:2] - cand_fov[:2]))) > companionFovToleranceMm
        ):
            return None, "fov_mismatch"

        for dir_field in ("read_dir", "phase_dir"):
            seg_dir = _normalize_vector(_header_vector(seg_header, dir_field))
            cand_dir = _normalize_vector(_header_vector(cand_header, dir_field))
            if seg_dir is None or cand_dir is None:
                return None, f"{dir_field}_mismatch"
            if float(np.dot(seg_dir, cand_dir)) < companionDirectionDotMin:
                return None, f"{dir_field}_mismatch"

        seg_slice_dir = _normalize_vector(_header_vector(seg_header, "slice_dir"))
        cand_slice_dir = _normalize_vector(_header_vector(cand_header, "slice_dir"))
        if seg_slice_dir is not None and cand_slice_dir is not None:
            if float(np.dot(seg_slice_dir, cand_slice_dir)) < companionDirectionDotMin:
                return None, "slice_dir_mismatch"

        ordered[seg_idx] = companion_images[cand_idx]

    intensities_ok, intensity_reason = _validate_companion_pixel_intensities(ordered)
    if not intensities_ok:
        return None, intensity_reason

    return ordered, "matched"


def _select_companion_volume(
    role,
    seg_headers,
    seg_images,
    seg_meta,
    companion_groups,
):
    candidates = list((companion_groups or {}).get(role) or [])
    diagnostics = []
    passing = []
    saw_same_acquisition_candidate = False
    saw_invalid_intensity = False

    for candidate in candidates:
        first_head = candidate[0].getHead()
        try:
            first_meta = ismrmrd.Meta.deserialize(candidate[0].attribute_string)
        except Exception:
            first_meta = ismrmrd.Meta()
        first_minihead = _decode_ice_minihead(first_meta)
        cand_identity = _resolve_source_series_identity(first_meta, first_minihead)
        ordered, reason = _order_companion_to_segmentation(
            seg_headers,
            seg_images,
            seg_meta,
            candidate,
        )
        diag_entry = {
            "role": role,
            "volume_key": list(_build_image_volume_key(candidate[0])),
            "measurement_uid": int(getattr(first_head, "measurement_uid", 0)),
            "series_instance_uid": cand_identity["series_instance_uid"],
            "slice_count": len(candidate),
            "status": "accepted" if ordered is not None else "rejected",
            "reason": reason,
        }
        diagnostics.append(diag_entry)
        if ordered is not None:
            passing.append(
                {
                    "ordered": ordered,
                    "candidate": candidate,
                    "meta": first_meta,
                    "identity": cand_identity,
                    "series_index": int(getattr(first_head, "image_series_index", 0)),
                    "non_dixon_tokens": _non_dixon_image_type_tokens(first_meta, first_minihead),
                }
            )
        else:
            if reason == "invalid_companion_intensity":
                saw_invalid_intensity = True
                saw_same_acquisition_candidate = True
            elif reason not in (
                "measurement_uid_mismatch",
                "average_mismatch",
                "phase_mismatch",
                "repetition_mismatch",
            ):
                saw_same_acquisition_candidate = True

    if len(passing) == 1:
        return passing[0]["ordered"], "", diagnostics

    if len(passing) > 1:
        seg_ids = {id(img) for img in seg_images}
        exact_source_matches = [
            item for item in passing if {id(img) for img in item["candidate"]} == seg_ids
        ]
        if len(exact_source_matches) == 1:
            return exact_source_matches[0]["ordered"], "", diagnostics

        seg_meta_0 = seg_meta[0] if seg_meta else ismrmrd.Meta()
        seg_non_dixon_tokens = _non_dixon_image_type_tokens(seg_meta_0)
        token_matches = [
            item for item in passing if item["non_dixon_tokens"] == seg_non_dixon_tokens
        ]
        if len(token_matches) == 1:
            return token_matches[0]["ordered"], "", diagnostics

        return None, "ambiguous_companion", diagnostics

    missing_reason = "no_fat_companion" if role == "FAT" else "no_water_companion"
    if saw_invalid_intensity:
        return None, "invalid_companion_intensity", diagnostics
    if saw_same_acquisition_candidate:
        return None, "geometry_mismatch", diagnostics
    return None, missing_reason, diagnostics


def _plan_fat_quantification(
    requested_method,
    source_dixon_type,
    is_dixon_source,
    seg_headers,
    seg_images,
    seg_meta,
    companion_groups,
):
    requested = _normalize_metrics_method(requested_method)
    diagnostics = {"FAT": [], "WATER": []}

    if requested == "average":
        return {
            "requested": requested,
            "method": "average",
            "components": None,
            "fat_images": None,
            "water_images": None,
            "fallback_reason": "",
            "diagnostics": diagnostics,
        }

    if requested in ("gmm", "kmeans"):
        if source_dixon_type == "WATER":
            return {
                "requested": requested,
                "method": "average",
                "components": None,
                "fat_images": None,
                "water_images": None,
                "fallback_reason": "water_source",
                "diagnostics": diagnostics,
            }
        if source_dixon_type == "OPPOSED_PHASE":
            return {
                "requested": requested,
                "method": "average",
                "components": None,
                "fat_images": None,
                "water_images": None,
                "fallback_reason": "opposed_phase_source",
                "diagnostics": diagnostics,
            }
        return {
            "requested": requested,
            "method": requested,
            "components": metricsClusteringComponents,
            "fat_images": None,
            "water_images": None,
            "fallback_reason": "",
            "diagnostics": diagnostics,
        }

    # requested in ("auto", "dixon")
    if requested == "auto" and not is_dixon_source:
        return {
            "requested": requested,
            "method": "average",
            "components": None,
            "fat_images": None,
            "water_images": None,
            "fallback_reason": "not_dixon",
            "diagnostics": diagnostics,
        }

    if not companion_groups:
        return {
            "requested": requested,
            "method": "average" if requested == "auto" else None,
            "components": None,
            "fat_images": None,
            "water_images": None,
            "fallback_reason": "no_companions",
            "diagnostics": diagnostics,
        }

    fat_ordered, fat_reason, fat_diag = _select_companion_volume(
        "FAT",
        seg_headers,
        seg_images,
        seg_meta,
        companion_groups,
    )
    water_ordered, water_reason, water_diag = _select_companion_volume(
        "WATER",
        seg_headers,
        seg_images,
        seg_meta,
        companion_groups,
    )
    diagnostics = {"FAT": fat_diag, "WATER": water_diag}

    if fat_ordered is not None and water_ordered is not None:
        try:
            fat_meta_0 = ismrmrd.Meta.deserialize(fat_ordered[0].attribute_string)
            water_meta_0 = ismrmrd.Meta.deserialize(water_ordered[0].attribute_string)
            fat_tokens = _non_dixon_image_type_tokens(fat_meta_0)
            water_tokens = _non_dixon_image_type_tokens(water_meta_0)
            if fat_tokens and water_tokens and fat_tokens != water_tokens:
                diagnostics["fat_water_filter_mismatch"] = {
                    "fat_tokens": sorted(fat_tokens),
                    "water_tokens": sorted(water_tokens),
                }
                logging.warning(
                    "Paired Dixon Fat and Water companions have differing ImageType filter tokens: "
                    "fat=%s water=%s",
                    sorted(fat_tokens),
                    sorted(water_tokens),
                )
        except Exception:
            pass
        return {
            "requested": requested,
            "method": "dixon",
            "components": None,
            "fat_images": fat_ordered,
            "water_images": water_ordered,
            "fallback_reason": "",
            "diagnostics": diagnostics,
        }

    # Pick the most informative failure reason.
    reasons = [reason for reason in (fat_reason, water_reason) if reason]
    priority = (
        "invalid_companion_intensity",
        "ambiguous_companion",
        "geometry_mismatch",
        "no_fat_companion",
        "no_water_companion",
    )
    if set(reasons) == {"no_fat_companion", "no_water_companion"}:
        fallback_reason = "no_companions"
    else:
        fallback_reason = next((r for r in priority if r in reasons), reasons[0] if reasons else "no_companions")

    return {
        "requested": requested,
        "method": "average" if requested == "auto" else None,
        "components": None,
        "fat_images": None,
        "water_images": None,
        "fallback_reason": fallback_reason,
        "diagnostics": diagnostics,
    }


def _canonical_dixon_image_type(value):
    for text in reversed(_meta_text_values(value)):
        normalized = re.sub(r"[\s-]+", "_", text.strip().upper())
        normalized = re.sub(r"_+", "_", normalized).strip("_")
        canonical = dixonImageTypeAliases.get(normalized)
        if canonical:
            return canonical
    return ""


def _resolve_dixon_image_type(meta_obj):
    minihead_text = _decode_ice_minihead(meta_obj)
    dicom_values = _extract_dicom_image_type_values(meta_obj)
    # Inspect all DICOM ImageType components from value 4 onward as well as
    # every token in a multi-value ImageTypeValue4 list (e.g. ["NORM",
    # "OPP_PHASE", "DIS3D"]).
    candidates = [
        dicom_values[3:],
        meta_obj.get("ImageTypeValue4"),
        _extract_minihead_array_tokens(minihead_text, "ImageTypeValue4"),
    ]
    for candidate in candidates:
        canonical = _canonical_dixon_image_type(candidate)
        if canonical:
            return canonical
    return ""


def _resolve_compose_segmentation_mode(config):
    """Resolve the composing mode: 'off' or 'native'.

    Driven by the ``composesegmentation`` GUI checkbox. A truthy value enables
    the native Fat-Fraction carrier path. The legacy
    ``composesegmentationnativeff`` boolean is still accepted.
    """
    parameters = _config_parameters(config)
    raw_mode = parameters.get(composeSegmentationParameterId)

    if isinstance(raw_mode, str):
        normalized = re.sub(r"[\s-]+", "_", raw_mode.strip().upper())
        normalized = re.sub(r"_+", "_", normalized).strip("_")
        mode = composeSegmentationModeAliases.get(normalized)
        if mode is not None:
            return mode
        logging.warning(
            "Unknown composesegmentation mode %r; treating as off",
            raw_mode,
        )

    # Legacy / programmatic boolean fallbacks.
    if _get_config_bool(config, composeSegmentationNativeFfParameterId, False):
        return "native"
    if _as_config_bool(raw_mode):
        return "native"
    return "off"


def _project_position_along_axis(image_header, slice_axis):
    return float(
        np.dot(
            _header_vector(image_header, "position"),
            np.asarray(slice_axis, dtype=float),
        )
    )


def _match_ff_carriers_to_segmentation(seg_projected_positions, carriers, slice_axis):
    """Pair each segmentation output slice with a unique Fat-Fraction carrier.

    Matching is by nearest projected position along the slice axis (Water and
    Fat-Fraction are co-registered, so positions coincide). Returns a list the
    same length as seg_projected_positions; entries are carrier images or None
    when no unused carrier remains.
    """
    carrier_positions = [
        (_project_position_along_axis(carrier.getHead(), slice_axis), index)
        for index, carrier in enumerate(carriers)
    ]
    used = set()
    matched = []
    for position in seg_projected_positions:
        best_index = None
        best_distance = None
        for carrier_position, index in carrier_positions:
            if index in used:
                continue
            distance = abs(carrier_position - position)
            if best_distance is None or distance < best_distance:
                best_distance = distance
                best_index = index
        if best_index is None:
            matched.append(None)
        else:
            used.add(best_index)
            matched.append(carriers[best_index])
    return matched


def _is_native_ff_compose_image(image):
    try:
        meta_obj = ismrmrd.Meta.deserialize(image.attribute_string)
    except Exception:
        return False
    return _get_first_meta_int(meta_obj, [composeNativeFfMarkerMetaKey]) == 1


def _normalize_dixon_token_text(value):
    normalized = re.sub(r"[\s-]+", "_", _first_non_empty_text(value).strip().upper())
    return re.sub(r"_+", "_", normalized).strip("_")


def _is_compose_fat_fraction_image(image, meta_obj=None):
    """True when an input image carries the scanner's Fat-Fraction Dixon identity.

    Fat-Fraction is never a segmentation input, so it is intentionally absent
    from dixonImageTypeAliases. It is matched here directly off the ImageType
    value4+ tokens (Meta or DicomImageType) and the IceMiniHead ImageTypeValue4
    array so it can be suppressed from the original passthrough stream when the
    segmentation hijacks the FAT_FRACTION compose channel.
    """
    if meta_obj is None:
        try:
            meta_obj = ismrmrd.Meta.deserialize(image.attribute_string)
        except Exception:
            return False
    minihead_text = _decode_ice_minihead(meta_obj)
    # Use meta_obj.get (not _get_meta_text) so every token of a multi-value
    # ImageTypeValue4 list (e.g. ["NORM", "FAT_FRAC", "DIS3D"]) is inspected,
    # not just the first one.
    candidate_tokens = [
        _extract_dicom_image_type_values(meta_obj)[3:],
        meta_obj.get("ImageTypeValue4"),
    ]
    candidate_tokens.extend(_extract_minihead_array_tokens(minihead_text, "ImageTypeValue4"))
    for candidate in candidate_tokens:
        for text in _meta_text_values(candidate):
            if _normalize_dixon_token_text(text) in composeFatFractionTokenAliases:
                return True
    return False


def _is_dixon_derived_non_anatomical_image(meta_obj):
    minihead_text = _decode_ice_minihead(meta_obj)
    candidate_tokens = [
        _extract_dicom_image_type_values(meta_obj)[2:],
        meta_obj.get("ImageTypeValue4"),
    ]
    candidate_tokens.extend(_extract_minihead_array_tokens(minihead_text, "ImageTypeValue4"))
    for candidate in candidate_tokens:
        for text in _meta_text_values(candidate):
            if _normalize_dixon_token_text(text) in dixonDerivedNonAnatomicalTokenAliases:
                return True
    return False


def _is_dixon_scan(image_type_value3, dixon_image_type, is_dixon_derived_map=False):
    return (
        _first_non_empty_text(image_type_value3).upper() == "DIXON"
        or _canonical_dixon_image_type(dixon_image_type) != ""
        or bool(is_dixon_derived_map)
    )


def _is_magnitude_image(image):
    return int(getattr(image, "image_type", 0)) in (
        ismrmrd.IMTYPE_MAGNITUDE,
        0,
    )


def _resolve_segmentation_input_decision(image, meta_obj, selected_dixon_image_types):
    dicom_image_type = _extract_dicom_image_type_values(meta_obj)
    image_type_value3 = _get_dicom_image_type_value(meta_obj, 2)
    image_type_value4 = _first_non_empty_text(
        _get_dicom_image_type_value(meta_obj, 3),
        _get_meta_text(meta_obj, "ImageTypeValue4"),
    )
    dixon_image_type = _resolve_dixon_image_type(meta_obj)
    is_dixon_derived_map = _is_dixon_derived_non_anatomical_image(meta_obj)
    is_magnitude = _is_magnitude_image(image)
    is_dixon = _is_dixon_scan(
        image_type_value3,
        dixon_image_type,
        is_dixon_derived_map=is_dixon_derived_map,
    )
    is_selected_dixon = dixon_image_type in set(selected_dixon_image_types or [])
    should_process = is_magnitude and (is_selected_dixon if is_dixon else True)

    return {
        "dicom_image_type": dicom_image_type,
        "image_type_value3": image_type_value3,
        "image_type_value4": image_type_value4,
        "dixon_image_type": dixon_image_type,
        "is_magnitude": is_magnitude,
        "is_dixon": is_dixon,
        "is_selected_dixon": is_selected_dixon,
        "should_process": should_process,
    }


def _strip_dixon_series_suffix(series_name):
    series_name = _first_non_empty_text(series_name)
    if not series_name:
        return ""

    # Siemens DIXON child reconstructions can carry suffixes like _W_1 or
    # _F_1, and scanner product names may also end directly in _W, _opp, etc.
    # Keep derived images in the parent DIXON group by removing only that final
    # image-type token while preserving a trailing series number when present.
    return re.sub(
        r"_(?:W|WATER|F|FAT|IN|IN_PHASE|OPP|OPP_PHASE|OUT|OUT_PHASE)(_\d+)?$",
        lambda match: match.group(1) or "",
        series_name,
        flags=re.IGNORECASE,
    )


def _resolve_source_series_identity(meta_obj, minihead_text):
    raw_series_description = _get_meta_text(meta_obj, "SeriesDescription")
    series_description = _strip_dixon_series_suffix(raw_series_description)

    raw_parent_sequence = _first_non_empty_text(
        _get_meta_text(meta_obj, "SequenceDescription"),
        _extract_minihead_string_value(minihead_text, "SequenceDescription"),
    )
    parent_sequence = _strip_dixon_series_suffix(raw_parent_sequence)

    raw_parent_grouping = _first_non_empty_text(
        _get_meta_text(meta_obj, "SeriesNumberRangeNameUID"),
        _extract_minihead_string_value(minihead_text, "SeriesNumberRangeNameUID"),
        parent_sequence,
    )
    parent_grouping = _strip_dixon_series_suffix(raw_parent_grouping)

    if not parent_sequence:
        parent_sequence = series_description
    if not parent_grouping:
        parent_grouping = parent_sequence

    return {
        "raw_series_description": raw_series_description,
        "series_description": series_description,
        "raw_parent_sequence": raw_parent_sequence,
        "parent_sequence": parent_sequence,
        "raw_parent_grouping": raw_parent_grouping,
        "parent_grouping": parent_grouping,
        "series_instance_uid": _first_non_empty_text(
            _get_meta_text(meta_obj, "SeriesInstanceUID"),
            _extract_minihead_string_value(minihead_text, "SeriesInstanceUID"),
        ),
    }


def _build_derived_series_instance_uid(
    source_series_instance_uid,
    derived_kind,
    derived_series_index,
    series_grouping,
    series_description,
):
    stable_source_uid = _first_non_empty_text(source_series_instance_uid)
    if stable_source_uid:
        seed_text = json.dumps(
            {
                "source_series_instance_uid": stable_source_uid,
                "derived_kind": _first_non_empty_text(derived_kind),
                "derived_series_index": int(derived_series_index) if derived_series_index is not None else None,
                "series_grouping": _first_non_empty_text(series_grouping),
                "series_description": _first_non_empty_text(series_description),
            },
            sort_keys=True,
        )
        derived_uuid = uuid.uuid5(uuid.NAMESPACE_OID, seed_text)
    else:
        derived_uuid = uuid.uuid4()

    return f"2.25.{derived_uuid.int}"


def _build_derived_series_identity(
    source_identity,
    *,
    series_description,
    sequence_description=None,
    sequence_description_additional=None,
    grouping_suffix=None,
    series_grouping=None,
    derived_series_index=None,
    derived_kind="derived",
):
    series_description = _first_non_empty_text(series_description)
    sequence_description = _first_non_empty_text(sequence_description, series_description)
    sequence_description_additional = _first_non_empty_text(
        sequence_description_additional,
        "openrecon",
    )
    grouping_token = _first_non_empty_text(grouping_suffix, series_description, sequence_description)

    if not series_grouping:
        if source_identity.get("parent_grouping") and grouping_token:
            series_grouping = f"{source_identity['parent_grouping']}_{grouping_token}"
        else:
            series_grouping = grouping_token or source_identity.get("parent_grouping", "")

    return {
        "series_description": series_description,
        "sequence_description": sequence_description,
        "sequence_description_additional": sequence_description_additional,
        "grouping": series_grouping,
        "series_instance_uid": _build_derived_series_instance_uid(
            source_series_instance_uid=source_identity.get("series_instance_uid"),
            derived_kind=derived_kind,
            derived_series_index=derived_series_index,
            series_grouping=series_grouping,
            series_description=series_description,
        ),
    }


def _build_derived_sop_instance_uid(
    source_meta,
    series_identity,
    derived_series_index,
    output_index,
    derived_kind,
):
    source_minihead = _decode_ice_minihead(source_meta)
    source_sop_instance_uid = _first_non_empty_text(
        _get_meta_text(source_meta, "SOPInstanceUID"),
        _extract_minihead_string_value(source_minihead, "SOPInstanceUID"),
    )
    seed_text = json.dumps(
        {
            "series_instance_uid": _first_non_empty_text(
                series_identity.get("series_instance_uid")
            ),
            "source_sop_instance_uid": source_sop_instance_uid,
            "derived_kind": _first_non_empty_text(derived_kind),
            "derived_series_index": int(derived_series_index) if derived_series_index is not None else None,
            "output_index": int(output_index),
        },
        sort_keys=True,
    )
    return f"2.25.{uuid.uuid5(uuid.NAMESPACE_OID, seed_text).int}"


def _strip_source_parent_refs(meta_obj):
    for key in list(meta_obj.keys()):
        if key in sourceParentReferenceMetaKeys:
            del meta_obj[key]
            continue
        if any(key.startswith(prefix) for prefix in sourceParentReferenceMetaPrefixes):
            del meta_obj[key]


def _set_meta_scalar(meta_obj, key, value):
    meta_obj[key] = str(int(value))


def _strip_scanner_write_unsafe_meta(meta_obj):
    for key in scannerWriteUnsafeMetaKeys:
        if key in meta_obj:
            del meta_obj[key]


def _output_position_storage_fields(output_index):
    return {
        "Actual3DImagePartNumber": scannerPartitionIndex,
        "AnatomicalPartitionNo": scannerPartitionIndex,
        "AnatomicalSliceNo": output_index,
        "ChronSliceNo": output_index,
        "NumberInSeries": output_index + 1,
        "ProtocolSliceNumber": output_index,
        "SliceNo": output_index,
        "IsmrmrdSliceNo": output_index,
    }


def _set_output_storage_meta(meta_obj, output_index, storage_fields=None):
    fields = storage_fields if storage_fields is not None else _output_position_storage_fields(output_index)
    for key, value in fields.items():
        if value is not None:
            _set_meta_scalar(meta_obj, key, value)


def _minihead_line_brace_delta(line, in_quote=False):
    delta = 0
    index = 0
    length = len(line)
    while index < length:
        char = line[index]
        if char == '"':
            if in_quote and index + 1 < length and line[index + 1] == '"':
                index += 2
                continue
            in_quote = not in_quote
        elif not in_quote:
            if char == "{":
                delta += 1
            elif char == "}":
                delta -= 1
        index += 1
    return delta, in_quote


def _minihead_param_map_line_span(minihead_text, map_name):
    lines = minihead_text.splitlines(keepends=True)
    map_pattern = re.compile(rf'<ParamMap\."{re.escape(map_name)}">')

    for map_index, line in enumerate(lines):
        match = map_pattern.search(line)
        if not match:
            continue

        open_index = None
        depth = 0
        in_quote = False
        after_header = line[match.end():]
        line_delta, in_quote = _minihead_line_brace_delta(after_header, in_quote=False)
        if line_delta > 0:
            open_index = map_index
            depth = line_delta
        elif "{" in after_header:
            # Map opened and closed on the same line; not a multi-line insertion span.
            continue
        else:
            for candidate_index in range(map_index + 1, len(lines)):
                stripped = lines[candidate_index].strip()
                if stripped.startswith('<ParamMap."'):
                    break
                if not stripped.startswith("{"):
                    if stripped:
                        break
                    continue
                cand_delta, cand_in_quote = _minihead_line_brace_delta(
                    lines[candidate_index],
                    in_quote=False,
                )
                if cand_delta > 0:
                    open_index = candidate_index
                    depth = cand_delta
                    in_quote = cand_in_quote
                    break
        if open_index is None:
            continue

        for close_index in range(open_index + 1, len(lines)):
            line_delta, in_quote = _minihead_line_brace_delta(
                lines[close_index],
                in_quote=in_quote,
            )
            depth += line_delta
            if depth <= 0:
                return lines, map_index, open_index, close_index

    return lines, None, None, None


def _minihead_param_map_text(minihead_text, map_name):
    lines, map_index, _open_index, close_index = _minihead_param_map_line_span(
        minihead_text,
        map_name,
    )
    if map_index is None:
        return ""
    return "".join(lines[map_index : close_index + 1])


def _minihead_param_map_has_long_param(minihead_text, map_name, name):
    map_text = _minihead_param_map_text(minihead_text, map_name)
    if not map_text:
        return False
    return bool(re.search(rf'<ParamLong\."{re.escape(name)}">', map_text))


def _insert_minihead_block_in_map(minihead_text, map_name, block_lines_builder):
    lines, _map_index, open_index, close_index = _minihead_param_map_line_span(
        minihead_text,
        map_name,
    )
    if close_index is None:
        return None

    indent = ""
    for line in lines[open_index + 1 : close_index]:
        match = re.match(r'(\s*)<Param(?:Long|String|Array)\.', line)
        if match:
            indent = match.group(1)
            break
    if not indent:
        indent_match = re.match(r"(\s*)", lines[open_index])
        indent = (indent_match.group(1) if indent_match else "") + "  "

    line_ending = "\r\n" if "\r\n" in minihead_text else "\n"
    inserted = block_lines_builder(indent, line_ending)
    lines.insert(close_index, inserted)
    return "".join(lines)


def _insert_minihead_string_param_in_map(minihead_text, map_name, name, literal_value):
    updated = _insert_minihead_block_in_map(
        minihead_text,
        map_name,
        lambda indent, le: f'{indent}<ParamString."{name}">\t{{ "{literal_value}" }}{le}',
    )
    if updated is not None:
        return updated, True
    if map_name != "DICOM":
        updated = _insert_minihead_block_in_map(
            minihead_text,
            "DICOM",
            lambda indent, le: f'{indent}<ParamString."{name}">\t{{ "{literal_value}" }}{le}',
        )
        if updated is not None:
            return updated, True
    appended_param = f'\n<ParamString."{name}">\t{{ "{literal_value}" }}\n'
    return minihead_text.rstrip() + appended_param, True


def _insert_minihead_long_param_in_map(minihead_text, map_name, name, value):
    updated = _insert_minihead_block_in_map(
        minihead_text,
        map_name,
        lambda indent, le: f'{indent}<ParamLong."{name}">{{ {int(value)} }}{le}',
    )
    if updated is not None:
        return updated, True
    if map_name != "DICOM":
        updated = _insert_minihead_block_in_map(
            minihead_text,
            "DICOM",
            lambda indent, le: f'{indent}<ParamLong."{name}">{{ {int(value)} }}{le}',
        )
        if updated is not None:
            return updated, True
    appended_param = f'\n<ParamLong."{name}">\t{{ {int(value)} }}\n'
    return minihead_text.rstrip() + appended_param, True


def _replace_existing_minihead_long_param(minihead_text, name, value):
    if not minihead_text or value is None:
        return minihead_text, False, False

    value = int(value)
    pattern = re.compile(
        rf'(<ParamLong\."{re.escape(name)}">\s*\{{\s*)(-?\d*)?(\s*\}})'
    )
    matches = list(pattern.finditer(minihead_text))
    if not matches:
        return minihead_text, False, False
    if all((match.group(2) or "").strip() == str(value) for match in matches):
        return minihead_text, False, True
    return (
        pattern.sub(
            lambda match: f"{match.group(1)}{value}{match.group(3)}",
            minihead_text,
        ),
        True,
        True,
    )


def _replace_or_insert_minihead_long_param(minihead_text, name, value, map_name=None):
    if not minihead_text or value is None:
        return minihead_text, False

    value = int(value)
    current_text, changed, found = _replace_existing_minihead_long_param(
        minihead_text,
        name,
        value,
    )
    if not map_name:
        if found:
            return current_text, changed
        return _insert_minihead_long_param_in_map(current_text, "DICOM", name, value)

    if _minihead_param_map_has_long_param(current_text, map_name, name):
        return current_text, changed
    if not _minihead_param_map_text(current_text, map_name) and found:
        return current_text, changed

    current_text, did_change = _insert_minihead_long_param_in_map(
        current_text,
        map_name,
        name,
        value,
    )
    return current_text, changed or did_change


def _patch_minihead_storage_fields(minihead_text, storage_fields, preserve_existing=False):
    current_text = minihead_text
    changed = False
    for minihead_name, map_name, source_field in miniheadStorageFieldSpecs:
        value = storage_fields.get(source_field)
        if value is None:
            continue
        if preserve_existing and source_field not in singlePartitionScannerFields:
            current_text, did_change = _ensure_minihead_long_param(
                current_text,
                minihead_name,
                value,
                minimum=1 if source_field == "NumberInSeries" else None,
                map_name=map_name,
            )
        else:
            current_text, did_change = _replace_or_insert_minihead_long_param(
                current_text,
                minihead_name,
                value,
                map_name=map_name,
            )
        changed = changed or did_change
    return current_text, changed


def _patch_output_minihead_storage(minihead_text, output_index, storage_fields=None):
    fields = storage_fields if storage_fields is not None else _output_position_storage_fields(output_index)
    return _patch_minihead_storage_fields(minihead_text, fields, preserve_existing=False)


def _format_exam_data_role_sequential_number(value):
    return (
        '<DataRole Version="DR2.0">\n'
        ' <Categories>\n'
        '  <Category Name="SequentialNumber">\n'
        f"   <CategoryEntry>{int(value)}</CategoryEntry>\n"
        "  </Category>\n"
        " </Categories>\n"
        "</DataRole>"
    )


def _remove_minihead_exam_data_role(minihead_text):
    pattern = re.compile(
        r'^\s*<ParamString\."ExamDataRole">\s*\{\s*".*?</DataRole>"\s*\}\s*\n?',
        flags=re.DOTALL | re.MULTILINE,
    )
    updated_text, count = pattern.subn("", minihead_text)
    return updated_text, bool(count)


def _segment_postprocessing_child_role(series_index):
    return int(series_index)


def _clone_mrd_image(image):
    output_image = ismrmrd.Image.from_array(
        np.array(image.data, copy=True),
        transpose=False,
    )
    output_image.setHead(copy.deepcopy(image.getHead()))
    output_image.attribute_string = image.attribute_string
    return output_image


def _build_passthrough_output_identity(
    source_meta,
    role,
    output_series_index,
    seen_groupings=None,
):
    role = _first_non_empty_text(role).upper() or "PASSTHROUGH"
    source_minihead = _decode_ice_minihead(source_meta)
    source_identity = _resolve_source_series_identity(source_meta, source_minihead)
    source_series = _first_non_empty_text(
        source_identity["series_description"],
        source_identity["parent_sequence"],
        role.lower(),
    )
    source_grouping = _first_non_empty_text(
        source_identity["parent_grouping"],
        source_series,
    )
    source_type_token = _first_non_empty_text(
        _get_meta_text(source_meta, "ImageTypeValue4"),
        _get_dicom_image_type_value(source_meta, 3),
        _extract_minihead_array_tokens(source_minihead, "ImageTypeValue4"),
    )
    contrast_label = _format_dixon_image_label(
        _resolve_source_dixon_image_type_token(source_meta, source_minihead)
        or source_type_token
    )
    suffix = role.lower()
    series_description = f"{source_series}_{suffix}" if source_series else suffix
    base_grouping = f"{source_grouping}_{suffix}" if source_grouping else series_description
    # Use a station-stable contrast suffix when available so multi-station
    # Dixon originals keep consistent SeriesNumberRangeNameUID across stations,
    # and append output_series_index only when needed to break collisions.
    if contrast_label:
        grouping = f"{base_grouping}_{contrast_label}"
    else:
        grouping = base_grouping
    if seen_groupings is not None and grouping in seen_groupings:
        grouping = f"{grouping}_{int(output_series_index)}"
    if seen_groupings is not None:
        seen_groupings.add(grouping)
    return {
        "series_description": series_description,
        "sequence_description": series_description,
        "grouping": grouping,
        "series_instance_uid": _build_derived_series_instance_uid(
            source_series_instance_uid=source_identity["series_instance_uid"],
            derived_kind=role,
            derived_series_index=output_series_index,
            series_grouping=grouping,
            series_description=series_description,
        ),
        "source_type_token": source_type_token,
        "type_token": role,
        "display_token": role,
        "image_comment": suffix,
    }


def _passthrough_source_group_key(image):
    try:
        source_meta = ismrmrd.Meta.deserialize(image.attribute_string)
    except Exception:
        source_meta = ismrmrd.Meta()
    source_minihead = _decode_ice_minihead(source_meta)
    source_identity = _resolve_source_series_identity(source_meta, source_minihead)
    image_type = _first_non_empty_text(
        _get_meta_text(source_meta, "ImageType"),
        _get_meta_text(source_meta, "DicomImageType"),
        _extract_minihead_string_value(source_minihead, "ImageType"),
        _get_meta_text(source_meta, "ImageTypeValue4"),
        _extract_minihead_array_tokens(source_minihead, "ImageTypeValue4"),
    )
    return (
        source_identity["series_instance_uid"],
        source_identity["parent_grouping"],
        source_identity["series_description"],
        source_identity["parent_sequence"],
        image_type,
        _build_image_volume_key(image),
        tuple(int(value) for value in np.asarray(image.data).shape),
    )


def _passthrough_source_groups(images):
    groups = []
    group_index_by_key = {}
    for image in _as_image_list(images):
        key = _passthrough_source_group_key(image)
        group_index = group_index_by_key.get(key)
        if group_index is None:
            group_index = len(groups)
            group_index_by_key[key] = group_index
            groups.append([])
        groups[group_index].append(image)
    return groups


def _restamp_passthrough_groups(images, role, derived_series_allocator):
    restamped_images = []
    seen_groupings = set()
    for group_index, group_images in enumerate(_passthrough_source_groups(images)):
        output_series_index = derived_series_allocator.allocate(role)
        logging.info(
            "Restamping %d %s image(s) in source group %d as source-native passthrough image_series_index=%d",
            len(group_images),
            role.lower(),
            group_index,
            output_series_index,
        )
        restamped_images.extend(
            _restamp_passthrough_images(
                group_images,
                role,
                output_series_index,
                seen_groupings=seen_groupings,
            )
        )
    return restamped_images


def _source_storage_int(source_meta, minihead_text, key):
    meta_value = _get_first_meta_int(source_meta, [key])
    if meta_value is not None:
        return meta_value
    return _extract_minihead_long_value(minihead_text, key)


def _source_partition_count_hint(images):
    image_list = _as_image_list(images)
    explicit_hint = None
    observed_partitions = set()
    for image in image_list:
        try:
            source_meta = ismrmrd.Meta.deserialize(image.attribute_string)
        except Exception:
            source_meta = ismrmrd.Meta()
        minihead_text = _decode_ice_minihead(source_meta)
        if explicit_hint is None:
            for key in partitionCountMetaKeys:
                value = _source_storage_int(source_meta, minihead_text, key)
                if value is not None and value > 0:
                    explicit_hint = value
                    break
        for part_key in (
            "Actual3DImagePartNumber",
            "Actual3DImaPartNumber",
            "AnatomicalPartitionNo",
        ):
            part_value = _source_storage_int(source_meta, minihead_text, part_key)
            if part_value is not None and part_value >= 0:
                observed_partitions.add(part_value)
                break

    inferred_hint = (
        max(observed_partitions) + 1
        if len(image_list) > 1 and len(observed_partitions) > 1
        else None
    )
    if explicit_hint is not None and inferred_hint is not None:
        return max(explicit_hint, inferred_hint)
    if explicit_hint is not None:
        return explicit_hint
    return inferred_hint


def _source_partition_storage_index(
    source_image,
    fallback_slice_index,
    partition_count=None,
    source_meta=None,
    minihead_text=None,
):
    if partition_count is None:
        partition_count = _source_partition_count_hint([source_image])
    if partition_count is None or partition_count <= 1:
        return scannerPartitionIndex

    if source_meta is None:
        try:
            source_meta = ismrmrd.Meta.deserialize(source_image.attribute_string)
        except Exception:
            source_meta = ismrmrd.Meta()
    if minihead_text is None:
        minihead_text = _decode_ice_minihead(source_meta)

    for key in (
        "Actual3DImagePartNumber",
        "Actual3DImaPartNumber",
        "AnatomicalPartitionNo",
    ):
        value = _source_storage_int(source_meta, minihead_text, key)
        if value is not None and 0 <= value < partition_count:
            return value

    slice_index = int(fallback_slice_index)
    if 0 <= slice_index < partition_count:
        return slice_index
    return scannerPartitionIndex


def _original_storage_fields(source_image, output_index, stream_image=None, partition_count=None):
    header = source_image.getHead()
    stream_header = (stream_image or source_image).getHead()
    header_slice = int(getattr(header, "slice", 0))
    slice_index = header_slice if header_slice >= 0 else output_index
    header_image_index = int(getattr(stream_header, "image_index", 0))
    if header_image_index < 1:
        header_image_index = output_index + 1

    try:
        source_meta = ismrmrd.Meta.deserialize(source_image.attribute_string)
    except Exception:
        source_meta = ismrmrd.Meta()
    minihead_text = _decode_ice_minihead(source_meta)
    partition_index = _source_partition_storage_index(
        source_image,
        slice_index,
        partition_count=partition_count,
        source_meta=source_meta,
        minihead_text=minihead_text,
    )
    fallbacks = {
        "Actual3DImagePartNumber": partition_index,
        "AnatomicalPartitionNo": partition_index,
        "AnatomicalSliceNo": slice_index,
        "ChronSliceNo": slice_index if not (partition_count and partition_count > 1) else max(header_image_index - 1, 0),
        "NumberInSeries": header_image_index,
        "ProtocolSliceNumber": slice_index,
        "SliceNo": slice_index,
        "IsmrmrdSliceNo": slice_index,
    }

    storage_fields = {}
    for key, fallback in fallbacks.items():
        if key in singlePartitionScannerFields:
            storage_fields[key] = partition_index
            continue
        value = _get_first_meta_int(source_meta, [key])
        if key == "NumberInSeries" and value is not None and value < 1:
            value = None
        if value is None and key != "IsmrmrdSliceNo":
            value = _extract_minihead_long_value(minihead_text, key)
        if key == "NumberInSeries" and value is not None and value < 1:
            value = None
        storage_fields[key] = value if value is not None else fallback
    return storage_fields


def _ensure_original_storage_meta(meta_obj, source_image, output_index, storage_fields=None):
    if storage_fields is None:
        storage_fields = _original_storage_fields(source_image, output_index)
    for key, value in storage_fields.items():
        if key in singlePartitionScannerFields:
            _set_meta_scalar(meta_obj, key, value)
            continue
        current_value = _get_first_meta_int(meta_obj, [key])
        if current_value is not None and not (
            key == "NumberInSeries" and current_value < 1
        ):
            continue
        _set_meta_scalar(meta_obj, key, value)


def _ensure_minihead_long_param(minihead_text, name, value, minimum=None, map_name=None):
    current_value = _extract_minihead_long_value(minihead_text, name)
    if current_value is not None and (minimum is None or current_value >= minimum):
        if not map_name or not _minihead_param_map_text(minihead_text, map_name) or _minihead_param_map_has_long_param(
            minihead_text,
            map_name,
            name,
        ):
            return minihead_text, False
    return _replace_or_insert_minihead_long_param(minihead_text, name, value, map_name=map_name)


def _normalize_original_meta_image_type_value3(meta_obj, minihead_text):
    if (
        "ImageTypeValue3" in meta_obj
        or _extract_minihead_string_value(minihead_text, "ImageTypeValue3")
        or _extract_minihead_array_tokens(minihead_text, "ImageTypeValue3")
    ):
        meta_obj["ImageTypeValue3"] = originalImageTypeValue3


def _normalize_original_minihead_image_type_value3(minihead_text):
    current_text = minihead_text
    changed = False
    if re.search(r'<ParamString\."ImageTypeValue3">', current_text):
        current_text, did_change = _replace_or_append_minihead_string_param(
            current_text,
            "ImageTypeValue3",
            originalImageTypeValue3,
        )
        changed = changed or did_change

    image_type_value3_tokens = _extract_minihead_array_tokens(current_text, "ImageTypeValue3")
    if image_type_value3_tokens:
        current_text, did_change = _replace_or_append_minihead_array_token(
            current_text,
            "ImageTypeValue3",
            image_type_value3_tokens[0],
            originalImageTypeValue3,
        )
        changed = changed or did_change
    return current_text, changed


def _remove_minihead_string_param(minihead_text, name):
    pattern = re.compile(
        rf'^\s*<ParamString\."{re.escape(name)}">\s*\{{\s*(?:"[^"]*")?\s*\}}\s*\n?',
        flags=re.MULTILINE,
    )
    updated_text, count = pattern.subn("", minihead_text)
    return updated_text, bool(count)


def _remove_minihead_array_param(minihead_text, name):
    lines = minihead_text.splitlines(keepends=True)
    header_pattern = re.compile(rf'^\s*<ParamArray\."{re.escape(name)}">')
    kept_lines = []
    changed = False
    index = 0
    while index < len(lines):
        line = lines[index]
        match = header_pattern.search(line)
        if not match:
            kept_lines.append(line)
            index += 1
            continue

        changed = True
        after_header = line[match.end():]
        delta, in_quote = _minihead_line_brace_delta(after_header, in_quote=False)
        if delta == 0 and "{" in after_header:
            index += 1
            continue

        depth = delta
        index += 1
        while index < len(lines) and depth == 0:
            next_delta, in_quote = _minihead_line_brace_delta(lines[index], in_quote=in_quote)
            depth += next_delta
            index += 1
            if depth == 0 and "{" in lines[index - 1]:
                break
        while index < len(lines) and depth > 0:
            next_delta, in_quote = _minihead_line_brace_delta(lines[index], in_quote=in_quote)
            depth += next_delta
            index += 1

    if not changed:
        return minihead_text, False
    return "".join(kept_lines), True


def _strip_scanner_write_unsafe_minihead(minihead_text):
    current_text = minihead_text
    changed = False
    for key in scannerWriteUnsafeMetaKeys:
        current_text, did_change = _remove_minihead_string_param(current_text, key)
        changed = changed or did_change
        current_text, did_change = _remove_minihead_array_param(current_text, key)
        changed = changed or did_change
    return current_text, changed


def _strip_derived_lut_minihead(minihead_text):
    current_text, changed = _remove_minihead_string_param(minihead_text, "LUTFileName")
    current_text, did_change = _remove_minihead_array_param(current_text, "LUTFileName")
    return current_text, changed or did_change


def _patch_original_ice_minihead(
    minihead_text,
    series_grouping,
    series_instance_uid,
    sop_instance_uid,
    storage_fields,
):
    current_text = minihead_text
    changed = False
    current_text, did_change = _normalize_original_minihead_image_type_value3(
        current_text
    )
    changed = changed or did_change

    for param_name, param_value in (
        ("SeriesNumberRangeNameUID", series_grouping),
        ("SeriesInstanceUID", series_instance_uid),
        ("SOPInstanceUID", sop_instance_uid),
    ):
        current_text, did_change = _replace_or_append_minihead_string_param(
            current_text,
            param_name,
            param_value,
        )
        changed = changed or did_change

    current_text, did_change = _patch_minihead_storage_fields(
        current_text,
        storage_fields,
        preserve_existing=True,
    )
    changed = changed or did_change

    return current_text, changed


def _normalise_identity_tokens(value):
    if value is None:
        return []
    if isinstance(value, str):
        values = [value]
    elif isinstance(value, (list, tuple)):
        values = value
    else:
        values = [value]
    tokens = []
    for item in values:
        token = _sanitize_minihead_param_value(item)
        if token:
            tokens.append(token)
    return tokens


def _replace_or_append_minihead_array_tokens(minihead_text, name, target_tokens):
    target_tokens = _normalise_identity_tokens(target_tokens)
    if not minihead_text or not target_tokens:
        return minihead_text, False

    line_ending = "\r\n" if "\r\n" in minihead_text else "\n"
    block_pattern = re.compile(
        rf'(<ParamArray\."{re.escape(name)}">\s*\{{)(.*?)(^\s*\}})',
        flags=re.DOTALL | re.MULTILINE,
    )
    block_match = block_pattern.search(minihead_text)
    if not block_match:
        def _build_array(indent, le):
            token_lines = "".join(
                f'{indent}  {{ "{token}" }}{le}' for token in target_tokens
            )
            return (
                f'{indent}<ParamArray."{name}">{le}'
                f"{indent}{{{le}"
                f"{token_lines}"
                f"{indent}}}{le}"
            )

        updated = _insert_minihead_block_in_map(minihead_text, "DICOM", _build_array)
        if updated is not None:
            return updated, True
        token_lines = "".join(
            f'\t{{ "{token}" }}{line_ending}' for token in target_tokens
        )
        appended_param = (
            f'{line_ending}<ParamArray."{name}">{line_ending}'
            f"{{{line_ending}"
            f"{token_lines}"
            f"}}{line_ending}"
        )
        return minihead_text.rstrip() + appended_param, True

    block_text = block_match.group(0)
    tokens = _extract_minihead_array_tokens(block_text, name)
    if tokens == target_tokens:
        return minihead_text, False

    token_pattern = re.compile(r'\{\s*"[^"]*"\s*\}')
    token_matches = list(token_pattern.finditer(block_text))
    token_lines = "".join(
        f'{line_ending}\t{{ "{token}" }}' for token in target_tokens
    )
    if not token_matches:
        stripped_block = block_text.rstrip()
        close_index = stripped_block.rfind("}")
        if close_index >= 0:
            replacement_block = (
                stripped_block[:close_index]
                + token_lines
                + line_ending
                + stripped_block[close_index:]
            )
        else:
            replacement_block = stripped_block + token_lines
    else:
        first_token = token_matches[0]
        last_token = token_matches[-1]
        replacement_block = (
            block_text[:first_token.start()]
            + token_lines.lstrip(line_ending)
            + block_text[last_token.end():]
        )
    return (
        minihead_text[:block_match.start()]
        + replacement_block
        + minihead_text[block_match.end():],
        True,
    )


def _minihead_string_literal(value):
    return str(value).replace('"', '""')


def _replace_or_append_minihead_raw_string_param(minihead_text, name, value):
    if not minihead_text or not value:
        return minihead_text, False

    literal = _minihead_string_literal(value)
    pattern = re.compile(
        rf'(<ParamString\."{re.escape(name)}">\s*\{{\s*")(.*?)("\s*\}})',
        flags=re.DOTALL,
    )
    matches = list(pattern.finditer(minihead_text))
    if matches:
        if all(match.group(2).replace('""', '"') == value for match in matches):
            return minihead_text, False
        return (
            pattern.sub(
                lambda match: f"{match.group(1)}{literal}{match.group(3)}",
                minihead_text,
            ),
            True,
        )

    return _insert_minihead_string_param_in_map(minihead_text, "DICOM", name, literal)


def _patch_segment_postprocessing_ice_minihead(
    minihead_text,
    sequence_description,
    sequence_description_additional,
    series_description,
    series_grouping,
    series_instance_uid,
    sop_instance_uid,
    image_type,
    image_type_value4_tokens,
    exam_data_role,
    metrics_text,
    output_index,
    storage_fields=None,
):
    if not minihead_text:
        return minihead_text, False

    current_text, changed = _strip_scanner_write_unsafe_minihead(minihead_text)
    current_text, did_change = _strip_derived_lut_minihead(current_text)
    changed = changed or did_change

    for param_name, param_value in (
        ("SeriesDescription", series_description),
        ("SequenceDescription", sequence_description),
        ("ProtocolName", sequence_description),
        ("SequenceDescriptionAdditional", sequence_description_additional),
        ("SeriesNumberRangeNameUID", series_grouping),
        ("SeriesInstanceUID", series_instance_uid),
        ("SOPInstanceUID", sop_instance_uid),
        ("ImageType", image_type),
        ("ComplexImageComponent", "MAGNITUDE"),
    ):
        current_text, did_change = _replace_or_append_minihead_string_param(
            current_text,
            param_name,
            param_value,
        )
        changed = changed or did_change

    current_text, did_change = _replace_or_append_minihead_array_tokens(
        current_text,
        "ImageTypeValue4",
        image_type_value4_tokens,
    )
    changed = changed or did_change
    if exam_data_role:
        current_text, did_change = _replace_or_append_minihead_raw_string_param(
            current_text,
            "ExamDataRole",
            exam_data_role,
        )
    else:
        current_text, did_change = _remove_minihead_exam_data_role(current_text)
    changed = changed or did_change
    if metrics_text:
        current_text, did_change = _replace_or_append_minihead_string_param(
            current_text,
            "MuscleMapMetrics",
            metrics_text,
        )
        changed = changed or did_change
    current_text, did_change = _patch_output_minihead_storage(
        current_text,
        output_index,
        storage_fields=storage_fields,
    )
    changed = changed or did_change
    return current_text, changed


def _original_passthrough_meta(
    source_image,
    output_identity,
    output_series_index,
    output_index,
    storage_fields,
):
    source_meta = _copy_meta(ismrmrd.Meta.deserialize(source_image.attribute_string))
    _strip_source_parent_refs(source_meta)
    series_description = output_identity["series_description"]
    series_grouping = output_identity["grouping"]
    series_instance_uid = output_identity["series_instance_uid"]
    sop_instance_uid = _build_derived_sop_instance_uid(
        source_meta,
        output_identity,
        output_series_index,
        output_index,
        output_identity["type_token"],
    )

    for key in ("SeriesDescription", "SequenceDescription", "ProtocolName"):
        if not _get_meta_text(source_meta, key):
            source_meta[key] = series_description
    source_meta["SeriesNumberRangeNameUID"] = series_grouping
    source_meta["SeriesInstanceUID"] = series_instance_uid
    source_meta["SOPInstanceUID"] = sop_instance_uid
    source_meta["Keep_image_geometry"] = 1
    _ensure_original_storage_meta(
        source_meta,
        source_image,
        output_index,
        storage_fields,
    )

    minihead_text = _decode_ice_minihead(source_meta)
    _normalize_original_meta_image_type_value3(source_meta, minihead_text)
    if minihead_text:
        patched_minihead_text, minihead_changed = _patch_original_ice_minihead(
            minihead_text,
            series_grouping,
            series_instance_uid,
            sop_instance_uid,
            storage_fields,
        )
        if minihead_changed:
            source_meta["IceMiniHead"] = _encode_ice_minihead(patched_minihead_text)

    return source_meta


def _stamp_original_image(
    output_image,
    source_image,
    output_series_index,
    output_index,
    output_identity,
    partition_count=None,
):
    output_header = copy.deepcopy(output_image.getHead())
    output_header.image_series_index = output_series_index
    if int(getattr(output_header, "image_index", 0)) < 1:
        output_header.image_index = output_index + 1
    output_image.setHead(output_header)
    storage_fields = _original_storage_fields(
        source_image,
        output_index,
        stream_image=output_image,
        partition_count=partition_count,
    )
    output_image.image_series_index = output_series_index
    output_image.attribute_string = _original_passthrough_meta(
        source_image,
        output_identity,
        output_series_index,
        output_index,
        storage_fields,
    ).serialize()
    return output_image


def _stamp_output_header(
    output_image,
    output_header,
    output_series_index,
    output_index,
    slice_index=None,
):
    output_header.image_series_index = output_series_index
    output_header.image_index = output_index + 1
    output_header.slice = output_index if slice_index is None else int(slice_index)
    for field in sourceGroupHeaderFields:
        setattr(output_header, field, 0)
    if output_image.data_type in (ismrmrd.DATATYPE_CXFLOAT, ismrmrd.DATATYPE_CXDOUBLE):
        output_header.image_type = ismrmrd.IMTYPE_COMPLEX
    else:
        output_header.image_type = ismrmrd.IMTYPE_MAGNITUDE
    output_image.setHead(output_header)
    output_image.image_series_index = output_series_index


def _output_meta(
    source_meta,
    output_identity,
    output_series_index,
    output_index,
    type_token,
    history,
    *,
    data_role="Image",
    image_comment=None,
    extra_meta=None,
    source_type_token=None,
    metrics_text=None,
    patch_minihead=True,
    target_image_type_value3="M",
    source_geometry_segment=False,
    postprocessing_stamp=False,
    scanner_postprocessing=False,
    storage_fields=None,
):
    source_meta = _copy_meta(source_meta)
    source_minihead = _decode_ice_minihead(source_meta)
    source_type_token = _first_non_empty_text(
        source_type_token,
        output_identity.get("source_type_token"),
        _get_meta_text(source_meta, "ImageTypeValue4"),
        _get_dicom_image_type_value(source_meta, 3),
        _extract_minihead_array_tokens(source_minihead, "ImageTypeValue4"),
    )
    sop_instance_uid = _build_derived_sop_instance_uid(
        source_meta,
        output_identity,
        output_series_index,
        output_index,
        type_token,
    )

    meta_obj = _copy_meta(source_meta)
    _strip_source_parent_refs(meta_obj)
    # Never inherit or emit a scanner LUT palette on derived outputs: Siemens
    # DicomWriter exports LUTFileName as Enhanced MR with PALETTE COLOR and no
    # RGB LUT data plus a Presentation State, which View&Go cannot open.
    if "LUTFileName" in meta_obj:
        del meta_obj["LUTFileName"]
    sequence_description = output_identity["sequence_description"]
    series_description = output_identity["series_description"]
    series_instance_uid = output_identity["series_instance_uid"]
    series_grouping = output_identity["grouping"]
    sequence_description_additional = _first_non_empty_text(
        output_identity.get("sequence_description_additional"),
        "openrecon",
    )
    display_token = _first_non_empty_text(
        output_identity.get("display_token"),
        type_token,
    )
    image_comment = _first_non_empty_text(
        image_comment,
        output_identity.get("image_comment"),
        series_description,
    )
    image_type = f"DERIVED\\PRIMARY\\{target_image_type_value3}\\{type_token}"
    image_type_value4 = display_token
    child_role = None
    exam_data_role = None
    if source_geometry_segment:
        image_type = segmentSourceGeometryImageType
        image_type_value4 = segmentSourceGeometryImageTypeValue4
        data_role = "Segmentation"
        if scanner_postprocessing:
            child_role = _segment_postprocessing_child_role(output_series_index)
            exam_data_role = _format_exam_data_role_sequential_number(child_role)
    elif postprocessing_stamp:
        image_type = segmentPostProcessingImageType
        image_type_value4 = [segmentPostProcessingImageTypeValue4]
        data_role = "Image"
        child_role = _segment_postprocessing_child_role(output_series_index)
        exam_data_role = _format_exam_data_role_sequential_number(child_role)

    meta_obj["DataRole"] = data_role
    meta_obj["ImageProcessingHistory"] = list(history)
    meta_obj["SeriesDescription"] = series_description
    meta_obj["SequenceDescription"] = sequence_description
    meta_obj["ProtocolName"] = sequence_description
    meta_obj["SeriesNumberRangeNameUID"] = series_grouping
    meta_obj["SeriesInstanceUID"] = series_instance_uid
    meta_obj["SOPInstanceUID"] = sop_instance_uid
    meta_obj["ImageType"] = image_type
    if source_geometry_segment or postprocessing_stamp:
        _strip_scanner_write_unsafe_meta(meta_obj)
    else:
        meta_obj["ImageTypeValue3"] = target_image_type_value3
    meta_obj["ImageTypeValue4"] = image_type_value4
    meta_obj["DicomImageType"] = image_type
    meta_obj["ComplexImageComponent"] = "MAGNITUDE"
    meta_obj["ImageComments"] = image_comment
    meta_obj["ImageComment"] = image_comment
    meta_obj["SequenceDescriptionAdditional"] = sequence_description_additional
    meta_obj["Keep_image_geometry"] = 1
    _set_output_storage_meta(meta_obj, output_index, storage_fields=storage_fields)
    if source_geometry_segment:
        _set_meta_scalar(meta_obj, segmentSourceGeometryMetaKey, 1)
        meta_obj[segmentOutputGeometryMetaKey] = "2d"
        if segmentPostProcessingMetaKey in meta_obj:
            del meta_obj[segmentPostProcessingMetaKey]
        if scanner_postprocessing:
            meta_obj["ExamDataRole"] = exam_data_role
            _set_meta_scalar(meta_obj, segmentPostProcessingChildRoleMetaKey, child_role)
        else:
            for key in (
                "ExamDataRole",
                segmentPostProcessingChildRoleMetaKey,
            ):
                if key in meta_obj:
                    del meta_obj[key]
    elif postprocessing_stamp:
        meta_obj["ExamDataRole"] = exam_data_role
        _set_meta_scalar(meta_obj, segmentPostProcessingMetaKey, 1)
        _set_meta_scalar(meta_obj, segmentPostProcessingChildRoleMetaKey, child_role)

    for key, value in (extra_meta or {}).items():
        if value is not None:
            meta_obj[key] = value
    if "LUTFileName" in meta_obj:
        del meta_obj["LUTFileName"]
    if source_geometry_segment or postprocessing_stamp:
        _strip_scanner_write_unsafe_meta(meta_obj)

    if not patch_minihead:
        if "IceMiniHead" in meta_obj:
            del meta_obj["IceMiniHead"]
        return meta_obj

    minihead_text = _decode_ice_minihead(meta_obj)
    if minihead_text:
        if source_geometry_segment or postprocessing_stamp:
            patched_minihead_text, minihead_changed = (
                _patch_segment_postprocessing_ice_minihead(
                    minihead_text,
                    sequence_description,
                    sequence_description_additional,
                    series_description,
                    series_grouping,
                    series_instance_uid,
                    sop_instance_uid,
                    image_type,
                    image_type_value4,
                    exam_data_role,
                    metrics_text,
                    output_index,
                    storage_fields=storage_fields,
                )
            )
            storage_changed = False
        else:
            patched_minihead_text, minihead_changed = _patch_ice_minihead(
                minihead_text,
                sequence_description,
                series_grouping,
                series_instance_uid,
                source_type_token,
                type_token,
                metrics_text=metrics_text,
                target_display_token=display_token,
                target_image_type_value3=target_image_type_value3,
                series_description=series_description,
                sop_instance_uid=sop_instance_uid,
            )
            patched_minihead_text, storage_changed = _patch_output_minihead_storage(
                patched_minihead_text,
                output_index,
                storage_fields=storage_fields,
            )
        if minihead_changed or storage_changed:
            meta_obj["IceMiniHead"] = _encode_ice_minihead(patched_minihead_text)

    return meta_obj


def _stamp_output_image(
    output_image,
    output_header,
    source_meta,
    output_identity,
    output_series_index,
    output_index,
    type_token,
    history,
    *,
    slice_index=None,
    **meta_kwargs,
):
    if slice_index is None:
        storage_fields = meta_kwargs.get("storage_fields")
        if isinstance(storage_fields, dict):
            slice_index = storage_fields.get("SliceNo")
    _stamp_output_header(
        output_image,
        output_header,
        output_series_index,
        output_index,
        slice_index=slice_index,
    )
    output_image.attribute_string = _output_meta(
        source_meta,
        output_identity,
        output_series_index,
        output_index,
        type_token,
        history,
        **meta_kwargs,
    ).serialize()
    return output_image


def _restamp_passthrough_images(
    images,
    role,
    output_series_index,
    seen_groupings=None,
):
    image_list = _as_image_list(images)
    if not image_list:
        return []

    base_meta = _copy_meta(ismrmrd.Meta.deserialize(image_list[0].attribute_string))
    output_identity = _build_passthrough_output_identity(
        base_meta,
        role,
        output_series_index,
        seen_groupings=seen_groupings,
    )
    partition_count = _source_partition_count_hint(image_list)
    restamped_images = []
    for output_index, image in enumerate(image_list):
        output_image = _clone_mrd_image(image)
        restamped_images.append(
            _stamp_original_image(
                output_image,
                image,
                output_series_index,
                output_index,
                output_identity,
                partition_count=partition_count,
            )
        )

    return restamped_images


def _format_dixon_image_label(image_type_value):
    label_map = {
        "WATER": "Water",
        "FAT": "Fat",
        "IN_PHASE": "In_Phase",
        "OUT_PHASE": "Opposed_Phase",
        "OPP_PHASE": "Opposed_Phase",
        "OPPOSED_PHASE": "Opposed_Phase",
    }
    raw_value = _first_non_empty_text(image_type_value).upper()
    canonical = _canonical_dixon_image_type(raw_value)
    if canonical in label_map:
        return label_map[canonical]
    if raw_value in label_map:
        return label_map[raw_value]
    # NONE is the standard placeholder DICOM emits for non-tissue-typed scans;
    # treat it like an empty value so the segmentation series is not named
    # "Musclemap_Segmentation_None".
    if raw_value in ("", "NONE"):
        return ""
    return raw_value.title().replace(" ", "_")


def _build_segmentation_image_label(source_image_type_value):
    source_label = _format_dixon_image_label(source_image_type_value)
    if source_label:
        return f"{muscleMapDisplayLabel}_{source_label}"
    return muscleMapDisplayLabel


def _resolve_source_dixon_image_type_token(meta_obj, minihead_text=None):
    if minihead_text is None:
        minihead_text = _decode_ice_minihead(meta_obj)
    candidates = [
        _extract_dicom_image_type_values(meta_obj)[3:],
        meta_obj.get("ImageTypeValue4"),
        _extract_minihead_array_tokens(minihead_text, "ImageTypeValue4"),
    ]
    for candidate in candidates:
        for text in reversed(_meta_text_values(candidate)):
            if _canonical_dixon_image_type(text):
                return text
    return _resolve_dixon_image_type(meta_obj)


def _decode_ice_minihead(meta_obj):
    try:
        encoded = meta_obj.get("IceMiniHead")
        if encoded is None:
            return ""
        if isinstance(encoded, (list, tuple)):
            encoded = encoded[0] if encoded else None
        if not encoded:
            return ""
        return base64.b64decode(encoded).decode("utf-8")
    except Exception:
        return ""


def _encode_ice_minihead(minihead_text):
    return base64.b64encode(minihead_text.encode("utf-8")).decode("ascii")


def _extract_minihead_string_value(minihead_text, name):
    if not minihead_text:
        return ""

    match = re.search(
        rf'<Param(?:String|Long)\."{re.escape(name)}">\s*\{{\s*"?([^"}}]*)"?\s*\}}',
        minihead_text,
    )
    if match:
        return match.group(1).strip().strip('"')

    try:
        value = _first_non_empty_text(mrdhelper.extract_minihead_string_param(minihead_text, name))
    except Exception:
        return ""
    return value.strip().strip("{}").strip().strip('"').strip()


def _extract_minihead_array_tokens(minihead_text, name):
    if not minihead_text:
        return []

    block_match = re.search(
        rf'<ParamArray\."{re.escape(name)}">\s*\{{.*?^\s*\}}',
        minihead_text,
        flags=re.DOTALL | re.MULTILINE,
    )
    if not block_match:
        return []

    return [token.strip() for token in re.findall(r'\{\s*"([^"]+)"\s*\}', block_match.group(0))]


def _replace_minihead_string_param(minihead_text, name, value):
    if not minihead_text or not value:
        return minihead_text, False

    pattern = re.compile(
        rf'(<ParamString\."{re.escape(name)}">\s*\{{\s*")([^"]*)("\s*\}})'
    )
    match = pattern.search(minihead_text)
    if not match:
        return minihead_text, False

    replacement = f"{match.group(1)}{value}{match.group(3)}"
    return minihead_text[:match.start()] + replacement + minihead_text[match.end():], True


def _sanitize_minihead_param_value(value):
    text = _first_non_empty_text(value)
    if not text:
        return ""
    return (
        text.replace('"', "'")
        .replace("\r", " ")
        .replace("\n", " ")
    )


def _replace_or_append_minihead_string_param(minihead_text, name, value):
    value = _sanitize_minihead_param_value(value)
    if not minihead_text or not value:
        return minihead_text, False

    pattern = re.compile(
        rf'(<ParamString\."{re.escape(name)}">\s*\{{\s*)"?[^"}}]*"?(\s*\}})'
    )
    matches = list(pattern.finditer(minihead_text))
    replacement_value = f'"{value}"'
    if matches:
        if all(_extract_minihead_string_value(match.group(0), name) == value for match in matches):
            return minihead_text, False
        return (
            pattern.sub(
                lambda match: f"{match.group(1)}{replacement_value}{match.group(2)}",
                minihead_text,
            ),
            True,
        )

    return _insert_minihead_string_param_in_map(minihead_text, "DICOM", name, value)


def _replace_minihead_array_token(minihead_text, name, source_token, target_token):
    if not minihead_text or not target_token:
        return minihead_text, False

    block_pattern = re.compile(
        rf'<ParamArray\."{re.escape(name)}">\s*\{{.*?^\s*\}}',
        flags=re.DOTALL | re.MULTILINE,
    )
    block_match = block_pattern.search(minihead_text)
    if not block_match:
        return minihead_text, False

    block_text = block_match.group(0)
    tokens = [token.strip() for token in re.findall(r'\{\s*"([^"]+)"\s*\}', block_text)]
    if not tokens:
        return minihead_text, False

    if any(token.upper() == target_token.upper() for token in tokens):
        return minihead_text, False

    replacement_source = ""
    source_token = (source_token or "").strip().upper()
    for token in tokens:
        if token.upper() == source_token:
            replacement_source = token
            break

    if not replacement_source:
        reserved_tokens = {"NORM", "DIS2D", "DIS3D"}
        for token in tokens:
            if token.upper() not in reserved_tokens:
                replacement_source = token
                break

    if not replacement_source:
        return minihead_text, False

    token_pattern = re.compile(rf'(\{{\s*"){re.escape(replacement_source)}("\s*\}})')
    token_match = token_pattern.search(block_text)
    if not token_match:
        return minihead_text, False

    replaced_block = (
        block_text[:token_match.start()]
        + f'{token_match.group(1)}{target_token}{token_match.group(2)}'
        + block_text[token_match.end():]
    )
    return (
        minihead_text[:block_match.start()] + replaced_block + minihead_text[block_match.end():],
        True,
    )


def _replace_or_append_minihead_array_token(minihead_text, name, source_token, target_token):
    current_text, did_change = _replace_minihead_array_token(
        minihead_text,
        name,
        source_token,
        target_token,
    )
    if did_change or not current_text or not target_token:
        return current_text, did_change
    if _extract_minihead_array_tokens(current_text, name):
        return current_text, False

    target_token = _sanitize_minihead_param_value(target_token)
    updated = _insert_minihead_block_in_map(
        current_text,
        "DICOM",
        lambda indent, le: (
            f'{indent}<ParamArray."{name}">{le}'
            f"{indent}{{{le}"
            f'{indent}  {{ "{target_token}" }}{le}'
            f"{indent}}}{le}"
        ),
    )
    if updated is not None:
        return updated, True
    appended_param = f'\n<ParamArray."{name}">\n{{\n\t{{ "{target_token}" }}\n}}\n'
    return current_text.rstrip() + appended_param, True


def _replace_or_append_minihead_long_param(minihead_text, name, value):
    if not minihead_text or value is None:
        return minihead_text, False

    value = int(value)
    current_text, changed, found = _replace_existing_minihead_long_param(
        minihead_text,
        name,
        value,
    )
    if found:
        return current_text, changed
    return _insert_minihead_long_param_in_map(current_text, "DICOM", name, value)


def _patch_ice_minihead(
    minihead_text,
    parent_sequence,
    parent_grouping,
    series_instance_uid,
    source_type_token,
    target_type_token,
    metrics_text=None,
    target_display_token=None,
    target_image_type_value3="M",
    series_description=None,
    sop_instance_uid=None,
):
    if not minihead_text:
        return minihead_text, False

    current_text, changed = _strip_derived_lut_minihead(minihead_text)
    target_display_token = target_display_token or target_type_token
    series_description = _first_non_empty_text(series_description, parent_sequence)

    for param_name, param_value in (
        ("SeriesDescription", series_description),
        ("SequenceDescription", parent_sequence),
        ("ProtocolName", parent_sequence),
        ("SeriesNumberRangeNameUID", parent_grouping),
        ("SeriesInstanceUID", series_instance_uid),
        ("SOPInstanceUID", sop_instance_uid),
        ("ImageType", f"DERIVED\\PRIMARY\\{target_image_type_value3}\\{target_type_token}"),
        ("ImageTypeValue3", "M"),
        ("ComplexImageComponent", "MAGNITUDE"),
    ):
        current_text, did_change = _replace_or_append_minihead_string_param(current_text, param_name, param_value)
        changed = changed or did_change

    current_text, did_change = _replace_or_append_minihead_array_token(
        current_text,
        "ImageTypeValue4",
        source_type_token,
        target_display_token,
    )
    changed = changed or did_change

    if metrics_text:
        current_text, did_change = _replace_or_append_minihead_string_param(
            current_text,
            "MuscleMapMetrics",
            metrics_text,
        )
        changed = changed or did_change

    return current_text, changed


def _build_image_volume_key(image):
    return (
        int(getattr(image, "image_series_index", 0)),
        int(getattr(image, "average", 0)),
        int(getattr(image, "contrast", 0)),
        int(getattr(image, "phase", 0)),
        int(getattr(image, "repetition", 0)),
        int(getattr(image, "set", 0)),
    )


def _header_vector(image_header, field_name):
    try:
        return np.asarray(getattr(image_header, field_name), dtype=float)
    except Exception:
        return np.zeros(3, dtype=float)


def _normalize_vector(vector):
    vector = np.asarray(vector, dtype=float)
    norm = float(np.linalg.norm(vector))
    if norm < 1e-8:
        return None
    return vector / norm


def _format_vector(vector):
    return "[" + ", ".join(f"{float(value):.3f}" for value in vector) + "]"


def _set_header_sequence_field(image_header, field_name, values):
    values = list(values)
    current_value = getattr(image_header, field_name)
    try:
        current_value[:] = values
    except Exception:
        setattr(image_header, field_name, tuple(values))


def _format_meta_vector(vector):
    return ["{:.18f}".format(float(value)) for value in vector]


def _header_geometry_meta(header):
    return {
        "ImageRowDir": _format_meta_vector(_header_vector(header, "read_dir")),
        "ImageColumnDir": _format_meta_vector(_header_vector(header, "phase_dir")),
        "ImageSliceNormDir": _format_meta_vector(_header_vector(header, "slice_dir")),
        "SlicePosLightMarker": _format_meta_vector(_header_vector(header, "position")),
    }


def _explicit_header_geometry_meta(header):
    return _header_geometry_meta(header)


def _copy_meta(meta_obj):
    try:
        return ismrmrd.Meta.deserialize(meta_obj.serialize())
    except Exception:
        return copy.deepcopy(meta_obj)


def _infer_slice_axis(image_headers):
    for image_header in image_headers:
        axis = _normalize_vector(_header_vector(image_header, "slice_dir"))
        if axis is not None:
            return axis

    if len(image_headers) > 1:
        axis = _normalize_vector(
            _header_vector(image_headers[-1], "position")
            - _header_vector(image_headers[0], "position")
        )
        if axis is not None:
            return axis

    return np.array([0.0, 0.0, 1.0], dtype=float)


def _build_slice_geometry_records(image_headers, input_indices=None, slice_axis=None):
    if input_indices is None:
        input_indices = list(range(len(image_headers)))
    if slice_axis is None:
        slice_axis = _infer_slice_axis(image_headers)

    records = []
    for local_index, image_header in enumerate(image_headers):
        position = _header_vector(image_header, "position")
        slice_dir = _normalize_vector(_header_vector(image_header, "slice_dir"))
        slice_dir_dot_axis = float(np.dot(slice_dir, slice_axis)) if slice_dir is not None else 0.0
        records.append(
            {
                "local_index": local_index,
                "input_index": int(input_indices[local_index]),
                "image_index": int(getattr(image_header, "image_index", 0)),
                "slice": int(getattr(image_header, "slice", 0)),
                "phase": int(getattr(image_header, "phase", 0)),
                "position": position,
                "projected_position": float(np.dot(position, slice_axis)),
                "slice_dir_dot_axis": slice_dir_dot_axis,
            }
        )

    return slice_axis, records


def _estimate_slice_spacing(image_headers, slice_axis=None):
    if len(image_headers) < 2:
        return None

    slice_axis, records = _build_slice_geometry_records(image_headers, slice_axis=slice_axis)
    projected_positions = np.array(
        [record["projected_position"] for record in records],
        dtype=float,
    )
    sorted_diffs = np.diff(np.sort(projected_positions))
    nonzero_diffs = np.abs(sorted_diffs[np.abs(sorted_diffs) > 1e-4])
    if nonzero_diffs.size == 0:
        return None
    return float(np.median(nonzero_diffs))


def _slice_sort_indices(image_headers):
    slice_axis, records = _build_slice_geometry_records(image_headers)
    sorted_records = sorted(
        records,
        key=lambda record: (
            round(record["projected_position"], 4),
            record["slice"],
            record["image_index"],
            record["input_index"],
        ),
    )
    return [record["input_index"] for record in sorted_records], slice_axis, records


def _log_slice_geometry(label, image_headers, input_indices=None, slice_axis=None, max_records=12):
    slice_axis, records = _build_slice_geometry_records(
        image_headers,
        input_indices=input_indices,
        slice_axis=slice_axis,
    )
    projected_positions = np.array(
        [record["projected_position"] for record in records],
        dtype=float,
    )
    slice_dir_alignment = np.array(
        [record["slice_dir_dot_axis"] for record in records],
        dtype=float,
    )
    min_slice_dir_alignment = float(np.min(slice_dir_alignment)) if slice_dir_alignment.size else 1.0

    if len(projected_positions) > 1:
        current_diffs = np.diff(projected_positions)
        image_indices = np.array([record["image_index"] for record in records], dtype=int)
        slice_indices = np.array([record["slice"] for record in records], dtype=int)
        sorted_diffs = np.diff(np.sort(projected_positions))
        nonzero_sorted_diffs = np.abs(sorted_diffs[np.abs(sorted_diffs) > 1e-4])
        median_spacing = float(np.median(nonzero_sorted_diffs)) if nonzero_sorted_diffs.size else 0.0
        max_spacing = float(np.max(nonzero_sorted_diffs)) if nonzero_sorted_diffs.size else 0.0
        duplicate_positions = int(np.sum(np.abs(sorted_diffs) <= 1e-4))
        large_gap_count = int(
            np.sum(nonzero_sorted_diffs > (1.5 * median_spacing))
        ) if median_spacing > 0 else 0
        monotonic_increasing = bool(np.all(current_diffs >= -1e-4))
        monotonic_decreasing = bool(np.all(current_diffs <= 1e-4))
        image_index_increasing = bool(np.all(np.diff(image_indices) >= 0))
        slice_index_increasing = bool(np.all(np.diff(slice_indices) >= 0))
    else:
        median_spacing = 0.0
        max_spacing = 0.0
        duplicate_positions = 0
        large_gap_count = 0
        monotonic_increasing = True
        monotonic_decreasing = True
        image_index_increasing = True
        slice_index_increasing = True

    logging.info(
        "%s slice geometry: count=%d axis=%s projected_range=[%.3f, %.3f] "
        "median_spacing=%.3f max_spacing=%.3f duplicates=%d large_gaps=%d "
        "order_inc=%s order_dec=%s image_index_inc=%s slice_index_inc=%s min_slice_dir_dot_axis=%.6f",
        label,
        len(records),
        _format_vector(slice_axis),
        float(np.min(projected_positions)) if projected_positions.size else 0.0,
        float(np.max(projected_positions)) if projected_positions.size else 0.0,
        median_spacing,
        max_spacing,
        duplicate_positions,
        large_gap_count,
        monotonic_increasing,
        monotonic_decreasing,
        image_index_increasing,
        slice_index_increasing,
        min_slice_dir_alignment,
    )

    if not monotonic_increasing:
        logging.warning(
            "%s slice positions are not increasing along slice_dir in their current order",
            label,
        )
    if duplicate_positions > 0:
        logging.warning(
            "%s has %d duplicate projected slice position(s)",
            label,
            duplicate_positions,
        )
    if large_gap_count > 0:
        logging.warning(
            "%s has %d slice spacing gap(s) larger than 1.5x the median spacing",
            label,
            large_gap_count,
        )
    if min_slice_dir_alignment < 0.99:
        logging.warning(
            "%s has slice_dir vectors that are not aligned with the inferred slice axis",
            label,
        )

    if len(records) <= max_records:
        sample_records = records
        omitted_count = 0
    else:
        head_count = max_records // 2
        tail_count = max_records - head_count
        sample_records = records[:head_count] + records[-tail_count:]
        omitted_count = len(records) - len(sample_records)

    for record in sample_records:
        logging.info(
            "%s slice sample: local=%d input=%d image_index=%d slice=%d phase=%d "
            "proj=%.3f pos=%s slice_dir_dot_axis=%.6f",
            label,
            record["local_index"],
            record["input_index"],
            record["image_index"],
            record["slice"],
            record["phase"],
            record["projected_position"],
            _format_vector(record["position"]),
            record["slice_dir_dot_axis"],
        )
    if omitted_count > 0:
        logging.info("%s slice sample omitted %d middle slice(s)", label, omitted_count)

    return slice_axis, records


def _log_slice_sort_mapping(sort_indices, max_records=24):
    identity = list(range(len(sort_indices)))
    if sort_indices == identity:
        logging.info("Segmentation input slice order already matches physical slice order")
        return

    logging.warning(
        "Reordering segmentation input slices by physical position: first mappings %s",
        ", ".join(
            f"out{output_index}->in{input_index}"
            for output_index, input_index in enumerate(sort_indices[:max_records])
        ),
    )
    if len(sort_indices) > max_records:
        logging.warning(
            "Reordering mapping omitted %d additional slice(s)",
            len(sort_indices) - max_records,
        )


def _log_affine_slice_consistency(image_headers, voxel_size):
    if len(image_headers) < 2:
        return

    slice_axis, records = _build_slice_geometry_records(image_headers)
    projected_positions = np.array(
        [record["projected_position"] for record in records],
        dtype=float,
    )
    expected_positions = projected_positions[0] + np.arange(len(projected_positions)) * float(voxel_size[2])
    residuals = projected_positions - expected_positions
    max_abs_residual = float(np.max(np.abs(residuals))) if residuals.size else 0.0
    logging.info(
        "NIfTI affine slice consistency: z_spacing=%.6f residual_range=[%.6f, %.6f] max_abs_residual=%.6f",
        float(voxel_size[2]),
        float(np.min(residuals)),
        float(np.max(residuals)),
        max_abs_residual,
    )
    if max_abs_residual > max(0.25, 0.25 * float(voxel_size[2])):
        logging.warning(
            "Input slice positions are not well described by a single linear NIfTI z-spacing; "
            "segmentation output will still reuse original per-slice MRD positions"
        )


def _header_to_log_dict(image_header):
    return {
        "version": getattr(image_header, "version", None),
        "flags": getattr(image_header, "flags", None),
        "measurement_uid": getattr(image_header, "measurement_uid", None),
        "matrix_size": list(getattr(image_header, "matrix_size", [])),
        "field_of_view": list(getattr(image_header, "field_of_view", [])),
        "channels": getattr(image_header, "channels", None),
        "position": list(getattr(image_header, "position", [])),
        "read_dir": list(getattr(image_header, "read_dir", [])),
        "phase_dir": list(getattr(image_header, "phase_dir", [])),
        "slice_dir": list(getattr(image_header, "slice_dir", [])),
        "patient_table_position": list(getattr(image_header, "patient_table_position", [])),
        "average": getattr(image_header, "average", None),
        "slice": getattr(image_header, "slice", None),
        "contrast": getattr(image_header, "contrast", None),
        "phase": getattr(image_header, "phase", None),
        "repetition": getattr(image_header, "repetition", None),
        "set": getattr(image_header, "set", None),
        "acquisition_time_stamp": getattr(image_header, "acquisition_time_stamp", None),
        "physiology_time_stamp": list(getattr(image_header, "physiology_time_stamp", [])),
        "image_type": getattr(image_header, "image_type", None),
        "image_index": getattr(image_header, "image_index", None),
        "image_series_index": getattr(image_header, "image_series_index", None),
        "user_int": list(getattr(image_header, "user_int", [])),
        "user_float": list(getattr(image_header, "user_float", [])),
        "data_type": getattr(image_header, "data_type", None),
    }


def _json_log_default(value):
    if isinstance(value, np.ndarray):
        return value.tolist()
    if isinstance(value, np.generic):
        return value.item()
    if isinstance(value, (bytes, bytearray)):
        return value.decode("utf-8", errors="replace")
    return str(value)


def _log_json_event(event_name, payload, level=logging.info):
    level("%s %s", event_name, json.dumps(payload, sort_keys=True, default=_json_log_default))


def _sample_indices(count, edge_count=6):
    if count <= 0:
        return []
    if count <= edge_count * 2:
        return list(range(count))
    return list(range(edge_count)) + list(range(count - edge_count, count))


def _meta_identity(meta_obj):
    return {
        "SequenceDescription": _get_meta_text(meta_obj, "SequenceDescription") or "N/A",
        "SequenceDescriptionAdditional": _get_meta_text(meta_obj, "SequenceDescriptionAdditional") or "N/A",
        "SeriesDescription": _get_meta_text(meta_obj, "SeriesDescription") or "N/A",
        "SeriesNumberRangeNameUID": _get_meta_text(meta_obj, "SeriesNumberRangeNameUID") or "N/A",
        "SeriesInstanceUID": _get_meta_text(meta_obj, "SeriesInstanceUID") or "N/A",
        "ImageType": _get_meta_text(meta_obj, "ImageType") or "N/A",
        "ImageTypeValue3": _get_meta_text(meta_obj, "ImageTypeValue3") or "N/A",
        "ImageTypeValue4": _get_meta_text(meta_obj, "ImageTypeValue4") or "N/A",
        "DicomImageType": _get_meta_text(meta_obj, "DicomImageType") or "N/A",
        "SegmentPostProcessing": _get_meta_text(meta_obj, segmentPostProcessingMetaKey) or "N/A",
        "ExamDataRole": _get_meta_text(meta_obj, "ExamDataRole") or "N/A",
        "ComplexImageComponent": _get_meta_text(meta_obj, "ComplexImageComponent") or "N/A",
        "ImageComment": _get_meta_text(meta_obj, "ImageComment") or "N/A",
        "ImageComments": _get_meta_text(meta_obj, "ImageComments") or "N/A",
        "Keep_image_geometry": _get_meta_text(meta_obj, "Keep_image_geometry") or "N/A",
        "contrast_count": _get_meta_text(meta_obj, "contrast_count") or "N/A",
        "partition_count": _get_meta_text(meta_obj, "partition_count") or "N/A",
    }


def _minihead_identity(minihead_text):
    return {
        "SequenceDescription": _extract_minihead_string_value(minihead_text, "SequenceDescription") or "N/A",
        "SequenceDescriptionAdditional": _extract_minihead_string_value(minihead_text, "SequenceDescriptionAdditional") or "N/A",
        "SeriesNumberRangeNameUID": _extract_minihead_string_value(minihead_text, "SeriesNumberRangeNameUID") or "N/A",
        "SeriesInstanceUID": _extract_minihead_string_value(minihead_text, "SeriesInstanceUID") or "N/A",
        "ImageType": _extract_minihead_string_value(minihead_text, "ImageType") or "N/A",
        "ImageTypeValue3": _extract_minihead_string_value(minihead_text, "ImageTypeValue3") or "N/A",
        "ImageTypeValue4": _extract_minihead_array_tokens(minihead_text, "ImageTypeValue4"),
        "ComplexImageComponent": _extract_minihead_string_value(minihead_text, "ComplexImageComponent") or "N/A",
    }


def _extract_minihead_long_value(minihead_text, name):
    if not minihead_text:
        return None

    match = re.search(
        rf'<ParamLong\."{re.escape(name)}">\s*\{{\s*(-?\d+)\s*\}}',
        minihead_text,
    )
    if not match:
        return None

    try:
        return int(match.group(1))
    except ValueError:
        return None


def _minihead_slice_identity(minihead_text):
    return {
        "Actual3DImagePartNumber": _extract_minihead_long_value(minihead_text, "Actual3DImagePartNumber"),
        "AnatomicalPartitionNo": _extract_minihead_long_value(minihead_text, "AnatomicalPartitionNo"),
        "ChronSliceNo": _extract_minihead_long_value(minihead_text, "ChronSliceNo"),
    }


def _image_identity(image, meta_obj=None):
    header = image.getHead()
    if meta_obj is None:
        meta_obj = ismrmrd.Meta.deserialize(image.attribute_string)
    minihead_text = _decode_ice_minihead(meta_obj)
    return {
        "header": {
            "measurement_uid": int(getattr(header, "measurement_uid", 0)),
            "image_series_index": int(getattr(header, "image_series_index", 0)),
            "image_index": int(getattr(header, "image_index", 0)),
            "slice": int(getattr(header, "slice", 0)),
            "average": int(getattr(header, "average", 0)),
            "contrast": int(getattr(header, "contrast", 0)),
            "phase": int(getattr(header, "phase", 0)),
            "repetition": int(getattr(header, "repetition", 0)),
            "set": int(getattr(header, "set", 0)),
            "position": list(getattr(header, "position", [])),
            "slice_dir": list(getattr(header, "slice_dir", [])),
            "image_type": int(getattr(header, "image_type", 0)),
        },
        "meta": _meta_identity(meta_obj),
        "minihead": _minihead_identity(minihead_text),
    }


def _flatten_identity(prefix, value):
    if isinstance(value, dict):
        flattened = {}
        for key, sub_value in value.items():
            child_prefix = f"{prefix}.{key}" if prefix else key
            flattened.update(_flatten_identity(child_prefix, sub_value))
        return flattened
    return {prefix: value}


def _identity_changed_fields(before, after):
    before_flat = _flatten_identity("", before)
    after_flat = _flatten_identity("", after)
    fields = sorted(set(before_flat) | set(after_flat))
    return [
        field
        for field in fields
        if json.dumps(before_flat.get(field), sort_keys=True, default=_json_log_default)
        != json.dumps(after_flat.get(field), sort_keys=True, default=_json_log_default)
    ]


def _new_input_volume_summary_entry(
    image,
    meta_obj,
    dicom_type,
    value3,
    value4,
    should_process,
    dixon_image_type=None,
    selected_dixon_image_types=None,
):
    header = image.getHead()
    minihead_text = _decode_ice_minihead(meta_obj)
    return {
        "volume_key": list(_build_image_volume_key(image)),
        "count": 0,
        "should_process": bool(should_process),
        "dicom_type": dicom_type,
        "resolved_ImageTypeValue3": value3 or "N/A",
        "resolved_ImageTypeValue4": value4 or "N/A",
        "resolved_DixonImageType": dixon_image_type or "N/A",
        "selected_DixonImageTypes": [
            image_type
            for image_type in dixonImageTypeDisplayOrder
            if image_type in set(selected_dixon_image_types or [])
        ],
        "measurement_uid": int(getattr(header, "measurement_uid", 0)),
        "image_series_index": int(getattr(header, "image_series_index", 0)),
        "average": int(getattr(header, "average", 0)),
        "contrast": int(getattr(header, "contrast", 0)),
        "phase": int(getattr(header, "phase", 0)),
        "repetition": int(getattr(header, "repetition", 0)),
        "set": int(getattr(header, "set", 0)),
        "meta": _meta_identity(meta_obj),
        "minihead": _minihead_identity(minihead_text),
        "_slice_samples": [],
    }


def _record_input_volume_summary(
    summary_map,
    image,
    meta_obj,
    dicom_type,
    value3,
    value4,
    should_process,
    dixon_image_type=None,
    selected_dixon_image_types=None,
    summary_key=None,
):
    volume_key = summary_key if summary_key is not None else _build_image_volume_key(image)
    entry = summary_map.get(volume_key)
    if entry is None:
        entry = _new_input_volume_summary_entry(
            image,
            meta_obj,
            dicom_type,
            value3,
            value4,
            should_process,
            dixon_image_type=dixon_image_type,
            selected_dixon_image_types=selected_dixon_image_types,
        )
        summary_map[volume_key] = entry

    entry["count"] += 1
    entry["_slice_samples"].append(_image_identity(image, meta_obj))


def _log_input_volume_summaries(summary_map):
    for entry in summary_map.values():
        payload = dict(entry)
        all_samples = payload.pop("_slice_samples", [])
        sample_indices = sorted(
            set(
                _sample_indices(len(all_samples), edge_count=3)
                + ([len(all_samples) // 2] if all_samples else [])
            )
        )
        payload["slice_samples"] = [
            {
                "sample_index": sample_index,
                "identity": all_samples[sample_index],
            }
            for sample_index in sample_indices
        ]
        _log_json_event("INPUT_VOLUME_SUMMARY", payload)


def _log_slice_order_checkpoint(
    checkpoint_name,
    image_headers,
    metas=None,
    input_indices=None,
    slice_axis=None,
    extra=None,
):
    slice_axis, records = _build_slice_geometry_records(
        image_headers,
        input_indices=input_indices,
        slice_axis=slice_axis,
    )
    projected_positions = np.array(
        [record["projected_position"] for record in records],
        dtype=float,
    )
    if projected_positions.size > 1:
        current_diffs = np.diff(projected_positions)
        sorted_diffs = np.diff(np.sort(projected_positions))
        nonzero_sorted_diffs = np.abs(sorted_diffs[np.abs(sorted_diffs) > 1e-4])
        median_spacing = float(np.median(nonzero_sorted_diffs)) if nonzero_sorted_diffs.size else 0.0
        max_spacing = float(np.max(nonzero_sorted_diffs)) if nonzero_sorted_diffs.size else 0.0
        duplicate_positions = int(np.sum(np.abs(sorted_diffs) <= 1e-4))
        large_gap_count = int(
            np.sum(nonzero_sorted_diffs > (1.5 * median_spacing))
        ) if median_spacing > 0 else 0
        monotonic_increasing = bool(np.all(current_diffs >= -1e-4))
    else:
        median_spacing = 0.0
        max_spacing = 0.0
        duplicate_positions = 0
        large_gap_count = 0
        monotonic_increasing = True

    sample_records = []
    sample_indices = _sample_indices(len(records), edge_count=6)
    for sample_index in sample_indices:
        record = records[sample_index]
        minihead_text = ""
        source_slice = record["slice"]
        output_slice = int(getattr(image_headers[sample_index], "slice", 0))
        if metas is not None and sample_index < len(metas):
            sample_meta = metas[sample_index]
            minihead_text = _decode_ice_minihead(sample_meta)
            meta_source_slice = _get_first_meta_int(sample_meta, ["MuscleMapSourceSlice"])
            if meta_source_slice is not None:
                source_slice = meta_source_slice
        sample_records.append(
            {
                "local_index": record["local_index"],
                "input_index": record["input_index"],
                "source_slice": source_slice,
                "output_slice": output_slice,
                "image_index": record["image_index"],
                "projected_position": record["projected_position"],
                "position": record["position"],
                "slice_dir": _header_vector(image_headers[sample_index], "slice_dir"),
                "minihead": _minihead_slice_identity(minihead_text),
            }
        )

    payload = {
        "checkpoint": checkpoint_name,
        "count": len(records),
        "axis": slice_axis,
        "projected_range": [
            float(np.min(projected_positions)) if projected_positions.size else 0.0,
            float(np.max(projected_positions)) if projected_positions.size else 0.0,
        ],
        "median_spacing": median_spacing,
        "max_spacing": max_spacing,
        "duplicates": duplicate_positions,
        "large_gaps": large_gap_count,
        "order_inc": monotonic_increasing,
        "samples": sample_records,
    }
    if extra:
        payload.update(extra)
    _log_json_event("SLICE_ORDER_CHECKPOINT", payload)


def _group_count_key(value):
    text = _first_non_empty_text(value)
    return text if text else "N/A"


def _increment_group(group_map, key):
    group_key = _group_count_key(key)
    group_map[group_key] = group_map.get(group_key, 0) + 1


class ConnectionSeriesAllocator:
    def __init__(self, observed_indices=None, reserved_indices=None):
        self.observed_indices = set(observed_indices or [])
        self.reserved_indices = set(reserved_indices or [])
        self.allocations = []

    def allocate(self, role, preferred_index=None):
        role = _first_non_empty_text(role).upper()
        if not role:
            role = "DERIVED"

        # Allocation is monotonic from the highest actually observed or
        # previously allocated series index. Reserved indices below that floor
        # are unreachable by construction; reserved indices at/above the next
        # candidate are skipped.
        allocated_values = {allocation["index"] for allocation in self.allocations}
        try:
            preferred_index = int(preferred_index)
        except Exception:
            preferred_index = None
        if (
            preferred_index
            and preferred_index > 0
            and preferred_index not in self.observed_indices
            and preferred_index not in allocated_values
            and preferred_index not in self.reserved_indices
        ):
            candidate = preferred_index
        else:
            candidate = max(self.observed_indices | allocated_values | {0}) + 1
            while candidate in self.reserved_indices:
                candidate += 1

        allocation = {
            "role": role,
            "index": candidate,
            "ordinal": len(self.allocations) + 1,
        }
        self.allocations.append(allocation)
        _log_json_event(
            "DERIVED_SERIES_ALLOCATION",
            {
                "role": role,
                "allocated_index": candidate,
                "allocation_ordinal": allocation["ordinal"],
                "observed_indices": sorted(self.observed_indices),
                "reserved_indices": sorted(self.reserved_indices),
                "preferred_index": preferred_index,
                "allocation_count": len(self.allocations),
            },
        )
        return candidate


def _build_connection_series_allocator(images):
    observed_indices = set()
    reserved_indices = set(reservedScannerSeriesIndices)
    registry = []
    for image in _as_image_list(images):
        series_index = _get_image_series_index(image)
        observed_indices.add(series_index)
        registry.append(_series_contract_entry(image, source="input"))

    allocator = ConnectionSeriesAllocator(
        observed_indices=observed_indices,
        reserved_indices=reserved_indices,
    )
    _log_json_event(
        "INPUT_SERIES_REGISTRY",
        {
            "observed_indices": sorted(observed_indices),
            "reserved_indices": sorted(reserved_indices),
            "series": registry,
        },
    )
    return allocator


def _series_contract_role(meta_obj, minihead_text):
    image_type_value4 = _first_non_empty_text(
        _get_meta_text(meta_obj, "ImageTypeValue4"),
        _get_dicom_image_type_value(meta_obj, 3),
        _extract_minihead_array_tokens(minihead_text, "ImageTypeValue4"),
    ).upper()
    if image_type_value4:
        return image_type_value4

    sequence_description = _first_non_empty_text(
        _get_meta_text(meta_obj, "SequenceDescription"),
        _extract_minihead_string_value(minihead_text, "SequenceDescription"),
    ).upper()
    if "MUSCLEMAP" in sequence_description and "METRICS" in sequence_description:
        return "METRICS"
    if "MUSCLEMAP" in sequence_description:
        return muscleMapImageTypeToken
    return sequence_description or "UNKNOWN"


def _series_contract_entry(image, source="output"):
    try:
        meta_obj = ismrmrd.Meta.deserialize(image.attribute_string)
    except Exception:
        meta_obj = ismrmrd.Meta()
    minihead_text = _decode_ice_minihead(meta_obj)
    meta_uid = _get_meta_text(meta_obj, "SeriesInstanceUID")
    minihead_uid = _extract_minihead_string_value(minihead_text, "SeriesInstanceUID")
    meta_grouping = _get_meta_text(meta_obj, "SeriesNumberRangeNameUID")
    minihead_grouping = _extract_minihead_string_value(minihead_text, "SeriesNumberRangeNameUID")
    meta_protocol_name = _get_meta_text(meta_obj, "ProtocolName")
    minihead_protocol_name = _extract_minihead_string_value(minihead_text, "ProtocolName")
    return {
        "source": source,
        "role": _series_contract_role(meta_obj, minihead_text),
        "image_series_index": _get_image_series_index(image),
        "series_instance_uid": _first_non_empty_text(meta_uid, minihead_uid),
        "meta_series_instance_uid": meta_uid or "N/A",
        "minihead_series_instance_uid": minihead_uid or "N/A",
        "series_grouping": _first_non_empty_text(meta_grouping, minihead_grouping) or "N/A",
        "meta_series_grouping": meta_grouping or "N/A",
        "minihead_series_grouping": minihead_grouping or "N/A",
        "meta_protocol_name": meta_protocol_name or "N/A",
        "minihead_protocol_name": minihead_protocol_name or "N/A",
        "sequence_description": _first_non_empty_text(
            _get_meta_text(meta_obj, "SequenceDescription"),
            _extract_minihead_string_value(minihead_text, "SequenceDescription"),
        ) or "N/A",
        "protocol_name": _first_non_empty_text(
            meta_protocol_name,
            minihead_protocol_name,
        ) or "N/A",
        "series_description": _get_meta_text(meta_obj, "SeriesDescription") or "N/A",
    }


def _series_contract_summary(images, source="output"):
    grouped = {}
    for image in _as_image_list(images):
        entry = _series_contract_entry(image, source=source)
        key = (
            entry["source"],
            entry["image_series_index"],
            entry["role"],
            entry["series_instance_uid"],
            entry["series_grouping"],
        )
        if key not in grouped:
            grouped[key] = dict(entry)
            grouped[key]["count"] = 0
        grouped[key]["count"] += 1
    return list(grouped.values())


def _log_and_validate_output_series_contract(output_images, input_images, context):
    output_summary = _series_contract_summary(output_images, source="output")
    input_summary = _series_contract_summary(input_images, source="input")
    payload = {
        "context": context,
        "input_series": input_summary,
        "output_series": output_summary,
        "reserved_indices": sorted(reservedScannerSeriesIndices),
    }
    _log_json_event("OUTPUT_SERIES_CONTRACT", payload)
    # Native-carrier compose images intentionally reuse the genuine Fat-Fraction
    # storage identity (that is what preserves ComposingGroup routing), so they
    # are exempt from the derived-identity / input-reuse contract checks.
    validatable_images = [
        image for image in _as_image_list(output_images)
        if not _is_native_ff_compose_image(image)
    ]
    _validate_output_series_contract(
        _series_contract_summary(validatable_images, source="output"),
        input_summary,
    )
    _validate_output_storage_contract(validatable_images)


def _is_derived_output_meta(meta_obj, minihead_text):
    role = _series_contract_role(meta_obj, minihead_text).upper()
    if role in {
        muscleMapImageTypeToken,
        segmentSourceGeometryImageTypeValue4.upper(),
        "METRICS",
    }:
        return True
    if _get_first_meta_int(meta_obj, [segmentSourceGeometryMetaKey]) == 1:
        return True
    if _get_first_meta_int(meta_obj, [composeNativeFfMarkerMetaKey]) == 1:
        return True
    return False


def _validate_output_storage_contract(output_images):
    errors = []
    seen_storage_keys = {}
    seen_sop_uids = {}
    image_list = _as_image_list(output_images)
    images_by_series = {}
    for image in image_list:
        try:
            meta_obj = ismrmrd.Meta.deserialize(image.attribute_string)
        except Exception:
            meta_obj = ismrmrd.Meta()
        series_uid = _get_meta_text(meta_obj, "SeriesInstanceUID")
        if not series_uid:
            continue
        images_by_series.setdefault(series_uid, []).append(image)

    partition_count_by_series = {
        series_uid: _source_partition_count_hint(series_images)
        for series_uid, series_images in images_by_series.items()
    }

    for image_index, image in enumerate(image_list):
        try:
            meta_obj = ismrmrd.Meta.deserialize(image.attribute_string)
        except Exception:
            meta_obj = ismrmrd.Meta()
        minihead_text = _decode_ice_minihead(meta_obj)

        series_instance_uid = _get_meta_text(meta_obj, "SeriesInstanceUID")
        storage_values = {
            "SliceNo": _get_first_meta_int(meta_obj, ["SliceNo"]),
            "ChronSliceNo": _get_first_meta_int(meta_obj, ["ChronSliceNo"]),
            "NumberInSeries": _get_first_meta_int(meta_obj, ["NumberInSeries"]),
        }
        missing_storage_fields = [
            key
            for key, value in storage_values.items()
            if value is None
        ]
        if not series_instance_uid:
            missing_storage_fields.append("SeriesInstanceUID")
        if missing_storage_fields:
            errors.append(
                f"image {image_index} is missing scanner storage key field(s) "
                f"{', '.join(missing_storage_fields)}"
            )
            continue

        if _is_derived_output_meta(meta_obj, minihead_text):
            if _get_meta_text(meta_obj, "LUTFileName"):
                errors.append(
                    f"image {image_index} sets disallowed scanner LUTFileName"
                )
            if minihead_text and (
                re.search(r'<ParamString\."LUTFileName">\s*\{\s*"([^"]+)"\s*\}', minihead_text)
                or _extract_minihead_array_tokens(minihead_text, "LUTFileName")
            ):
                errors.append(
                    f"image {image_index} sets disallowed scanner IceMiniHead LUTFileName"
                )

        series_partition_count = partition_count_by_series.get(series_instance_uid)
        is_multi_partition = series_partition_count is not None and series_partition_count > 1
        meta_partition_values = {}
        for field_name in singlePartitionScannerFields:
            meta_value = _get_first_meta_int(meta_obj, [field_name])
            meta_partition_values[field_name] = meta_value
            if meta_value is None:
                errors.append(
                    f"image {image_index} is missing scanner partition Meta {field_name}"
                )
            elif not is_multi_partition and meta_value != scannerPartitionIndex:
                errors.append(
                    f"image {image_index} has scanner partition Meta "
                    f"{field_name}={meta_value}, expected {scannerPartitionIndex}"
                )
            elif is_multi_partition and not (0 <= meta_value < series_partition_count):
                errors.append(
                    f"image {image_index} has out-of-range scanner partition Meta "
                    f"{field_name}={meta_value}, expected 0..{series_partition_count - 1}"
                )

            minihead_value = _extract_minihead_long_value(minihead_text, field_name)
            if minihead_text and minihead_value is None:
                errors.append(
                    f"image {image_index} is missing scanner partition IceMiniHead {field_name}"
                )
            elif minihead_value is not None:
                expected_value = (
                    meta_value
                    if is_multi_partition and meta_value is not None
                    else scannerPartitionIndex
                )
                if minihead_value != expected_value:
                    errors.append(
                        f"image {image_index} has scanner partition IceMiniHead "
                        f"{field_name}={minihead_value}, expected {expected_value}"
                    )

        actual_part_meta = meta_partition_values.get("Actual3DImagePartNumber")
        anatomical_part_meta = meta_partition_values.get("AnatomicalPartitionNo")
        if (
            actual_part_meta is not None
            and anatomical_part_meta is not None
            and actual_part_meta != anatomical_part_meta
        ):
            errors.append(
                f"image {image_index} has mismatched partition Meta "
                f"Actual3DImagePartNumber={actual_part_meta} != "
                f"AnatomicalPartitionNo={anatomical_part_meta}"
            )
        if minihead_text:
            actual_ima_part = _extract_minihead_long_value(minihead_text, "Actual3DImaPartNumber")
            expected_part = (
                actual_part_meta
                if is_multi_partition and actual_part_meta is not None
                else scannerPartitionIndex
            )
            if actual_ima_part is not None and actual_ima_part != expected_part:
                errors.append(
                    f"image {image_index} has scanner partition IceMiniHead "
                    f"Actual3DImaPartNumber={actual_ima_part}, expected {expected_part}"
                )

        storage_key = (
            series_instance_uid,
            actual_part_meta,
            storage_values["SliceNo"],
            storage_values["ChronSliceNo"],
            storage_values["NumberInSeries"],
        )
        previous_image_index = seen_storage_keys.setdefault(storage_key, image_index)
        if previous_image_index != image_index:
            errors.append(
                f"image {image_index} duplicates scanner storage key {storage_key} "
                f"from image {previous_image_index}"
            )

        for sop_source, sop_uid in (
            ("Meta", _get_meta_text(meta_obj, "SOPInstanceUID")),
            ("IceMiniHead", _extract_minihead_string_value(minihead_text, "SOPInstanceUID")),
        ):
            if not sop_uid:
                continue
            previous_image_index = seen_sop_uids.setdefault(sop_uid, image_index)
            if previous_image_index != image_index:
                errors.append(
                    f"{sop_source} SOPInstanceUID {sop_uid} is shared by output images "
                    f"{previous_image_index} and {image_index}"
                )

    if errors:
        raise ValueError("Invalid output storage contract before send: " + "; ".join(errors))


def _validate_output_series_contract(output_summary, input_summary):
    # This deliberately raises before any image is sent. The caller catches the
    # exception, reports an MRD logging error, and closes ImageComm cleanly so a
    # scanner-side identity collision becomes a hard OpenRecon failure instead
    # of a silent missing series.
    errors = []
    roles_by_index = {}
    derived_series_by_uid = {}
    # Keep this list aligned with every processed output kind created by this
    # OpenRecon app. Source-native original/passthrough streams intentionally
    # retain their source image type role and are validated by the generic
    # returned-output identity checks below.
    derived_roles = {
        muscleMapImageTypeToken,
        segmentSourceGeometryImageTypeValue4.upper(),
        "METRICS",
    }
    input_indices = {
        int(entry.get("image_series_index", 0))
        for entry in input_summary
    }
    input_uids = {
        entry["series_instance_uid"]
        for entry in input_summary
        if _first_non_empty_text(entry.get("series_instance_uid"))
    }

    for entry in output_summary:
        role = _first_non_empty_text(entry.get("role")).upper()
        series_index = int(entry.get("image_series_index", 0))
        uid = _first_non_empty_text(entry.get("series_instance_uid"))
        meta_uid = _first_non_empty_text(entry.get("meta_series_instance_uid"))
        minihead_uid = _first_non_empty_text(entry.get("minihead_series_instance_uid"))
        meta_grouping = _first_non_empty_text(entry.get("meta_series_grouping"))
        minihead_grouping = _first_non_empty_text(entry.get("minihead_series_grouping"))
        meta_protocol = _first_non_empty_text(entry.get("meta_protocol_name"))
        minihead_protocol = _first_non_empty_text(entry.get("minihead_protocol_name"))

        roles_by_index.setdefault(series_index, set()).add(role)

        if series_index in reservedScannerSeriesIndices:
            errors.append(f"output role {role} uses reserved scanner series index {series_index}")
        if series_index in input_indices:
            errors.append(f"output role {role} reuses input image_series_index {series_index}")
        if uid in input_uids:
            errors.append(f"output role {role} reuses input SeriesInstanceUID {uid}")
        if not meta_uid:
            errors.append(f"output role {role} is missing Meta SeriesInstanceUID")
        if meta_uid and minihead_uid and meta_uid != minihead_uid:
            errors.append(
                f"output role {role} has Meta/IceMiniHead SeriesInstanceUID mismatch: "
                f"{meta_uid} != {minihead_uid}"
            )
        if not meta_grouping:
            errors.append(f"output role {role} is missing Meta SeriesNumberRangeNameUID")
        if meta_grouping and minihead_grouping and meta_grouping != minihead_grouping:
            errors.append(
                f"output role {role} has Meta/IceMiniHead SeriesNumberRangeNameUID mismatch: "
                f"{meta_grouping} != {minihead_grouping}"
            )
        if not meta_protocol:
            errors.append(f"output role {role} is missing Meta ProtocolName")
        if meta_protocol and minihead_protocol and meta_protocol != minihead_protocol:
            errors.append(
                f"output role {role} has Meta/IceMiniHead ProtocolName mismatch: "
                f"{meta_protocol} != {minihead_protocol}"
            )

        is_derived_role = role in derived_roles
        if is_derived_role:
            if uid:
                derived_series_by_uid.setdefault(uid, set()).add(
                    (
                        role,
                        series_index,
                        _first_non_empty_text(entry.get("series_grouping")) or "N/A",
                    )
                )
            if role == "METRICS":
                continue
            if not minihead_uid:
                errors.append(f"derived role {role} is missing IceMiniHead SeriesInstanceUID")
            if not minihead_grouping:
                errors.append(f"derived role {role} is missing IceMiniHead SeriesNumberRangeNameUID")
            if not minihead_protocol:
                errors.append(f"derived role {role} is missing IceMiniHead ProtocolName")

    for series_index, roles in sorted(roles_by_index.items()):
        if len(roles) > 1 and any(role in derived_roles for role in roles):
            errors.append(
                f"image_series_index {series_index} is shared by multiple roles: {sorted(roles)}"
            )
        elif len(roles) > 1:
            logging.warning(
                "Input/pass-through roles share image_series_index %d but no derived role is involved: %s",
                series_index,
                sorted(roles),
            )

    for uid, derived_series in sorted(derived_series_by_uid.items()):
        if len(derived_series) > 1:
            errors.append(
                f"derived SeriesInstanceUID {uid} is shared by multiple derived series: "
                f"{sorted(derived_series)}"
            )

    if errors:
        raise ValueError("Invalid output series contract before send: " + "; ".join(errors))


def _log_send_batch_summary(images, context):
    if images is None:
        images = []
    elif not isinstance(images, (list, tuple)):
        images = [images]

    groups = {
        "image_series_index": {},
        "SequenceDescription": {},
        "SeriesNumberRangeNameUID": {},
        "ImageTypeValue4": {},
    }
    for image in images:
        header = image.getHead()
        meta_obj = ismrmrd.Meta.deserialize(image.attribute_string)
        minihead_text = _decode_ice_minihead(meta_obj)
        _increment_group(groups["image_series_index"], int(getattr(header, "image_series_index", 0)))
        _increment_group(
            groups["SequenceDescription"],
            _first_non_empty_text(
                _get_meta_text(meta_obj, "SequenceDescription"),
                _extract_minihead_string_value(minihead_text, "SequenceDescription"),
            ),
        )
        _increment_group(
            groups["SeriesNumberRangeNameUID"],
            _first_non_empty_text(
                _get_meta_text(meta_obj, "SeriesNumberRangeNameUID"),
                _extract_minihead_string_value(minihead_text, "SeriesNumberRangeNameUID"),
            ),
        )
        image_type_value4 = _first_non_empty_text(
            _get_meta_text(meta_obj, "ImageTypeValue4"),
            _get_dicom_image_type_value(meta_obj, 3),
            _extract_minihead_array_tokens(minihead_text, "ImageTypeValue4"),
        )
        _increment_group(groups["ImageTypeValue4"], image_type_value4)

    _log_json_event(
        "SEND_BATCH_SUMMARY",
        {
            "context": context,
            "total_images": len(images),
            "groups": groups,
        },
    )


def _as_image_list(images):
    if images is None:
        return []
    if isinstance(images, (list, tuple)):
        return list(images)
    return [images]


def _get_image_series_index(image):
    try:
        return int(getattr(image.getHead(), "image_series_index", 0))
    except Exception:
        return 0


def _send_images_by_series(connection, images, context):
    image_list = _as_image_list(images)
    if not image_list:
        logging.info("Skipping send for %s because there are no images", context)
        return

    batch = []
    batch_series = None

    def flush_batch():
        nonlocal batch, batch_series
        if not batch:
            return
        logging.info(
            "Sending %s batch: series_index=%s image_count=%d",
            context,
            batch_series,
            len(batch),
        )
        connection.send_image(batch)
        batch = []
        batch_series = None

    for image in image_list:
        series_index = _get_image_series_index(image)
        if batch and series_index != batch_series:
            flush_batch()
        batch.append(image)
        batch_series = series_index

    flush_batch()


def _send_images_with_summary(connection, images, context, sent_images=None, log_now=True):
    image_list = _as_image_list(images)
    if sent_images is not None:
        sent_images.extend(image_list)
    if log_now:
        _log_send_batch_summary(image_list, context)
    _send_images_by_series(connection, image_list, context)


def _parse_mm_segment_chunksize(value):
    if isinstance(value, str):
        text = value.strip().lower()
        if text == "auto":
            return "auto"
        try:
            return int(text)
        except ValueError:
            return value

    try:
        return int(value)
    except (TypeError, ValueError):
        return value


def _extract_mm_segment_chunk_size(output_text):
    if not output_text:
        return None

    patterns = (
        r"Using chunk size:\s*(\d+)",
        r"estimated=(\d+)\s*slice",
    )
    for pattern in patterns:
        match = re.search(pattern, output_text, flags=re.IGNORECASE)
        if match:
            try:
                return int(match.group(1))
            except (TypeError, ValueError):
                return None
    return None


def _log_mm_segment_output(output_text, log_fn=logging.info):
    if not output_text:
        return

    for line in output_text.splitlines():
        line = line.strip()
        if line:
            log_fn("mm_segment | %s", line)


def _log_mm_extract_metrics_output(output_text, log_fn=logging.info):
    if not output_text:
        return

    for line in output_text.splitlines():
        line = line.strip()
        if line:
            log_fn("mm_extract_metrics | %s", line)


def _read_metrics_csv(csv_path):
    with open(csv_path, "r", encoding="utf-8-sig", newline="") as csv_file:
        reader = csv.DictReader(csv_file)
        fieldnames = [field.strip() for field in (reader.fieldnames or []) if field]
        rows = []
        for row in reader:
            cleaned_row = {}
            for key, value in row.items():
                if key is None:
                    continue
                cleaned_row[key.strip()] = "" if value is None else str(value).strip()
            if any(value for value in cleaned_row.values()):
                rows.append(cleaned_row)
    return fieldnames, rows


def _resolve_musclemap_model_version(region):
    environment_name = (
        muscleMapWholebodyModelVersionEnv
        if region == "wholebody"
        else "MUSCLEMAP_" + region.upper() + "_MODEL_VERSION"
    )
    model_version = os.environ.get(environment_name, "").strip()
    if not model_version:
        raise RuntimeError(
            f"{environment_name} is not set; cannot select the baked MuscleMap model"
        )
    return model_version


def _build_mm_extract_metrics_command(
    method,
    region,
    components,
    segmentation_path,
    input_image_path,
    output_dir,
    *,
    fat_image_path=None,
    water_image_path=None,
):
    metrics_cmd = [
        "python",
        "/opt/MuscleMap/scripts/mm_extract_metrics.py",
        "-m", method,
        "-s", segmentation_path,
    ]
    if method == "dixon":
        if not fat_image_path or not water_image_path:
            raise ValueError("Dixon metrics require both fat_image_path and water_image_path")
        metrics_cmd.extend(["-f", fat_image_path, "-w", water_image_path])
    else:
        if not input_image_path:
            raise ValueError(f"Metrics method {method} requires input_image_path")
        metrics_cmd.extend(["-i", input_image_path])

    metrics_cmd.extend([
        "-o", output_dir,
        "--model_version", _resolve_musclemap_model_version(region),
    ])
    if region:
        metrics_cmd.extend(["-r", region])
    if method in ("kmeans", "gmm"):
        if components not in (2, 3):
            raise ValueError(f"Metrics method {method} requires components in (2, 3), got {components!r}")
        metrics_cmd.extend(["-c", str(components)])
    return metrics_cmd


def _expected_metrics_csv_pattern(method, components=None):
    if method == "dixon":
        return "*_dixon_results.csv"
    if method == "average":
        return "*_average_results.csv"
    if method in ("gmm", "kmeans") and components is not None:
        return f"*_{method}_{components}component_results.csv"
    return "*_results.csv"


def _validate_metrics_csv(method, fieldnames, rows, csv_path):
    if not rows:
        raise ValueError(f"mm_extract_metrics results CSV was empty: {csv_path}")
    lowered_fields = {field.lower().strip() for field in fieldnames}
    if method in ("dixon", "gmm", "kmeans") and "fat (%)" not in lowered_fields:
        raise ValueError(
            f"mm_extract_metrics ({method}) CSV {csv_path} missing required 'Fat (%)' column: {fieldnames}"
        )
    if method == "average" and "average intensity" not in lowered_fields:
        raise ValueError(
            f"mm_extract_metrics (average) CSV {csv_path} missing required 'Average Intensity' column: {fieldnames}"
        )


def _detect_dixon_fat_water_swap(rows):
    fat_values = []
    for row in rows or []:
        raw_val = None
        for key, value in row.items():
            if key and key.lower().strip() == "fat (%)":
                raw_val = value
                break
        if raw_val is None or str(raw_val).strip() == "":
            continue
        try:
            numeric = float(raw_val)
        except Exception:
            continue
        if np.isfinite(numeric):
            fat_values.append(numeric)
    if not fat_values:
        return False, None
    median_pct = float(np.median(fat_values))
    return median_pct > fatWaterSwapMedianThresholdPct, median_pct


def _run_mm_extract_metrics(
    method,
    region,
    components,
    segmentation_path,
    input_image_path,
    output_dir,
    *,
    fat_image_path=None,
    water_image_path=None,
):
    if os.path.exists(output_dir):
        shutil.rmtree(output_dir)
    os.makedirs(output_dir, exist_ok=True)

    metrics_cmd = _build_mm_extract_metrics_command(
        method,
        region,
        components,
        segmentation_path,
        input_image_path,
        output_dir,
        fat_image_path=fat_image_path,
        water_image_path=water_image_path,
    )

    logging.info("Running command: %s", " ".join(metrics_cmd))
    start_time = perf_counter()
    metrics_result = subprocess.run(
        metrics_cmd,
        check=True,
        capture_output=True,
        text=True,
        cwd=output_dir,
    )
    elapsed_s = perf_counter() - start_time
    combined_output = "\n".join(
        part for part in (metrics_result.stdout, metrics_result.stderr) if part
    )
    _log_mm_extract_metrics_output(combined_output)

    pattern = _expected_metrics_csv_pattern(method, components)
    csv_candidates = sorted(glob.glob(os.path.join(output_dir, pattern)))
    if not csv_candidates:
        raise FileNotFoundError(
            f"mm_extract_metrics ({method}) finished without creating a matching results CSV ({pattern}) in {output_dir}"
        )
    if len(csv_candidates) > 1:
        raise ValueError(
            f"mm_extract_metrics ({method}) created multiple matching results CSVs in {output_dir}: {csv_candidates}"
        )

    csv_path = csv_candidates[0]
    fieldnames, rows = _read_metrics_csv(csv_path)
    _validate_metrics_csv(method, fieldnames, rows, csv_path)

    logging.info(
        "Loaded MuscleMap metrics CSV %s (method=%s, elapsed=%.2fs) with %d row(s) and columns=%s",
        csv_path,
        method,
        elapsed_s,
        len(rows),
        fieldnames,
    )
    return {
        "method": method,
        "region": region,
        "components": components,
        "csv_path": csv_path,
        "fieldnames": fieldnames,
        "rows": rows,
        "elapsed_s": elapsed_s,
    }


def _filter_clustering_segmentation_nifti(
    segmentation_path,
    source_image_path,
    components,
    output_path,
):
    seg_img = nib.load(segmentation_path)
    src_img = nib.load(source_image_path)
    seg_arr = np.asarray(seg_img.dataobj).astype(np.int64, copy=True)
    src_arr = np.asarray(src_img.get_fdata(), dtype=np.float64)
    if seg_arr.shape != src_arr.shape:
        return segmentation_path, [], int(np.count_nonzero(np.unique(seg_arr)))

    min_voxels = max(1, int(components))
    dropped = []
    remaining = 0
    for lbl in np.unique(seg_arr):
        lbl_int = int(lbl)
        if lbl_int <= 0:
            continue
        mask = seg_arr == lbl_int
        voxel_count = int(np.count_nonzero(mask))
        vals = src_arr[mask]
        finite_vals = vals[np.isfinite(vals)]
        distinct_count = int(np.unique(finite_vals).size)
        if voxel_count < min_voxels or distinct_count < min_voxels:
            seg_arr[mask] = 0
            dropped.append((lbl_int, voxel_count, distinct_count))
        else:
            remaining += 1

    if dropped:
        logging.warning(
            "Dropping %d label(s) from %d-component clustering mask because they have fewer "
            "than %d voxels or distinct intensities: %s",
            len(dropped),
            min_voxels,
            min_voxels,
            ", ".join(f"{lbl} (n={n}, unique={u})" for lbl, n, u in dropped[:20]),
        )
        _save_nifti_like(seg_arr, seg_img, output_path, np.int16)
        return output_path, dropped, remaining

    return segmentation_path, [], remaining


def _run_fat_quantification(
    plan,
    region,
    segmentation_path,
    reference_img,
    source_image_path,
    work_dir,
    expected_seg_shape=None,
):
    requested = plan.get("requested", metricsMethodDefault)
    effective_method = plan.get("method")
    components = plan.get("components")
    fallback_reason = plan.get("fallback_reason", "")

    if effective_method is None:
        logging.warning(
            "Skipping MuscleMap metrics because requested method=%s could not run (reason=%s)",
            requested,
            fallback_reason or "unavailable",
        )
        return None

    def _execute_attempt(method_name, attempt_components, attempt_subdir):
        attempt_dir = os.path.join(work_dir, attempt_subdir)
        if method_name == "dixon":
            fat_images = plan.get("fat_images")
            water_images = plan.get("water_images")
            if not fat_images or not water_images:
                raise ValueError("Dixon plan missing aligned fat/water companion images")
            fat_xyz = _mrd_images_to_nifti_array(fat_images)
            water_xyz = _mrd_images_to_nifti_array(water_images)
            ref_shape = tuple(int(v) for v in reference_img.shape[:3])
            seg_shape = tuple(int(v) for v in expected_seg_shape[:3]) if expected_seg_shape is not None else ref_shape
            if fat_xyz.shape != seg_shape or water_xyz.shape != seg_shape:
                raise ValueError(
                    f"Dixon companion shape mismatch: seg={seg_shape}, fat={fat_xyz.shape}, water={water_xyz.shape}"
                )
            fat_path = os.path.join(work_dir, mmMetricsFatFilename)
            water_path = os.path.join(work_dir, mmMetricsWaterFilename)
            _save_nifti_like(fat_xyz, reference_img, fat_path, np.float32)
            _save_nifti_like(water_xyz, reference_img, water_path, np.float32)
            del fat_xyz, water_xyz
            return _run_mm_extract_metrics(
                method="dixon",
                region=region,
                components=None,
                segmentation_path=segmentation_path,
                input_image_path=None,
                output_dir=attempt_dir,
                fat_image_path=fat_path,
                water_image_path=water_path,
            )
        seg_for_run = segmentation_path
        if method_name in ("gmm", "kmeans") and attempt_components:
            filtered_path = os.path.join(work_dir, f"clustering_{method_name}_dseg.nii.gz")
            seg_for_run, _, remaining = _filter_clustering_segmentation_nifti(
                segmentation_path,
                source_image_path,
                attempt_components,
                filtered_path,
            )
            if remaining == 0:
                raise ValueError(
                    f"No labels have at least {attempt_components} voxels and distinct intensities for {method_name}"
                )
        return _run_mm_extract_metrics(
            method=method_name,
            region=region,
            components=attempt_components,
            segmentation_path=seg_for_run,
            input_image_path=source_image_path,
            output_dir=attempt_dir,
        )

    result = None
    try:
        result = _execute_attempt(effective_method, components, f"metrics_{effective_method}")
    except subprocess.CalledProcessError as exc:
        combined_output = "\n".join(part for part in (exc.stdout, exc.stderr) if part)
        _log_mm_extract_metrics_output(combined_output, logging.warning)
        if effective_method != "average" and requested != "dixon":
            logging.warning(
                "MuscleMap metrics method=%s failed with return code %s; falling back to average metrics",
                effective_method,
                exc.returncode,
            )
            fallback_reason = "method_failed"
            result = _execute_attempt("average", None, "metrics_average_fallback")
        else:
            raise
    except Exception as exc:
        if effective_method != "average" and requested != "dixon":
            logging.warning(
                "MuscleMap metrics method=%s failed (%s); falling back to average metrics",
                effective_method,
                exc,
            )
            fallback_reason = "geometry_mismatch" if "shape mismatch" in str(exc).lower() else "method_failed"
            result = _execute_attempt("average", None, "metrics_average_fallback")
        else:
            raise

    result["requested_method"] = requested
    result["fallback_reason"] = fallback_reason
    if result.get("method") == "dixon":
        swap_suspected, median_pct = _detect_dixon_fat_water_swap(result.get("rows"))
        result["fat_water_swap_suspected"] = swap_suspected
        result["median_fat_pct"] = median_pct
        if swap_suspected:
            logging.warning(
                "Dixon median Fat (%%) across segmented muscles is %.2f%% (> %.1f%%); "
                "possible fat-water swap in source Dixon reconstruction",
                median_pct,
                fatWaterSwapMedianThresholdPct,
            )
    return result


def _metrics_rows(metrics_result):
    if not metrics_result:
        return []
    return metrics_result.get("rows") or []


def _metrics_fieldnames(metrics_result):
    if not metrics_result:
        return []
    fieldnames = metrics_result.get("fieldnames") or []
    if fieldnames:
        return fieldnames
    rows = _metrics_rows(metrics_result)
    if rows:
        return list(rows[0].keys())
    return []


def _find_metrics_label_field(fieldnames):
    lower_map = {field.lower().strip(): field for field in fieldnames}
    for candidate in ("label", "label_name", "name", "muscle", "structure", "anatomy", "region"):
        if candidate in lower_map:
            return lower_map[candidate]
    for field in fieldnames:
        lowered = field.lower()
        if "label" in lowered or "muscle" in lowered or "anatomy" in lowered:
            return field
    return fieldnames[0] if fieldnames else ""


def _select_metrics_summary_fields(fieldnames, label_field, max_fields=3):
    preferred_tokens = (
        "anatomy",
        "fat",
        "fraction",
        "ff",
        "csa",
        "volume",
        "muscle",
        "area",
        "mean",
        "average",
        "slice",
        "count",
    )
    selected = []
    for token in preferred_tokens:
        for field in fieldnames:
            if field == label_field or field in selected:
                continue
            if token in field.lower():
                selected.append(field)
                if len(selected) >= max_fields:
                    return selected
    for field in fieldnames:
        if field != label_field and field not in selected:
            selected.append(field)
            if len(selected) >= max_fields:
                return selected
    return selected


def _format_metrics_method_subtitle(metrics_result):
    method = _first_non_empty_text(metrics_result.get("method"), mmMetricsMethod)
    requested = _first_non_empty_text(metrics_result.get("requested_method"))
    fallback_reason = _first_non_empty_text(metrics_result.get("fallback_reason"))
    components = metrics_result.get("components")
    if method == "dixon":
        text = "dixon (FF = F/(F+W))"
        if metrics_result.get("fat_water_swap_suspected"):
            text += " [possible fat-water swap]"
        return text
    if method in ("gmm", "kmeans"):
        if components:
            return f"{method} ({components} components)"
        return method
    if fallback_reason:
        target = "dixon" if requested in ("", "auto", "dixon") else requested
        return f"{method} ({target} unavailable: {_format_metrics_fallback_reason(fallback_reason)})"
    return method


def _format_metric_value(value, max_chars=24):
    text = "" if value is None else str(value).strip()
    if not text:
        return ""
    try:
        numeric_value = float(text)
        if np.isfinite(numeric_value):
            text = f"{numeric_value:.4g}"
    except Exception:
        pass
    if len(text) > max_chars:
        return text[: max_chars - 3] + "..."
    return text


def _format_metrics_comment(metrics_result, max_chars=1000):
    rows = _metrics_rows(metrics_result)
    fieldnames = _metrics_fieldnames(metrics_result)
    if not rows:
        return ""

    label_field = _find_metrics_label_field(fieldnames)
    summary_fields = _select_metrics_summary_fields(fieldnames, label_field)
    payload = {
        "v": 1,
        "method": metrics_result.get("method", mmMetricsMethod),
        "region": metrics_result.get("region", ""),
        "labels": metrics_result.get("label_scale", ""),
        "rows": len(rows),
        "csv": os.path.basename(metrics_result.get("csv_path", "")),
        "sample": [],
    }
    fallback_reason = _first_non_empty_text(metrics_result.get("fallback_reason"))
    requested_method = _first_non_empty_text(metrics_result.get("requested_method"))
    if fallback_reason:
        if requested_method:
            payload["req"] = requested_method
        payload["why"] = fallback_reason
    if metrics_result.get("fat_water_swap_suspected"):
        payload["swap"] = True

    for row in rows[:5]:
        entry = {}
        if label_field:
            entry[label_field] = _format_metric_value(row.get(label_field), 32)
        for field in summary_fields:
            entry[field] = _format_metric_value(row.get(field))
        payload["sample"].append(entry)

    while True:
        text = "MMMETRICS " + json.dumps(payload, separators=(",", ":"))
        if len(text) <= max_chars:
            return text
        if payload["sample"]:
            payload["sample"].pop()
            continue
        payload.pop("csv", None)
        text = "MMMETRICS " + json.dumps(payload, separators=(",", ":"))
        if len(text) <= max_chars:
            return text
        return text[: max_chars - 3] + "..."


def _format_metrics_minihead_value(metrics_result, max_chars=3500):
    rows = _metrics_rows(metrics_result)
    fieldnames = _metrics_fieldnames(metrics_result)
    if not rows:
        return ""

    label_field = _find_metrics_label_field(fieldnames)
    summary_fields = _select_metrics_summary_fields(fieldnames, label_field)
    parts = [
        "MuscleMapMetrics v=1",
        f"method={metrics_result.get('method', mmMetricsMethod)}",
        f"region={metrics_result.get('region', '')}",
        f"labels={metrics_result.get('label_scale', '')}",
        f"rows={len(rows)}",
    ]
    fallback_reason = _first_non_empty_text(metrics_result.get("fallback_reason"))
    requested_method = _first_non_empty_text(metrics_result.get("requested_method"))
    if fallback_reason:
        if requested_method:
            parts.append(f"req={requested_method}")
        parts.append(f"why={fallback_reason}")
    if metrics_result.get("fat_water_swap_suspected"):
        parts.append("swap=true")

    for row in rows:
        label = _format_metric_value(row.get(label_field), 32) if label_field else ""
        values = []
        for field in summary_fields:
            value = _format_metric_value(row.get(field))
            if value:
                values.append(f"{field}={value}")
        row_text = label
        if values:
            row_text = f"{row_text}: " + ", ".join(values) if row_text else ", ".join(values)
        if row_text:
            parts.append(row_text)
        text = "; ".join(parts)
        if len(text) > max_chars:
            parts.pop()
            parts.append("truncated=true")
            break

    text = "; ".join(parts)
    if len(text) > max_chars:
        marker = "truncated=true"
        base_parts = parts[:-1] if parts and parts[-1] == marker else parts
        base_text = "; ".join(base_parts)
        suffix = f"; {marker}"
        prefix = base_text[: max(0, max_chars - len(suffix))]
        boundary = prefix.rfind("; ")
        if boundary > 0:
            prefix = prefix[:boundary]
        text = f"{prefix.rstrip('; ')}{suffix}" if prefix else marker

    return _sanitize_minihead_param_value(text[:max_chars])


def _transform_musclemap_label_values(labels):
    labels = np.asarray(labels, dtype=np.int64)
    return 3 * (labels // 10) + (labels % 10)


def _restore_musclemap_label_values(labels):
    labels = np.asarray(labels, dtype=np.int64)
    return 10 * (labels // 3) + (labels % 3)


def _resolve_label_transform(region, requested):
    return bool(requested and region == "wholebody")


def _metrics_segmentation_labels_for_lookup(segmentation_labels, label_transform):
    labels = np.asarray(segmentation_labels, dtype=np.int64)
    if label_transform:
        return _restore_musclemap_label_values(labels)
    return np.array(labels, copy=True)


def _metrics_label_scale_name(label_transform):
    return "original" if label_transform else "native"


def _join_image_comment(prefix, metrics_comment, max_chars=1200):
    prefix = _first_non_empty_text(prefix)
    metrics_comment = _first_non_empty_text(metrics_comment)
    if prefix and metrics_comment:
        text = f"{prefix} | {metrics_comment}"
    else:
        text = prefix or metrics_comment
    if len(text) > max_chars:
        return text[: max_chars - 3] + "..."
    return text


def _mrd_images_to_nifti_array(ordered_images):
    if not ordered_images:
        raise ValueError("Cannot build NIfTI array from empty image sequence")
    stacked = np.stack([img.data for img in ordered_images])
    if stacked.ndim == 5 and stacked.shape[1] == 1 and stacked.shape[2] == 1:
        # [img, 1, 1, y, x] -> [x, y, img]
        return np.asarray(stacked[:, 0, 0, :, :].transpose((2, 1, 0)))
    if stacked.ndim == 5 and stacked.shape[0] == 1 and stacked.shape[1] == 1:
        # [1, 1, z, y, x] -> [x, y, z]
        return np.asarray(stacked[0, 0, :, :, :].transpose((2, 1, 0)))
    if stacked.ndim == 3:
        # [img, y, x] -> [x, y, img]
        return np.asarray(stacked.transpose((2, 1, 0)))
    if stacked.ndim == 4 and stacked.shape[1] == 1:
        # [img, 1, y, x] -> [x, y, img]
        return np.asarray(stacked[:, 0, :, :].transpose((2, 1, 0)))

    data = stacked.transpose((3, 4, 0, 1, 2))
    data = np.squeeze(data)
    if data.ndim == 2:
        return np.asarray(data.T[:, :, None])
    if data.ndim != 3:
        raise ValueError(f"Cannot convert stacked MRD array with shape {stacked.shape} to 3D NIfTI")
    return np.asarray(data.transpose((1, 0, 2)))


def _save_nifti_like(array_xyz, reference_img, output_path, dtype):
    arr = np.asarray(array_xyz)
    if arr.ndim != 3:
        raise ValueError(f"Expected 3D XYZ array for NIfTI save, got shape {arr.shape}")
    if not np.all(np.isfinite(arr)):
        raise ValueError(f"Cannot save non-finite values to NIfTI {output_path}")
    target_dtype = np.dtype(dtype)
    if target_dtype == np.int16:
        i16 = np.iinfo(np.int16)
        arr_min = int(np.min(arr))
        arr_max = int(np.max(arr))
        if arr_min < i16.min or arr_max > i16.max:
            raise ValueError(f"NIfTI data range [{arr_min}, {arr_max}] exceeds int16 range")
    header = reference_img.header.copy()
    header.set_data_dtype(target_dtype)
    nifti_img = nib.Nifti1Image(arr.astype(target_dtype, copy=False), reference_img.affine, header=header)
    try:
        nifti_img.set_qform(reference_img.get_qform(), code=int(reference_img.header["qform_code"]))
        nifti_img.set_sform(reference_img.get_sform(), code=int(reference_img.header["sform_code"]))
    except Exception:
        nifti_img.set_qform(reference_img.affine, code=1)
        nifti_img.set_sform(reference_img.affine, code=1)
    nifti_img.header.set_slope_inter(1.0, 0.0)
    nib.save(nifti_img, output_path)
    return output_path


def _save_metrics_segmentation_nifti(segmentation_data, reference_img, output_path):
    labels = np.asarray(segmentation_data)
    if labels.ndim == 5 and labels.shape[2] == 1 and labels.shape[3] == 1:
        labels = labels[:, :, 0, 0, :]
    elif labels.ndim == 3:
        pass
    elif labels.ndim == 2:
        labels = labels[:, :, None]
    else:
        labels = np.squeeze(labels)
        if labels.ndim == 2:
            labels = labels[:, :, None]
        if labels.ndim != 3:
            raise ValueError(f"Cannot convert segmentation data with shape {labels.shape} to NIfTI")

    labels_nifti = labels.transpose((1, 0, 2))
    return _save_nifti_like(labels_nifti, reference_img, output_path, np.int16)


def _pil_text_size(draw, text, font):
    bbox = draw.textbbox((0, 0), str(text), font=font)
    return bbox[2] - bbox[0], bbox[3] - bbox[1]


def _truncate_text_to_width(draw, text, font, max_width):
    text = _format_metric_value(text, 128)
    if _pil_text_size(draw, text, font)[0] <= max_width:
        return text
    if max_width <= 0:
        return ""
    suffix = "..."
    low = 0
    high = len(text)
    while low < high:
        mid = (low + high + 1) // 2
        candidate = text[:mid] + suffix
        if _pil_text_size(draw, candidate, font)[0] <= max_width:
            low = mid
        else:
            high = mid - 1
    return text[:low] + suffix if low > 0 else suffix


def _chunk_list(values, chunk_size):
    chunk_size = max(1, int(chunk_size))
    return [values[index : index + chunk_size] for index in range(0, len(values), chunk_size)]


def _build_metrics_column_groups(fieldnames, available_width):
    if not fieldnames:
        return []

    label_field = _find_metrics_label_field(fieldnames)
    anatomy_field = next(
        (
            field
            for field in fieldnames
            if field != label_field and field.lower().strip() == "anatomy"
        ),
        "",
    )
    pinned_fields = [field for field in (label_field, anatomy_field) if field]
    min_column_width = 96
    if pinned_fields and len(fieldnames) > len(pinned_fields):
        other_fields = [field for field in fieldnames if field not in pinned_fields]
        pinned_reserved_width = 160 * len(pinned_fields)
        max_other_columns = max(1, int((available_width - pinned_reserved_width) // min_column_width))
        return [pinned_fields + group for group in _chunk_list(other_fields, max_other_columns)]

    max_columns = max(1, int(available_width // min_column_width))
    return _chunk_list(fieldnames, max_columns)


def _orient_metrics_report_page(page_array):
    # Match openreconi2iexample: pre-rotate the synthetic metrics raster so the
    # scanner viewer displays the burned-in table in the intended orientation.
    return np.rot90(np.asarray(page_array), 2).copy()


def _render_metrics_report_pages(metrics_result, width, height, contrast_label=None):
    rows = _metrics_rows(metrics_result)
    fieldnames = _metrics_fieldnames(metrics_result)
    if not rows or not fieldnames:
        return []

    from PIL import Image, ImageDraw, ImageFont

    contrast_label = _first_non_empty_text(
        contrast_label,
        metrics_result.get("contrast_label", ""),
    )
    width = max(int(width), 512)
    height = max(int(height), 512)
    margin = 18
    image_probe = Image.new("L", (width, height), 0)
    draw_probe = ImageDraw.Draw(image_probe)
    font = ImageFont.load_default()
    line_height = max(12, _pil_text_size(draw_probe, "Ag", font)[1] + 6)
    title_line_count = 4
    table_top = margin + title_line_count * line_height + 8
    footer_height = line_height + 6
    available_width = width - (2 * margin)
    available_height = max(line_height * 3, height - table_top - margin - footer_height)
    rows_per_page = max(1, int(available_height // line_height) - 1)
    row_groups = _chunk_list(rows, rows_per_page)
    column_groups = _build_metrics_column_groups(fieldnames, available_width)
    total_pages = max(1, len(row_groups) * len(column_groups))
    pages = []
    page_number = 0

    title_heading = (
        f"MuscleMap Metrics ({contrast_label})"
        if contrast_label
        else "MuscleMap Metrics"
    )
    method_region_parts = [
        f"Method: {_format_metrics_method_subtitle(metrics_result)}",
        f"Region: {metrics_result.get('region', '')}",
    ]
    if contrast_label:
        method_region_parts.append(f"Contrast: {contrast_label}")
    method_region_parts.append(f"Rows: {len(rows)}")
    method_region_line = "    ".join(method_region_parts)

    for row_group_index, row_group in enumerate(row_groups):
        row_start = row_group_index * rows_per_page
        for column_group_index, column_group in enumerate(column_groups):
            page_number += 1
            image = Image.new("L", (width, height), 0)
            draw = ImageDraw.Draw(image)

            title_lines = [
                title_heading,
                method_region_line,
                f"CSV: {os.path.basename(metrics_result.get('csv_path', ''))}",
                f"Page {page_number}/{total_pages}    Rows {row_start + 1}-{row_start + len(row_group)}    Column group {column_group_index + 1}/{len(column_groups)}",
            ]
            y = margin
            for title_line in title_lines:
                draw.text((margin, y), _truncate_text_to_width(draw, title_line, font, available_width), fill=255, font=font)
                y += line_height

            column_width = max(1, int(available_width // len(column_group)))
            y = table_top
            x = margin
            for field in column_group:
                draw.text((x, y), _truncate_text_to_width(draw, field, font, column_width - 6), fill=255, font=font)
                x += column_width
            y += line_height
            draw.line((margin, y - 2, width - margin, y - 2), fill=120)

            for row in row_group:
                x = margin
                for field in column_group:
                    draw.text(
                        (x, y),
                        _truncate_text_to_width(draw, row.get(field, ""), font, column_width - 6),
                        fill=220,
                        font=font,
                    )
                    x += column_width
                y += line_height

            page_array = np.asarray(image, dtype=np.uint16) * 16
            page_array = _orient_metrics_report_page(page_array)
            pages.append(page_array)

    return pages


def _build_metrics_report_images(
    metrics_result,
    source_headers,
    source_meta,
    metrics_series_index,
    source_series_identity,
    source_type_token,
    metrics_comment,
    metrics_minihead_text,
    include_minihead_metrics,
    report_spacing,
):
    rows = _metrics_rows(metrics_result)
    if not rows or not source_headers:
        return []

    base_header = copy.deepcopy(source_headers[0])
    base_meta = _copy_meta(source_meta[0]) if source_meta else ismrmrd.Meta()
    source_matrix = np.array(base_header.matrix_size[:], dtype=float)
    source_width = int(source_matrix[0]) if source_matrix.size > 0 and source_matrix[0] > 0 else 512
    source_height = int(source_matrix[1]) if source_matrix.size > 1 and source_matrix[1] > 0 else 512
    report_width = max(source_width, 768)
    report_height = max(source_height, 768)

    source_contrast_label = _format_dixon_image_label(source_type_token)
    try:
        report_pages = _render_metrics_report_pages(
            metrics_result,
            report_width,
            report_height,
            contrast_label=source_contrast_label,
        )
    except Exception:
        logging.warning("Failed to render MuscleMap metrics report images:\n%s", traceback.format_exc())
        return []

    if not report_pages:
        return []

    # Metrics pages are synthetic scanner table images; use the same canonical
    # explicit-volume geometry as openreconi2iexample instead of source spacing.
    report_spacing = 1.0
    metrics_suffix = (
        f"Musclemap_{source_contrast_label}_Metrics"
        if source_contrast_label
        else "Musclemap_Metrics"
    )
    report_series_description = (
        f"{source_series_identity['series_description']}_{metrics_suffix}"
        if source_series_identity["series_description"]
        else metrics_suffix
    )
    report_identity = _build_derived_series_identity(
        source_series_identity,
        series_description=report_series_description,
        sequence_description=report_series_description,
        grouping_suffix=metrics_suffix,
        derived_series_index=metrics_series_index,
        derived_kind="metrics",
    )
    page_arrays = [np.asarray(page_array, dtype=np.uint16) for page_array in report_pages]
    first_page_shape = tuple(page_arrays[0].shape)
    if any(tuple(page_array.shape) != first_page_shape for page_array in page_arrays):
        logging.warning(
            "Failed to build MuscleMap metrics report image because page shapes differ: %s",
            [tuple(page_array.shape) for page_array in page_arrays],
        )
        return []

    page_height = int(first_page_shape[0])
    page_width = int(first_page_shape[1])
    page_count = len(page_arrays)
    report_volume = np.stack(page_arrays, axis=0)
    report_image = ismrmrd.Image.from_array(report_volume.astype(np.uint16, copy=False), transpose=False)
    report_header = copy.deepcopy(base_header)
    report_header.data_type = report_image.data_type
    _set_header_sequence_field(report_header, "matrix_size", [page_width, page_height, page_count])
    _set_header_sequence_field(
        report_header,
        "field_of_view",
        [float(page_width), float(page_height), report_spacing * page_count],
    )
    _set_header_sequence_field(report_header, "position", [0.0, 0.0, 0.0])
    _set_header_sequence_field(report_header, "read_dir", [1.0, 0.0, 0.0])
    _set_header_sequence_field(report_header, "phase_dir", [0.0, 1.0, 0.0])
    _set_header_sequence_field(report_header, "slice_dir", [0.0, 0.0, 1.0])
    report_image.setHead(report_header)

    extra_meta = {
        "Keep_image_geometry": "0",
        "partition_count": "1",
        "slice_count": str(page_count),
        "NumberOfSlices": str(page_count),
        "ImagesInAcquisition": str(page_count),
        "WindowCenter": "2040",
        "WindowWidth": "4080",
        "MetricsRows": str(len(rows)),
        "MetricsMethod": str(metrics_result.get("method", mmMetricsMethod)),
    }
    fallback_reason = _first_non_empty_text(metrics_result.get("fallback_reason"))
    if fallback_reason:
        extra_meta["MetricsFallbackReason"] = fallback_reason
    if source_contrast_label:
        extra_meta["MetricsContrast"] = source_contrast_label
    extra_meta.update(_explicit_header_geometry_meta(report_header))
    report_image = _stamp_output_image(
        report_image,
        report_header,
        base_meta,
        report_identity,
        metrics_series_index,
        0,
        "METRICS",
        ["PYTHON", "OPENRECON_METRICS"],
        data_role="Segmentation",
        image_comment=metrics_comment,
        source_type_token=source_type_token,
        patch_minihead=False,
        extra_meta=extra_meta,
    )

    logging.info(
        "Created MuscleMap metrics explicit-volume report image with %d page(s) in image_series_index=%d",
        page_count,
        metrics_series_index,
    )
    return [report_image]


def _is_likely_mm_segment_oom(exc, output_text):
    if exc.returncode in (-9, 9, 137):
        return True

    message = f"{exc}\n{output_text or ''}".lower()
    oom_tokens = (
        "out of memory",
        "cuda error: out of memory",
        "cannot allocate memory",
        "can't allocate memory",
        "bad alloc",
        "sigkill",
    )
    return any(token in message for token in oom_tokens)


def _build_mm_segment_retry_chunks(chunksize, image_depth, output_text):
    if image_depth < 1:
        return []

    parsed_chunksize = _parse_mm_segment_chunksize(chunksize)
    attempted_chunk = _extract_mm_segment_chunk_size(output_text)
    if attempted_chunk is None and isinstance(parsed_chunksize, int):
        attempted_chunk = parsed_chunksize
    if attempted_chunk is None:
        attempted_chunk = min(int(image_depth), 32)

    attempted_chunk = max(1, min(int(image_depth), int(attempted_chunk)))
    candidates = []
    next_chunk = attempted_chunk
    while next_chunk > 1:
        next_chunk = max(1, next_chunk // 2)
        if next_chunk not in candidates:
            candidates.append(next_chunk)
        if next_chunk == 1:
            break
    return candidates


_mm_segment_help_text = None


def _get_mm_segment_help_text():
    global _mm_segment_help_text
    if _mm_segment_help_text is not None:
        return _mm_segment_help_text

    try:
        result = subprocess.run(
            ["mm_segment", "--help"],
            check=False,
            capture_output=True,
            text=True,
        )
        _mm_segment_help_text = "\n".join(
            part for part in (result.stdout, result.stderr) if part
        )
    except Exception:
        logging.warning("Unable to inspect mm_segment --help; assuming current CLI supports chunk options")
        _mm_segment_help_text = ""

    return _mm_segment_help_text


def _mm_segment_supports_option(*option_names):
    help_text = _get_mm_segment_help_text()
    if not help_text:
        return True
    return any(option_name in help_text for option_name in option_names)


def _build_mm_segment_command(
    bodyregion,
    chunksize,
    spatialoverlap,
    *,
    input_path=None,
    output_dir=None,
):
    resolved_input_path = input_path or mmSegmentInputPath
    command = [
        "mm_segment",
        "-i", resolved_input_path,
        "-r", bodyregion,
        "--model_version", _resolve_musclemap_model_version(bodyregion),
    ]

    if output_dir and _mm_segment_supports_option("-o", "--output_dir"):
        command.extend(["-o", output_dir])

    if _mm_segment_supports_option("-c", "--chunksize"):
        command.extend(["-c", str(chunksize)])
    else:
        logging.warning("Installed mm_segment does not advertise -c/--chunksize; omitting chunk size option")

    if _mm_segment_supports_option("-s", "--spatialoverlap"):
        command.extend(["-s", str(spatialoverlap)])
    else:
        logging.warning("Installed mm_segment does not advertise -s/--spatialoverlap; omitting spatial overlap option")

    command.extend(["-g", "Y"])
    return command


def _run_mm_segment(
    bodyregion,
    chunksize,
    spatialoverlap,
    image_depth,
    *,
    input_path=None,
    output_path=None,
):
    resolved_input_path = input_path or mmSegmentInputPath
    resolved_output_path = output_path or mmSegmentOutputPath
    output_dir = os.path.dirname(resolved_output_path) or "/tmp"
    attempt_chunks = [chunksize]
    seen_chunks = set()

    while attempt_chunks:
        current_chunksize = attempt_chunks.pop(0)
        chunk_label = str(current_chunksize)
        if chunk_label in seen_chunks:
            continue
        seen_chunks.add(chunk_label)

        mm_segment_cmd = _build_mm_segment_command(
            bodyregion,
            chunk_label,
            spatialoverlap,
            input_path=resolved_input_path,
            output_dir=output_dir,
        )

        if os.path.exists(resolved_output_path):
            os.remove(resolved_output_path)

        logging.info("Running command: %s", " ".join(mm_segment_cmd))

        try:
            # Pin cwd and -o so mm_segment's output path resolution is
            # independent of the container WORKDIR and safe when /opt is
            # read-only.
            mm_segment_result = subprocess.run(
                mm_segment_cmd,
                check=True,
                capture_output=True,
                text=True,
                cwd=output_dir,
            )
        except subprocess.CalledProcessError as exc:
            combined_output = "\n".join(
                part for part in (exc.stdout, exc.stderr) if part
            )
            _log_mm_segment_output(combined_output, logging.warning)

            if not _is_likely_mm_segment_oom(exc, combined_output):
                raise

            retry_chunks = [
                candidate
                for candidate in _build_mm_segment_retry_chunks(
                    current_chunksize,
                    image_depth,
                    combined_output,
                )
                if str(candidate) not in seen_chunks
            ]
            if not retry_chunks:
                raise

            logging.warning(
                "mm_segment exited with return code %s, likely due to memory pressure. "
                "Retrying with smaller chunk size(s): %s",
                exc.returncode,
                ", ".join(str(candidate) for candidate in retry_chunks),
            )
            attempt_chunks = retry_chunks + attempt_chunks
            continue

        combined_output = "\n".join(
            part for part in (mm_segment_result.stdout, mm_segment_result.stderr) if part
        )
        _log_mm_segment_output(combined_output)

        if not os.path.exists(resolved_output_path):
            raise FileNotFoundError(
                f"mm_segment finished without creating the expected output: {resolved_output_path}"
            )
        return resolved_output_path

    raise RuntimeError("mm_segment did not complete successfully")


def _build_native_ff_compose_images(
    label_data,
    source_headers,
    output_slice_records,
    slice_axis,
    carriers,
    image_comment,
    metrics_text=None,
    display_identity=None,
):
    """Build Fat-Fraction carrier images with replaced segmentation pixel data.

    The genuine Fat-Fraction images are reused as carriers so the ICE side assigns
    them the same configurator-owned ComposingGroup as a real FF pass-through.
    Pixel data is swapped for the per-slice segmentation labels, while display
    names are patched to MuscleMap. Carriers are matched to this station by
    measurement UID and to each output slice by nearest projected position.
    Returns None (caller falls back to the non-composing output) when no usable
    carrier set is available.
    """
    carriers = [carrier for carrier in (carriers or [])]
    if not carriers:
        return None

    station_uids = {
        int(getattr(header, "measurement_uid", 0)) for header in source_headers
    }
    station_carriers = [
        carrier
        for carrier in carriers
        if int(getattr(carrier.getHead(), "measurement_uid", 0)) in station_uids
    ]
    if not station_carriers:
        # measurement_uid did not line up (e.g. single-station data); use the
        # whole pool and rely on position matching.
        station_carriers = carriers

    seg_positions = [record["projected_position"] for record in output_slice_records]
    matched = _match_ff_carriers_to_segmentation(seg_positions, station_carriers, slice_axis)
    matched_count = sum(1 for carrier in matched if carrier is not None)
    if matched_count != len(seg_positions):
        logging.warning(
            "compose_segmentation=native: matched only %d Fat-Fraction carrier(s) to %d "
            "segmentation slice(s); cannot build a complete carrier series",
            matched_count,
            len(seg_positions),
        )
        return None

    images = []
    for output_index in range(label_data.shape[-1]):
        carrier = matched[output_index]
        # [y, x, 1, 1] -> [cha, z, y, x], mirroring the restamp output layout.
        label_slice = label_data[..., output_index].transpose((3, 2, 0, 1))
        carrier_data = np.asarray(carrier.data)
        if tuple(label_slice.shape[-2:]) != tuple(carrier_data.shape[-2:]):
            logging.warning(
                "compose_segmentation=native: segmentation slice %d in-plane shape %s does "
                "not match Fat-Fraction carrier shape %s; cannot reuse carrier",
                output_index,
                tuple(label_slice.shape[-2:]),
                tuple(carrier_data.shape[-2:]),
            )
            return None

        out_image = ismrmrd.Image.from_array(label_slice, transpose=False)
        out_header = copy.deepcopy(carrier.getHead())
        out_header.data_type = out_image.data_type
        out_image.setHead(out_header)
        out_image.image_series_index = int(getattr(out_header, "image_series_index", 0))

        # Reuse the routing-critical Fat-Fraction identity; only mark the image,
        # refresh the comment, and patch display names so the resulting composed
        # series is scanner-visible as MuscleMap rather than the source 2ptFF.
        meta_obj = _copy_meta(ismrmrd.Meta.deserialize(carrier.attribute_string))
        if "LUTFileName" in meta_obj:
            del meta_obj["LUTFileName"]
        _patch_native_ff_compose_display_identity(
            meta_obj,
            display_identity,
            metrics_text=metrics_text,
        )
        _set_meta_scalar(meta_obj, composeNativeFfMarkerMetaKey, 1)
        meta_obj["Keep_image_geometry"] = 1
        if image_comment:
            meta_obj["ImageComment"] = image_comment
            meta_obj["ImageComments"] = image_comment
        if metrics_text:
            meta_obj["MuscleMapMetrics"] = metrics_text
        out_image.attribute_string = meta_obj.serialize()
        images.append(out_image)

    return images


def _patch_native_ff_compose_display_identity(meta_obj, display_identity, metrics_text=None):
    if not display_identity and not metrics_text:
        return

    series_description = ""
    sequence_description = ""
    sequence_description_additional = ""
    series_grouping = ""
    if display_identity:
        series_description = _first_non_empty_text(
            display_identity.get("series_description"),
            muscleMapDisplayLabel,
        )
        sequence_description = _first_non_empty_text(
            display_identity.get("sequence_description"),
            series_description,
        )
        sequence_description_additional = _first_non_empty_text(
            display_identity.get("sequence_description_additional"),
        )
        series_grouping = _first_non_empty_text(
            display_identity.get("grouping"),
            series_description,
        )

        for key, value in (
            ("SeriesDescription", series_description),
            ("SequenceDescription", sequence_description),
            ("ProtocolName", sequence_description),
            ("SeriesNumberRangeNameUID", series_grouping),
            ("SequenceDescriptionAdditional", sequence_description_additional),
        ):
            if value:
                meta_obj[key] = value

    minihead_text = _decode_ice_minihead(meta_obj)
    if not minihead_text:
        return

    minihead_text, changed = _strip_derived_lut_minihead(minihead_text)
    for key, value in (
        ("SeriesDescription", series_description),
        ("SequenceDescription", sequence_description),
        ("ProtocolName", sequence_description),
        ("SeriesNumberRangeNameUID", series_grouping),
        ("SequenceDescriptionAdditional", sequence_description_additional),
    ):
        if not value:
            continue
        minihead_text, did_change = _replace_or_append_minihead_string_param(
            minihead_text,
            key,
            value,
        )
        changed = changed or did_change

    if metrics_text:
        minihead_text, did_change = _replace_or_append_minihead_string_param(
            minihead_text,
            "MuscleMapMetrics",
            metrics_text,
        )
        changed = changed or did_change

    if changed:
        meta_obj["IceMiniHead"] = _encode_ice_minihead(minihead_text)


def process_image(
    imgGroup,
    connection,
    config,
    metadata,
    derived_series_allocator=None,
    compose_native_ff_carriers=None,
    dixon_companion_groups=None,
):
    if len(imgGroup) == 0:
        return []
    with tempfile.TemporaryDirectory(prefix="musclemap-", dir="/tmp") as work_dir:
        return _process_image_in_workspace(
            imgGroup,
            connection,
            config,
            metadata,
            work_dir=work_dir,
            derived_series_allocator=derived_series_allocator,
            compose_native_ff_carriers=compose_native_ff_carriers,
            dixon_companion_groups=dixon_companion_groups,
        )


def _process_image_in_workspace(
    imgGroup,
    connection,
    config,
    metadata,
    *,
    work_dir,
    derived_series_allocator=None,
    compose_native_ff_carriers=None,
    dixon_companion_groups=None,
):
    if derived_series_allocator is None:
        logging.warning(
            "No connection-level series allocator supplied; building fallback allocator from this image group only"
        )
        derived_series_allocator = _build_connection_series_allocator(imgGroup)

    segment_input_path = os.path.join(work_dir, mmSegmentInputFilename)
    segment_output_path = os.path.join(work_dir, mmSegmentOutputFilename)
    metrics_segmentation_target_path = os.path.join(work_dir, mmMetricsSegmentationFilename)

    segmentation_colormap = _as_config_bool(
        mrdhelper.get_json_config_param(config, 'segmentationcolormap', default=False, type='bool')
    )
    if segmentation_colormap:
        logging.warning(
            "Ignoring legacy segmentationcolormap=True: scanner LUTFileName palettes "
            "produce PALETTE COLOR Enhanced MR DICOMs without RGB LUT data that View&Go cannot open"
        )
    compose_mode = _resolve_compose_segmentation_mode(config)
    compose_segmentation = compose_mode == "restamp"
    logging.info("composesegmentation mode resolved to %s", compose_mode)
    metrics_output_config = _resolve_metrics_output_config(config)
    compute_metrics = metrics_output_config["compute_metrics"]
    metrics_burn_series = metrics_output_config["metrics_burn_series"]
    metrics_in_comments = metrics_output_config["metrics_in_comments"]
    metrics_in_minihead = metrics_output_config["metrics_in_minihead"]
    requested_metrics_method = _resolve_metrics_method(config)
    logging.info(
        "MuscleMap metrics config: mode=%s computemetrics=%s legacy_flag=%s burnseries=%s comments=%s minihead=%s requested_method=%s",
        metrics_output_config["mode"],
        compute_metrics,
        metrics_output_config["legacy_compute_metrics_flag"],
        metrics_burn_series,
        metrics_in_comments,
        metrics_in_minihead,
        requested_metrics_method,
    )

    # Determine the source image type (e.g. "Water", "Fat", "In_Phase", …)
    # from the first image's metadata so the segmentation output is named accordingly.
    _first_meta = ismrmrd.Meta.deserialize(imgGroup[0].attribute_string)
    source_volume_key = _build_image_volume_key(imgGroup[0])
    source_minihead = _decode_ice_minihead(_first_meta)
    _source_type_value = _resolve_source_dixon_image_type_token(_first_meta, source_minihead)
    source_dixon_type = _canonical_dixon_image_type(_source_type_value)
    source_image_type_value3 = _first_non_empty_text(
        _get_dicom_image_type_value(_first_meta, 2),
        _get_meta_text(_first_meta, "ImageTypeValue3"),
        _extract_minihead_string_value(source_minihead, "ImageTypeValue3"),
    )
    is_dixon_source = _is_dixon_scan(
        source_image_type_value3,
        source_dixon_type,
        is_dixon_derived_map=_is_dixon_derived_non_anatomical_image(_first_meta),
    )
    source_contrast_label = _format_dixon_image_label(_source_type_value)
    source_image_label = _build_segmentation_image_label(_source_type_value)
    if not source_minihead:
        logging.info(
            "Source images carry no IceMiniHead; minihead patching and "
            "metricsinminihead injection will be no-ops for this volume"
        )
    source_series_identity = _resolve_source_series_identity(_first_meta, source_minihead)
    logging.info(
        "Source image type for segmentation naming: raw=%s contrast_label=%s display_label=%s",
        _source_type_value or "N/A",
        source_contrast_label or "N/A",
        source_image_label,
    )
    logging.info(
        "Source segmentation parent identity: volume_key=%s series_description=%s -> %s sequence=%s -> %s grouping=%s -> %s source_series_uid=%s",
        source_volume_key,
        source_series_identity["raw_series_description"] or "N/A",
        source_series_identity["series_description"] or "N/A",
        source_series_identity["raw_parent_sequence"] or "N/A",
        source_series_identity["parent_sequence"] or "N/A",
        source_series_identity["raw_parent_grouping"] or "N/A",
        source_series_identity["parent_grouping"] or "N/A",
        source_series_identity["series_instance_uid"] or "N/A",
    )

    # Create folder, if necessary
    if not os.path.exists(debugFolder):
        os.makedirs(debugFolder)
        logging.debug("Created folder " + debugFolder + " for debug output files")


    # Note: The MRD Image class stores data as [cha z y x]

    unsorted_head = [img.getHead() for img in imgGroup]
    unsorted_meta = [ismrmrd.Meta.deserialize(img.attribute_string) for img in imgGroup]
    slice_sort_indices, slice_axis, _ = _slice_sort_indices(unsorted_head)
    _log_slice_order_checkpoint(
        "incoming",
        unsorted_head,
        metas=unsorted_meta,
        slice_axis=slice_axis,
    )
    _log_slice_geometry(
        "Incoming segmentation source",
        unsorted_head,
        slice_axis=slice_axis,
    )
    _log_slice_sort_mapping(slice_sort_indices)

    ordered_img_group = [imgGroup[index] for index in slice_sort_indices]

    # Extract sorted headers/meta and convert image data to NIfTI [x, y, z]
    head = [unsorted_head[index] for index in slice_sort_indices]
    meta = [unsorted_meta[index] for index in slice_sort_indices]

    _log_slice_order_checkpoint(
        "sorted_for_nifti",
        head,
        metas=meta,
        input_indices=slice_sort_indices,
        slice_axis=slice_axis,
    )
    _log_slice_geometry(
        "Sorted segmentation source",
        head,
        input_indices=slice_sort_indices,
        slice_axis=slice_axis,
    )

    matrix = np.array(head[0].matrix_size[:])

    #adjust the matrix size to the full 3D volume, it should be as many slices as in length(imgGroup)
    if matrix[2] != len(ordered_img_group):
        matrix[2] = len(ordered_img_group)    

    fov = np.array(head[0].field_of_view[:])

    #we also need to adjust fov z to be slice thickness * number of slices
    slice_thickness = fov[2]
    measured_slice_spacing = _estimate_slice_spacing(head, slice_axis=slice_axis)
    if measured_slice_spacing is not None:
        if abs(float(measured_slice_spacing) - float(slice_thickness)) > 0.05:
            logging.warning(
                "MRD slice thickness %.6f differs from measured slice spacing %.6f; "
                "using measured spacing for NIfTI affine",
                float(slice_thickness),
                float(measured_slice_spacing),
            )
        fov[2] = measured_slice_spacing * len(ordered_img_group)
    else:
        fov[2] = slice_thickness * len(ordered_img_group)

    voxelsize = fov/matrix
    _log_affine_slice_consistency(head, voxelsize)

    print("matrix:")
    print(matrix)
    print("fov:")
    print(fov)
    print("voxelsize:") 
    print(voxelsize)

    # Convert data to NIfTI [x, y, z] via the shared helper used by companions.
    data_nifti = _mrd_images_to_nifti_array(ordered_img_group)
    target_y = int(data_nifti.shape[1])
    target_x = int(data_nifti.shape[0])
    crop_size = (len(ordered_img_group), 1, 1, target_y, target_x)

    # convert data to nifti using nibabel
    affine = compute_nifti_affine(head[0], voxelsize, slice_axis=slice_axis)
    print("affine matrix:")
    print(affine)
    print("shape before saving nifti and running mm_segment:")
    print(data_nifti.shape)

    # Store segmentation input as int16 for mm_segment compatibility.
    i16 = np.iinfo(np.int16)
    data_min = np.min(data_nifti)
    data_max = np.max(data_nifti)
    if data_min < i16.min or data_max > i16.max:
        raise ValueError(f"Input image values [{data_min}, {data_max}] exceed int16 range")
    data_nifti = data_nifti.astype(np.int16, copy=False)
    new_img = nib.nifti1.Nifti1Image(data_nifti, affine)

    # Set scanner-like header fields explicitly (nib defaults are not suitable here).
    header = new_img.header
    header.set_data_dtype(np.int16)
    header.set_dim_info(freq=1, phase=0, slice=2)
    header.set_xyzt_units(xyz='mm', t='sec')

    te = _get_first_sequence_param(metadata, "TE")
    if te is None:
        te = _get_first_meta_float(meta[0], ["EchoTime", "TE"])
    tr = _get_first_sequence_param(metadata, "TR")
    if te is not None and te < 1.0:
        te = te * 1000.0  # seconds -> ms
    if tr is None:
        tr = 0.00368
    elif tr > 1.0:
        tr = tr / 1000.0  # ms -> sec
    header["pixdim"][4] = float(tr)
    header["pixdim"][5] = 0.0
    header["pixdim"][6] = 0.0
    header["pixdim"][7] = 0.0

    acq_time_str = _format_acq_time_from_stamp(head[0].acquisition_time_stamp)
    phase_num = int(getattr(head[0], "phase", 0)) + 1
    desc_parts = []
    if te is not None:
        desc_parts.append(f"TE={te:g}")
    if acq_time_str:
        desc_parts.append(f"Time={acq_time_str}")
    desc_parts.append(f"phase={phase_num}")
    header["descrip"] = ";".join(desc_parts)
    header["aux_file"] = "Not for diagnostic use"
    header.set_slope_inter(1.0, 0.0)

    new_img.set_qform(affine, code=1)
    new_img.set_sform(affine, code=1)

    nib.save(new_img, segment_input_path)
    _log_slice_order_checkpoint(
        "nifti_written",
        head,
        metas=meta,
        input_indices=slice_sort_indices,
        slice_axis=slice_axis,
        extra={
            "nifti_path": segment_input_path,
            "nifti_shape": list(data_nifti.shape),
            "nifti_dtype": str(data_nifti.dtype),
        },
    )

    # Extract UI parameters from JSON config
    bodyregion = mrdhelper.get_json_config_param(config, 'bodyregion', default='wholebody', type='str')
    configured_metrics_region = mrdhelper.get_json_config_param(config, 'metricsregion', default='', type='str')
    if configured_metrics_region and configured_metrics_region != bodyregion:
        logging.warning(
            "Ignoring legacy metricsregion=%s; metrics must use segmentation bodyregion=%s",
            configured_metrics_region,
            bodyregion,
        )
    metrics_region = bodyregion
    chunksize = mrdhelper.get_json_config_param(config, 'chunksize', default='auto', type='str')
    spatialoverlap = mrdhelper.get_json_config_param(config, 'spatialoverlap', default=50, type='int')
    
    logging.info(
        "mm_segment parameters: bodyregion=%s, chunksize=%s, spatialoverlap=%s, metrics_region=%s",
        bodyregion,
        chunksize,
        spatialoverlap,
        metrics_region,
    )
    
    DEBUG=False
    if DEBUG:
        logging.info("DEBUG mode: Skipping actual mm_segment execution and creating dummy output.")
        subprocess.run(f"cp /buildhostdirectory/input_dseg.nii.gz {segment_output_path}", shell=True, check=True)
    else:
        _run_mm_segment(
            bodyregion=bodyregion,
            chunksize=chunksize,
            spatialoverlap=spatialoverlap,
            image_depth=int(data_nifti.shape[2]),
            input_path=segment_input_path,
            output_path=segment_output_path,
        )

    img = nib.load(segment_output_path)
    _log_slice_order_checkpoint(
        "segmentation_loaded",
        head,
        metas=meta,
        input_indices=slice_sort_indices,
        slice_axis=slice_axis,
        extra={
            "segmentation_path": segment_output_path,
            "segmentation_shape": list(img.shape),
            "segmentation_dtype": str(img.get_data_dtype()),
        },
    )

    metrics_result = None
    metrics_comment = ""
    metrics_minihead_text = ""

    # Keep on-disk label values to avoid float conversion/rescaling artifacts.
    data = np.asarray(img.dataobj)

    unique_preview = np.unique(data)
    logging.info(
        "Loaded segmented labels: dtype=%s, range=[%s, %s], unique_count=%d",
        data.dtype,
        np.min(data),
        np.max(data),
        unique_preview.size,
    )
    logging.info("Segmented labels preview (first 50): %s", unique_preview[:50])

    if np.issubdtype(data.dtype, np.floating):
        rounded = np.rint(data)
        if not np.allclose(data, rounded, atol=1e-3):
            raise ValueError("Segmented labels are not integer-valued; refusing to cast.")
        data = rounded

    data = data.astype(np.int64, copy=False)

    # Whole-body labels encode center/left/right in the final digit. Regional
    # models use dense class IDs and must remain on their native label scale.
    if bodyregion == "wholebody":
        bad_labels = np.unique(data[(data != 0) & ((data % 10) > 2)])
        if bad_labels.size > 0:
            raise ValueError(f"Unexpected labels detected (first 20): {bad_labels[:20].tolist()}")

    print("maximum value in segmented data:")
    print(np.max(data))

    # Reformat data
    print("shape after loading with nibabel")
    print(data.shape)

    if data.ndim == 2:
        data = data[:, :, None]

    # Bring [x, y, z] back to [y, x, z].
    if data.ndim >= 3:
        data = data.transpose((1, 0, 2))

    data = data[..., None, None]
    data = data.transpose((0, 1, 4, 3, 2))

    print("shape after applying transpose")
    print(data.shape)

    # compare size of data to crop_size, if not identical do a center crop
    print("crop_size:")
    print(crop_size)

    print("data shape before crop:")
    print(data.shape)
    
    # crop_size is [img, cha, z, y, x]
    # data is [y, x, 1, 1, img]
    if data.shape[0] != crop_size[3] or data.shape[1] != crop_size[4]:
        crop_y = int((data.shape[0] - crop_size[3]) / 2)
        crop_x = int((data.shape[1] - crop_size[4]) / 2)
        data = data[crop_y : crop_y + crop_size[3], crop_x : crop_x + crop_size[4], ...]

    print("data shape after crop:")
    print(data.shape)

    label_transform_requested = _as_config_bool(
        mrdhelper.get_json_config_param(config, 'labeltransform', default=True, type='bool')
    )
    label_transform = _resolve_label_transform(bodyregion, label_transform_requested)
    logging.info(
        "labeltransform requested=%s resolved=%s for bodyregion=%s",
        label_transform_requested,
        label_transform,
        bodyregion,
    )

    if label_transform:
        logging.info("Applying label transformation: 3 * (label_in // 10) + (label_in % 10)")
        data = _transform_musclemap_label_values(data)
        logging.info(f"Label transformation complete. New data range: [{data.min()}, {data.max()}]")

    if compute_metrics and (metrics_burn_series or metrics_in_comments or metrics_in_minihead):
        try:
            fat_quant_plan = _plan_fat_quantification(
                requested_metrics_method,
                source_dixon_type,
                is_dixon_source,
                head,
                ordered_img_group,
                meta,
                dixon_companion_groups,
            )
            _log_json_event(
                "MUSCLEMAP_FAT_QUANT_PAIRING",
                {
                    "source_volume_key": list(source_volume_key),
                    "source_measurement_uid": int(getattr(head[0], "measurement_uid", 0)),
                    "source_dixon_type": source_dixon_type or "N/A",
                    "is_dixon_source": bool(is_dixon_source),
                    "requested_method": fat_quant_plan["requested"],
                    "effective_method": fat_quant_plan["method"] or "skipped",
                    "fallback_reason": fat_quant_plan["fallback_reason"] or "",
                    "diagnostics": fat_quant_plan["diagnostics"],
                },
            )
            metrics_segmentation_labels = _metrics_segmentation_labels_for_lookup(
                data,
                label_transform,
            )
            metrics_segmentation_path = _save_metrics_segmentation_nifti(
                metrics_segmentation_labels,
                new_img,
                metrics_segmentation_target_path,
            )
            metrics_region_for_run = metrics_region
            expected_seg_shape = (
                int(metrics_segmentation_labels.shape[1]),
                int(metrics_segmentation_labels.shape[0]),
                int(metrics_segmentation_labels.shape[-1]),
            )
            logging.info(
                "Running MuscleMap metrics (requested=%s, effective=%s, fallback=%s) on %s labels saved to %s",
                fat_quant_plan["requested"],
                fat_quant_plan["method"] or "skipped",
                fat_quant_plan["fallback_reason"] or "none",
                _metrics_label_scale_name(label_transform),
                metrics_segmentation_path,
            )
            metrics_result = _run_fat_quantification(
                plan=fat_quant_plan,
                region=metrics_region_for_run,
                segmentation_path=metrics_segmentation_path,
                reference_img=new_img,
                source_image_path=segment_input_path,
                work_dir=work_dir,
                expected_seg_shape=expected_seg_shape,
            )
            if metrics_result is not None:
                metrics_result["region"] = metrics_region
                metrics_result["label_scale"] = _metrics_label_scale_name(label_transform)
                metrics_result["output_label_scale"] = "transformed" if label_transform else "native"
                metrics_comment = _format_metrics_comment(metrics_result)
                metrics_minihead_text = _format_metrics_minihead_value(metrics_result)
        except subprocess.CalledProcessError as exc:
            combined_output = "\n".join(
                part for part in (exc.stdout, exc.stderr) if part
            )
            _log_mm_extract_metrics_output(combined_output, logging.warning)
            logging.warning(
                "MuscleMap metrics extraction failed with return code %s; "
                "segmentation output will still be returned",
                exc.returncode,
            )
            metrics_result = None
        except Exception:
            logging.warning(
                "MuscleMap metrics extraction failed; segmentation output will still be returned:\n%s",
                traceback.format_exc(),
            )
            metrics_result = None
    elif compute_metrics:
        logging.info("MuscleMap metrics computation is enabled but no metrics output path is enabled; skipping")
    else:
        logging.info("MuscleMap metrics computation disabled")


    print("maximum value in segmented data before sending out:")
    maxVal =  np.max(data)      
    print(maxVal)

    currentSeries = 0

    # Re-slice back into 2D images
    imagesOut = [None] * data.shape[-1]

    print("data.shape before creating output images:")
    print(data.shape)

    print("checking data type of data:")
    print(data.dtype)

    # check if data type is int16_t and if not convert it
    if data.dtype != np.int16:
        i16 = np.iinfo(np.int16)
        data_min = int(np.min(data))
        data_max = int(np.max(data))
        if data_min < i16.min or data_max > i16.max:
            raise ValueError(f"Segmented labels [{data_min}, {data_max}] exceed int16 range")
        logging.info(f"Converting segmented data from {data.dtype} to int16")
        data = data.astype(np.int16, copy=False)

    print("checking data type of final data:")
    print(data.dtype)

    print("header length - should be as many as images:")
    print(len(head))

    if data.shape[-1] != len(head):
        raise ValueError(
            f"Segmented slice count ({data.shape[-1]}) does not match source header count ({len(head)})"
        )

    _, output_slice_records = _log_slice_geometry(
        "Segmentation output header order",
        head,
        input_indices=slice_sort_indices,
        slice_axis=slice_axis,
    )
    source_series_indices = [
        int(getattr(image_header, "image_series_index", 0))
        for image_header in head
    ]
    segmentation_series_index = derived_series_allocator.allocate("MUSCLEMAP")
    segmentation_identity = _build_derived_series_identity(
        source_series_identity,
        series_description=muscleMapDisplayLabel,
        sequence_description=muscleMapDisplayLabel,
        sequence_description_additional=source_contrast_label,
        grouping_suffix=source_image_label,
        derived_series_index=segmentation_series_index,
        derived_kind="segmentation",
    )
    logging.info(
        "Using image_series_index=%d for MuscleMap segmentation "
        "(source series indices=%s, derived_grouping=%s, derived_series_uid=%s)",
        segmentation_series_index,
        sorted(set(source_series_indices)),
        segmentation_identity["grouping"],
        segmentation_identity["series_instance_uid"],
    )

    # In compose mode the label volume is stamped as the scanner's Fat-Fraction
    # Dixon contrast instead of the non-composing MUSCLEMAP segmentation identity.
    # The grouping suffix is shared across stations (derived from the same parent
    # sequence) so the inline composer pairs the per-station masks, while each
    # station keeps a distinct SeriesInstanceUID seeded from its source series.
    compose_identity = None
    if compose_segmentation:
        compose_identity = _build_derived_series_identity(
            source_series_identity,
            series_description=f"{muscleMapDisplayLabel}_FatFraction",
            sequence_description=_first_non_empty_text(
                source_series_identity["parent_sequence"], muscleMapDisplayLabel
            ),
            sequence_description_additional=source_contrast_label,
            grouping_suffix=composeFatFractionTypeToken,
            derived_series_index=segmentation_series_index,
            derived_kind="compose_fat_fraction",
        )
        logging.info(
            "compose_segmentation: stamping MuscleMap labels as Fat-Fraction contrast "
            "(image_type=%s grouping=%s series_uid=%s)",
            composeFatFractionImageType,
            compose_identity["grouping"],
            compose_identity["series_instance_uid"],
        )

    # Native-carrier compose: reuse genuine Fat-Fraction images as carriers,
    # replace their pixel data with the segmentation labels, and patch their
    # display names to MuscleMap. Falls back to the non-composing MUSCLEMAP
    # segmentation output if no usable carriers exist.
    native_images = None
    if compose_mode == "native":
        if metrics_in_comments and metrics_comment:
            native_image_comment = _join_image_comment(source_image_label, metrics_comment)
        else:
            native_image_comment = source_image_label
        native_images = _build_native_ff_compose_images(
            data,
            head,
            output_slice_records,
            slice_axis,
            compose_native_ff_carriers,
            native_image_comment,
            metrics_text=(
                metrics_minihead_text
                if metrics_in_minihead and metrics_minihead_text
                else None
            ),
            display_identity=segmentation_identity,
        )
        if native_images is None:
            logging.warning(
                "compose_segmentation=native: no usable Fat-Fraction carriers for this "
                "volume; falling back to non-composing MUSCLEMAP segmentation output"
            )
            compose_mode = "off"
            compose_segmentation = False

    if native_images is not None:
        imagesOut = native_images
        logging.info(
            "compose_segmentation=native: built %d Fat-Fraction carrier image(s) with "
            "segmentation pixel data (FF storage identity preserved for compose routing)",
            len(imagesOut),
        )

    source_partition_count = _source_partition_count_hint(ordered_img_group)
    is_multi_partition_source = (
        source_partition_count is not None and source_partition_count > 1
    )
    loop_indices = [] if native_images is not None else range(data.shape[-1])
    for iImg in loop_indices:
        # Create new MRD instance for the segmented image
        # Transpose from convenience shape of [y x z cha] to MRD Image shape of [cha z y x]
        # from_array() should be called with 'transpose=False' to avoid warnings, and when called
        # with this option, can take input as: [cha z y x], [z y x], or [y x]
        # imagesOut[iImg] = ismrmrd.Image.from_array(data[...,iImg].transpose((3, 2, 0, 1)), transpose=False)
        imagesOut[iImg] = ismrmrd.Image.from_array(data[..., iImg].transpose((3, 2, 0, 1)), transpose=False)

        source_record = output_slice_records[iImg]
        source_image_index = int(getattr(head[iImg], "image_index", 0))
        source_slice_index = int(getattr(head[iImg], "slice", 0))

        # Create an independent copy of the source fixed header. Some
        # pyismrmrd versions expose getHead() as a live ctypes-backed object,
        # so mutating it can corrupt sendoriginal images.
        oldHeader = copy.deepcopy(head[iImg])
        oldHeader.data_type = imagesOut[iImg].data_type
        _set_header_sequence_field(
            oldHeader,
            "matrix_size",
            [
                int(oldHeader.matrix_size[0]),
                int(oldHeader.matrix_size[1]),
                1,
            ],
        )
        _set_header_sequence_field(
            oldHeader,
            "field_of_view",
            [
                float(oldHeader.field_of_view[0]),
                float(oldHeader.field_of_view[1]),
                float(voxelsize[2]),
            ],
        )
        if np.linalg.norm(_header_vector(oldHeader, "slice_dir")) < 1e-6:
            _set_header_sequence_field(
                oldHeader,
                "slice_dir",
                [float(value) for value in slice_axis],
            )
        print(f"Image {iImg}: data_type = {imagesOut[iImg].data_type}")

        # Supported ISMRMRD Data Types:
        #     ISMRMRD_USHORT   = 1, /**< corresponds to uint16_t */
        #     ISMRMRD_SHORT    = 2, /**< corresponds to int16_t */
        #     ISMRMRD_FLOAT    = 5, /**< corresponds to float */
        #     ISMRMRD_CXFLOAT  = 7, /**< corresponds to complex float */

        # NOT SUPPORTED:
        # ISMRMRD_UINT     = 3, /**< corresponds to uint32_t */
        # ISMRMRD_INT      = 4, /**< corresponds to int32_t */
        # ISMRMRD_DOUBLE   = 6, /**< corresponds to double */
        # ISMRMRD_CXDOUBLE = 8  /**< corresponds to complex double */

        # check if datatype is supported and if not show an error and stop:
        if imagesOut[iImg].data_type not in [ismrmrd.DATATYPE_USHORT, ismrmrd.DATATYPE_SHORT, ismrmrd.DATATYPE_FLOAT, ismrmrd.DATATYPE_CXFLOAT]:
            logging.error(f"Unsupported data type {imagesOut[iImg].data_type} in output image {iImg}. Supported types are: uint16, int16, float32, complex float32.")
            raise ValueError(f"Unsupported data type {imagesOut[iImg].data_type} in output image {iImg}. Supported types are: uint16, int16, float32, complex float32.")

        # Increment series number when flag detected (i.e. follow ICE logic for splitting series)
        if mrdhelper.get_meta_value(meta[iImg], "IceMiniHead") is not None:
            if (
                mrdhelper.extract_minihead_bool_param(
                    base64.b64decode(meta[iImg]["IceMiniHead"]).decode("utf-8"), "BIsSeriesEnd"
                )
                is True
            ):
                currentSeries += 1

        if metrics_in_comments and metrics_comment:
            image_comment = _join_image_comment(source_image_label, metrics_comment)
        else:
            image_comment = source_image_label

        if is_multi_partition_source:
            segment_storage_fields = _original_storage_fields(
                ordered_img_group[iImg],
                iImg,
                partition_count=source_partition_count,
            )
            segment_storage_fields["ChronSliceNo"] = iImg
            segment_storage_fields["NumberInSeries"] = iImg + 1
        else:
            segment_storage_fields = _output_position_storage_fields(iImg)

        segmentation_extra_meta = {
            "Keep_image_geometry": "1",
            "WindowCenter": str((maxVal + 1) / 2),
            "WindowWidth": str(maxVal + 1),
            "NumberOfSlices": str(data.shape[-1]),
            "ImagesInAcquisition": str(data.shape[-1]),
            "MuscleMapSourceInputIndex": str(source_record["input_index"]),
            "MuscleMapSourceImageIndex": str(source_image_index),
            "MuscleMapSourceSlice": str(source_slice_index),
            "MuscleMapSourceProjectedPosition": f"{source_record['projected_position']:.6f}",
        }
        if is_multi_partition_source:
            segmentation_extra_meta["partition_count"] = str(source_partition_count)
        else:
            segmentation_extra_meta["partition_count"] = "1"
            segmentation_extra_meta["slice_count"] = str(data.shape[-1])
        segmentation_extra_meta.update(_header_geometry_meta(oldHeader))

        if compose_segmentation:
            # Compose path: stamp as the Fat-Fraction Dixon contrast (no
            # ExamDataRole post-processing-child tag, which is precisely what
            # excludes the default segment from the inline composer). Keep the
            # scanner-validated single-partition layout for compose restamp.
            compose_extra_meta = dict(segmentation_extra_meta)
            compose_extra_meta["partition_count"] = "1"
            compose_extra_meta["slice_count"] = str(data.shape[-1])
            _stamp_output_image(
                imagesOut[iImg],
                oldHeader,
                meta[iImg],
                compose_identity,
                segmentation_series_index,
                iImg,
                composeFatFractionTypeToken,
                ["OPENRECON", "MUSCLEMAP", "COMPOSE_AS_FAT_FRACTION"],
                image_comment=image_comment,
                source_type_token=_source_type_value,
                metrics_text=metrics_minihead_text if metrics_in_minihead and metrics_minihead_text else None,
                extra_meta=compose_extra_meta,
                target_image_type_value3=composeFatFractionTargetImageTypeValue3,
                slice_index=iImg,
                storage_fields=_output_position_storage_fields(iImg),
            )
        else:
            _stamp_output_image(
                imagesOut[iImg],
                oldHeader,
                meta[iImg],
                segmentation_identity,
                segmentation_series_index,
                iImg,
                muscleMapImageTypeToken,
                ["OPENRECON", "MUSCLEMAP", "SEGMENT_SOURCE_GEOMETRY"],
                image_comment=image_comment,
                source_type_token=_source_type_value,
                metrics_text=metrics_minihead_text if metrics_in_minihead and metrics_minihead_text else None,
                extra_meta=segmentation_extra_meta,
                source_geometry_segment=True,
                scanner_postprocessing=False,
                slice_index=source_slice_index if is_multi_partition_source else iImg,
                storage_fields=segment_storage_fields,
            )

        metaXml = imagesOut[iImg].attribute_string
        # logging.debug("Image MetaAttributes: %s", xml.dom.minidom.parseString(metaXml).toprettyxml())
        # logging.debug("Image data has %d elements", imagesOut[iImg].data.size)

        if iImg in set(_sample_indices(data.shape[-1], edge_count=6)):
            final_meta = ismrmrd.Meta.deserialize(metaXml)
            final_header = imagesOut[iImg].getHead()
            final_minihead = _decode_ice_minihead(final_meta)
            _log_json_event(
                "MUSCLEMAP_OUTPUT_IDENTITY",
                {
                    "source_volume_key": list(source_volume_key),
                    "output_series_index": int(segmentation_series_index),
                    "display_label": source_image_label,
                    "parent_grouping": source_series_identity["parent_grouping"],
                    "series_grouping": segmentation_identity["grouping"],
                    "source": {
                        "input_index": source_record["input_index"],
                        "image_index": source_image_index,
                        "slice": source_slice_index,
                        "projected_position": source_record["projected_position"],
                    },
                    "header": {
                        "image_series_index": int(getattr(final_header, "image_series_index", 0)),
                        "image_index": int(getattr(final_header, "image_index", 0)),
                        "slice": int(getattr(final_header, "slice", 0)),
                        "position": list(getattr(final_header, "position", [])),
                    },
                    "meta": _meta_identity(final_meta),
                    "minihead": _minihead_identity(final_minihead),
                    "minihead_slice": _minihead_slice_identity(final_minihead),
                },
            )

        if (
            data.shape[-1] <= 12
            or iImg < 6
            or iImg >= data.shape[-1] - 6
        ):
            logging.info(
                "Segmentation output mapping: output=%d source_input=%d "
                "image_index=%d->%d slice=%d->%d proj=%.3f pos=%s nonzero_voxels=%d",
                iImg,
                source_record["input_index"],
                source_image_index,
                oldHeader.image_index,
                source_slice_index,
                oldHeader.slice,
                source_record["projected_position"],
                _format_vector(source_record["position"]),
                int(np.count_nonzero(data[..., iImg])),
            )

    segmentation_output_metas = [ismrmrd.Meta.deserialize(image.attribute_string) for image in imagesOut]
    segmentation_source_input_indices = []
    for index, meta_obj in enumerate(segmentation_output_metas):
        source_input_index = _get_first_meta_int(meta_obj, ["MuscleMapSourceInputIndex"])
        segmentation_source_input_indices.append(source_input_index if source_input_index is not None else index)
    _log_slice_order_checkpoint(
        "output_before_send",
        [image.getHead() for image in imagesOut],
        metas=segmentation_output_metas,
        input_indices=segmentation_source_input_indices,
        slice_axis=slice_axis,
        extra={
            "output_series_index": segmentation_series_index,
            "display_label": source_image_label,
            "parent_grouping": source_series_identity["parent_grouping"],
            "series_grouping": segmentation_identity["grouping"],
        },
    )

    if metrics_burn_series and _metrics_rows(metrics_result):
        metrics_series_index = derived_series_allocator.allocate(
            "METRICS",
            preferred_index=metricsSeriesIndex,
        )
        report_images = _build_metrics_report_images(
            metrics_result=metrics_result,
            source_headers=head,
            source_meta=meta,
            metrics_series_index=metrics_series_index,
            source_series_identity=source_series_identity,
            source_type_token=_source_type_value,
            metrics_comment=metrics_comment or _format_metrics_comment(metrics_result),
            metrics_minihead_text=metrics_minihead_text,
            include_minihead_metrics=metrics_in_minihead,
            report_spacing=float(voxelsize[2]) if len(voxelsize) > 2 else 1.0,
        )
        imagesOut.extend(report_images)
    elif metrics_burn_series and compute_metrics:
        logging.info("MuscleMap metrics report series requested but no metrics rows are available")

    _log_send_batch_summary(imagesOut, "process_image_return")
    return imagesOut

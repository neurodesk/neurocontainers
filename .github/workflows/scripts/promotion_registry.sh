# shellcheck shell=bash
# Shared registry retry helpers for promote-container-candidate.yml.
# Sourced by publish and signing_acceptance steps; defines functions only.

retry_mandatory() {
  local description="$1"
  shift
  local max_attempts=8
  local attempt
  local delay
  local status

  for ((attempt = 1; attempt <= max_attempts; attempt++)); do
    status=0
    "$@" || status=$?
    if [ "${status}" -eq 0 ]; then
      return 0
    fi
    if [ "${attempt}" -eq "${max_attempts}" ]; then
      echo "::error::${description} failed after ${max_attempts} attempts" >&2
      return "${status}"
    fi
    delay=$((attempt * 15))
    if [ "${delay}" -gt 60 ]; then
      delay=60
    fi
    echo "::warning::${description} attempt ${attempt}/${max_attempts} failed; retrying in ${delay} seconds" >&2
    sleep "${delay}"
  done
}

push_mandatory_image() {
  local image="$1"
  # Large layers can hit containerd blob-commit header timeouts across
  # multiple attempts (each retry skips already-uploaded layers), and
  # brand-new GHCR packages routinely return a transient "denied" on
  # the first manifest PUT after blobs finish uploading.
  retry_mandatory "Mandatory image publish for ${image}" docker push "${image}"
}

resolve_mandatory_digest() {
  local reference="$1"
  local max_attempts=8
  local attempt
  local delay
  local digest
  local status

  for ((attempt = 1; attempt <= max_attempts; attempt++)); do
    status=0
    digest="$(oras resolve "${reference}")" || status=$?
    if [ "${status}" -eq 0 ] && [[ "${digest}" =~ ^sha256:[0-9a-f]{64}$ ]]; then
      printf '%s\n' "${digest}"
      return 0
    fi
    if [ "${attempt}" -eq "${max_attempts}" ]; then
      echo "::error::Mandatory digest resolve failed after ${max_attempts} attempts for ${reference}" >&2
      return 1
    fi
    delay=$((attempt * 15))
    if [ "${delay}" -gt 60 ]; then
      delay=60
    fi
    echo "::warning::Mandatory digest resolve attempt ${attempt}/${max_attempts} failed for ${reference}; retrying in ${delay} seconds" >&2
    sleep "${delay}"
  done
}

attach_mandatory_sif() {
  local subject="$1"
  local sif="$2"
  shift 2
  # Large SIF uploads can hit transient blob-commit timeouts, and
  # newly created GHCR packages can still return a transient "denied"
  # on the OCI referrer manifest PUT right after the SIF blob uploads.
  retry_mandatory "Mandatory SIF attachment for ${subject}" \
    oras attach --artifact-type application/vnd.sylabs.sif.layer.v1.sif \
    "$@" \
    "${subject}" \
    "${sif}:application/vnd.sylabs.sif.layer.v1.sif"
}

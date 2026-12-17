#!/bin/bash
# Intercepts `apptainer instance start|list|stop` calls from nextpyp-core so
# the Neurodesk launcher can run the web server container with plain
# `apptainer exec` in its own session instead of as an Apptainer instance.
set -euo pipefail

if [[ "${1-}" == "instance" ]]; then
  case "${2-}" in
    list)
      printf 'INSTANCE NAME    PID    IP    IMAGE\n'
      exit 0
      ;;
    stop)
      exit 0
      ;;
    start)
      if [[ -z "${NEXTPYP_LAUNCH_FILE-}" ]]; then
        echo "nextpyp apptainer-shim: NEXTPYP_LAUNCH_FILE is not set" >&2
        exit 1
      fi
      shift 2
      if (( $# < 2 )); then
        echo "nextpyp apptainer-shim: unexpected instance start arguments" >&2
        exit 1
      fi
      args=("$@")
      # Drop the trailing Apptainer instance name (e.g. nextPYP).
      unset 'args[$((${#args[@]} - 1))]'
      tmp="${NEXTPYP_LAUNCH_FILE}.tmp.$$"
      {
        printf '#!/bin/bash\nset -euo pipefail\n'
        while IFS= read -r -d '' entry; do
          key=${entry%%=*}
          val=${entry#*=}
          case "$key" in
            NEXTPYP_LAUNCH_FILE|NEXTPYP_DIR|NEXTPYP_DOWNLOAD_BASE|NEXTPYP_START_TIMEOUT)
              continue
              ;;
            NEXTPYP_*|PYP_*)
              printf 'export %s=%q\n' "$key" "$val"
              ;;
          esac
        done < <(env -0)
        printf 'exec setsid /usr/bin/apptainer exec'
        for arg in "${args[@]}"; do
          printf ' %q' "$arg"
        done
        printf ' /.singularity.d/startscript\n'
      } >"$tmp"
      chmod 700 "$tmp"
      mv -f "$tmp" "$NEXTPYP_LAUNCH_FILE"
      exit 0
      ;;
  esac
fi

exec /usr/bin/apptainer "$@"

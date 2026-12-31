#!/usr/bin/env bash
# Deduplicate identical Qt6/runtime files across FrugalEDA's four app bundles
# and install /usr/local/bin wrappers that run frugaleda-init on first launch.
set -euo pipefail

python3 -c '
import hashlib, os
seen = {}
for root, _, files in os.walk("/opt/frugaleda"):
    for name in files:
        path = os.path.join(root, name)
        if os.path.islink(path) or os.path.getsize(path) < 65536:
            continue
        h = hashlib.sha256()
        with open(path, "rb") as fh:
            for chunk in iter(lambda: fh.read(1 << 20), b""):
                h.update(chunk)
        key = (os.path.getsize(path), h.hexdigest())
        if key in seen:
            os.unlink(path)
            os.link(seen[key], path)
        else:
            seen[key] = path
'

chmod -R a+rX,go-w /opt/frugaleda

write_wrapper() {
    local name="$1" target="$2"
    printf '#!/usr/bin/env bash\n/usr/local/bin/frugaleda-init\nexec %s "$@"\n' "$target" \
        > "/usr/local/bin/${name}"
    chmod 0755 "/usr/local/bin/${name}"
}

write_wrapper librepcb     /opt/frugaleda/LibrePCB/bin/librepcb
write_wrapper librepcb-cli /opt/frugaleda/LibrePCB/bin/librepcb-cli
write_wrapper JOINUS-D     /opt/frugaleda/JOINUS-D/JOINUS-D.sh
write_wrapper L2SPICE      /opt/frugaleda/L2SPICE/L2SPICE.sh
write_wrapper FrugalPlot   /opt/frugaleda/FrugalPlot/FrugalPlot.sh

ln -sfn /opt/frugaleda/simulators/JoSIM/josim-cli /usr/local/bin/josim-cli
ln -sfn /opt/frugaleda/simulators/JSIM/jsim_n /usr/local/bin/jsim_n

Neurocontainers repository is used for automatic building and testing of containers available in Neurodesktop

_A Tutorial on how to add new applications to NeuroDesk is here: [How to Add new tools](https://www.neurodesk.org/developers/new_tools/)_

_Information on the **Neurodesk** project is available at [neurodesk.org](https://neurodesk.org)_

_Information on **Neurocontainers** is available at [neurodesk.org/docs/neurocontainers](https://www.neurodesk.org/docs/getting-started/neurocontainers/)_

## Working in this repository

```bash
python3.13 -m venv env && source env/bin/activate
pip install -r requirements.txt && pip install -e .

sf-init <name> <version>    # Scaffold a new recipe in recipes/<name>/
sf-build <name>             # Generate the Dockerfile and build the image
sf-test <name>              # Run the recipe's fulltest.yaml

pytest builder/tests        # Builder and workflow unit tests
./workflows/test_all.sh     # Validate and generate every recipe
```

## Pulling v2 SIF containers

Published v2 tags (`quay.io/neurodesk/<tool>:<version>_<calver>`, `<version>`, or
`latest`) point to multi-layer OCI images whose Apptainer SIF is attached as an
OCI referrer. Resolve the verified SIF referrer digest before running
`apptainer pull`:

```bash
artifact=$(python3 -m tools.v2_registry resolve quay.io/neurodesk/niftyreg:2.1.2_20261003)
apptainer pull niftyreg.simg "$artifact"
```

See [workflows/V2_PUBLICATION.md](workflows/V2_PUBLICATION.md) for checksum
verification, GHCR authentication, floating tags, and scheduled coverage audits.

- [CONTRIBUTING.md](CONTRIBUTING.md) — how to propose a change
- [AGENTS.md](AGENTS.md) — recipe format, conventions, and common tasks
- [builder/README.md](builder/README.md) — the build system and full recipe syntax
- [workflows/TESTING.md](workflows/TESTING.md) — how container tests run locally and in CI
- [workflows/V2_PUBLICATION.md](workflows/V2_PUBLICATION.md) — pulling verified v2 SIF containers and auditing registry coverage

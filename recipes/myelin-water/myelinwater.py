#!/usr/bin/env python3
"""OpenRecon entrypoint for Myelin Water Imaging (neurodesk/webapps myelin-water command line)."""

from __future__ import annotations

from pathlib import Path

import openrecon_webapp

PROFILE_PATH = Path(__file__).resolve().with_name("openrecon_profile.json")


def process(connection, config, metadata):
    return openrecon_webapp.process_profile(
        connection,
        config,
        metadata,
        PROFILE_PATH,
        adapter_file=__file__,
    )

"""Packages core/ and pipeline/ so Dataflow workers can import them.

Used by:  python -m pipeline.streaming_pipeline ... --setup_file ./setup.py
"""

import setuptools

setuptools.setup(
    name="devpulse",
    version="1.0.0",
    packages=["core", "pipeline"],
    install_requires=["google-cloud-secret-manager>=2.20"],
)

"""Data Analysis API package

Expose the main functions for creating virtual datasets, computing scan
averages and computing fits.
"""
from .api import (
    create_virtual_file,
    compute_scan_avg,
    compute_model,
    mask_data,
)
from .limits import ensure_open_file_limit

__all__ = [
    'create_virtual_file',
    'compute_scan_avg',
    'compute_model',
    'mask_data',
    'ensure_open_file_limit',
]

__version__ = "0.0.1"

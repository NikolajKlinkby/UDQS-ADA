"""
Open-file limit for reading virtual files.

While a virtual dataset is open, HDF5 keeps every raw file it has read from open, one file
handle each. A process that reads a whole run therefore needs about one handle per raw file. If
the operating system's limit is lower (macOS allows 256 per process by default), HDF5 does not
raise an error: the events it cannot open are read as zeros (the fill value). The functions here
raise the process limit before data is read, and refuse to continue when that is not possible.

The limit is raised in the calling process; worker processes started afterwards inherit it.

For your own scripts that read a virtual file directly (for example in a notebook):

    import udqs_ada
    udqs_ada.ensure_open_file_limit('Run-078-079_VirtualData.h5')
"""
import os
import sys

import h5py as h5

try:
    import resource
except ImportError:          # Windows: no per-process limit of this kind to raise
    resource = None

MARGIN = 128                 # handles for Python, sockets of the worker manager, output files
GENEROUS = 8192              # ask for at least this many when raising, so later runs fit too


def count_source_files(path):
    """Number of distinct files the virtual datasets of an HDF5 file read from (0 if none)."""
    files = set()
    with h5.File(path, 'r') as f:
        if 'vds_metadata' in f:
            def visit(name, obj):
                if isinstance(obj, h5.Dataset) and name.endswith('filenames'):
                    files.update(obj[()].tolist())
            f['vds_metadata'].visititems(visit)
        else:
            def visit(name, obj):
                if isinstance(obj, h5.Dataset) and obj.is_virtual:
                    files.update(vs.file_name for vs in obj.virtual_sources())
            f.visititems(visit)
    return len(files)


def _limits():
    return resource.getrlimit(resource.RLIMIT_NOFILE)


def ensure_open_file_limit(needed):
    """Make sure this process may open enough files to read a virtual file.

    needed: a number of files, or the path of a virtual file (its source files are counted).
    Raises the soft limit if it is too low, and raises RuntimeError if the system does not allow
    enough. Returns the limit in effect."""
    if resource is None:
        return None
    if isinstance(needed, (str, os.PathLike)):
        needed = count_source_files(needed)
    need = int(needed) + MARGIN
    soft, hard = _limits()
    inf = resource.RLIM_INFINITY
    if soft == inf or soft >= need:
        return soft
    for target in (max(need, GENEROUS), need):
        if hard != inf:
            target = min(target, hard)
        if target <= soft:
            continue
        try:
            resource.setrlimit(resource.RLIMIT_NOFILE, (target, hard))
        except (ValueError, OSError):
            continue                     # e.g. above kern.maxfilesperproc on macOS
        soft = _limits()[0]
        if soft >= need:
            return soft
    raise RuntimeError(
        'Reading this run needs about {0} open files at once ({1} raw files), but this process may '
        'only open {2} and the system does not allow more. HDF5 would read the missing events as '
        'zeros. Raise the limit before starting Python, e.g. "ulimit -n {3}"{4}.'.format(
            need, needed, soft, max(need, GENEROUS),
            ' (on macOS the ceiling is "sudo launchctl limit maxfiles")' if sys.platform == 'darwin' else ''))

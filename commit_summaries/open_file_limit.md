# Open-file limit when reading virtual files

## The problem

While a virtual dataset is open, HDF5 keeps every raw file it has read from open, one file handle
each, until the dataset is closed. A process that reads a whole run therefore needs about as
many handles as the run has raw files. In a test with 60 raw files, the open handles of one
process went from 5 to 65 while a virtual dataset was being read in slices.

Operating systems limit the number of open files per process. On Linux the default is usually
1024 or more; on macOS it is 256. Above the limit, two things can happen:

- **The limit is reached inside HDF5.** HDF5 does not report an error: the events of the files
  it cannot open are returned as the fill value, zero. In the test above, with a limit of 40, a
  plain read of the whole dataset returned 124 of 300 events as zeros, without an error or a
  warning.
- **The limit is reached elsewhere,** for example when a worker connects to the progress
  manager: `OSError: [Errno 24] Too many open files`. This is the macOS failure on runs 078-079.

This is not caused by the earlier performance patches: the previous code held the virtual
dataset open the same way. Averages and models computed on macOS from runs with more than about
200 raw files may contain zero-filled events. Divide-by-zero warnings with `reference_arrays`
are one sign of this.

## The change

`compute_scan_avg` and `compute_model` call `ensure_open_file_limit` before reading any data. It
counts the raw files behind the virtual file and, if the soft limit is too low, raises it. It
asks for at least 8192 handles and stays within the hard limit. Worker processes started
afterwards inherit the raised limit.

If the system does not allow enough, the call stops with:

```
RuntimeError: Reading this run needs about 188 open files at once (60 raw files), but this
process may only open 40 and the system does not allow more. HDF5 would read the missing events
as zeros. Raise the limit before starting Python, e.g. "ulimit -n 8192".
```

The function is exported for scripts and notebooks that read a virtual file directly:

```python
import udqs_ada
udqs_ada.ensure_open_file_limit('Run-078-079_VirtualData.h5')   # or a number of files
```

On Windows the function does nothing; there is no comparable limit to raise from Python.

## Verification

Reproduced on Linux with 60 raw files:

| Code | Open-file limit | Result |
|---|---|---|
| Previous | soft 40 | `OSError: [Errno 24] Too many open files`, the macOS error |
| Previous, plain `h5py` read | soft 40 | 124 of 300 events read as zeros, no error |
| Patched | soft 40, hard unlimited | Completes; reduced file identical to a run without a limit |
| Patched | hard 40 | Stops with the `RuntimeError` above |

The five comparison scenarios used for the metadata patch were rerun, and every output dataset
was unchanged.

## Files

- `src/udqs_ada/limits.py` (new): `count_source_files`, `ensure_open_file_limit`
- `src/udqs_ada/api.py`: called at the start of `compute_scan_avg` and `compute_model`
- `src/udqs_ada/__init__.py`: exports `ensure_open_file_limit`

Apply after `udqs_ada_performance.patch`, `vds_speedup.patch` and `attrs_propagation.patch`.

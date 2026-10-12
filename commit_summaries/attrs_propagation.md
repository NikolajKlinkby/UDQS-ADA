# Run settings and dataset attributes in the processed files

Before this change, the virtual file and everything made from it lost the metadata that
describes a run: the units and column names attached to datasets, the channel configuration in
`Caen_DT5730SB/config`, and the attributes of the raw files. Now this metadata is carried into
the virtual, reduced and model files. Existing datasets, their values and their attributes stay
exactly as they were; the patch only adds.

## What is carried, and where it ends up

| From the raw files | Virtual file | Reduced file | Model file |
|---|---|---|---|
| Attributes of `/Event_<n>/<Controller>/<dataset>` | on `<Controller>/<dataset>` | on `<dataset>_mean`, `_std`, `_sum` | on the model output |
| Root attributes of the raw files | `/run_metadata/Run-<nr>` (attributes) | copied | copied |
| Event attributes that are not scan values and do not change | `/run_metadata/Run-<nr>/event_attrs` | copied | copied |
| Controller subgroups, e.g. `Caen_DT5730SB/config` | `/run_metadata/Run-<nr>/Caen_DT5730SB/config`, with attributes and datasets | copied | copied |

Example: the channel configuration of run 70 is read back with

```python
with h5py.File('Run-070_ReducedScan.h5', 'r') as f:
    cfg = f['run_metadata/Run-070/Caen_DT5730SB/config']
    shg = cfg.attrs['shg_channel']
    offsets = cfg['offsets'][()]
```

Data types are kept as stored, for example an `int16` stays `int16`.

- **Combined runs** get one group per run, such as `run_metadata/Run-071` and
  `run_metadata/Run-072`, so runs with different settings stay distinguishable.
- **Ratios from `reference_arrays`** (`A-B_mean`) keep the attributes that A and B share.
- **Not carried:** `_count` datasets get no source attributes, and subgroup datasets larger than
  1 MB are not copied (`MAX_COPY_BYTES`).

## What "constant" means here

For speed, the raw files are not read event by event for this. Only the first and the last event
of every file are compared, which catches a setting that changes within a file or between files.
When a value differs:

- the value of the first event is kept,
- it is named in the attribute `ada_varying` of the run group, or `ada_varying_attrs` of a
  dataset,
- a warning is printed: `Not constant over the run, the first value is kept: ...`.

Combining runs whose dataset attributes differ is handled the same way.

Event attributes that change from event to event (an event counter, for example) are per-event
values, not settings. They are left out of `event_attrs` without a warning. A change that starts and
ends inside one file without reaching its last event is not detected.

## Speed and progress

Opening a virtual dataset takes time proportional to the number of events it maps: about 0.1 s
per dataset at 16,000 events, and each new file handle pays it again. The metadata code
therefore never opens a virtual dataset to read or write its attributes:

- Attributes are set on each virtual dataset at the moment it is created.
- A copy of every dataset's attributes is stored in `run_metadata/Run-<nr>/dataset_attrs/`.
  Combining runs, `compute_scan_avg` and `compute_model` read the attributes from there.

On a 16,000-event run the patch adds no measurable time to `create_virtual_file` or
`compute_scan_avg`. In the first version of this patch they took 2.5 s and 1.3 s longer, and
that overhead grows with the number of events and datasets.

`create_virtual_file` now shows progress bars for reading the run settings and for writing the
datasets. Writing the datasets was previously a silent stretch after the event progress bar.

## Compatibility

- **No existing output changes.** Every dataset, virtual source and attribute the previous code
  wrote is identical. The only differences are new attributes and the new `run_metadata` group.
- **`arrays=['/']` ignores `run_metadata`,** because `list_h5_datasets` skips it the same way it
  skips `vds_metadata`. Your own scripts that walk every dataset of a processed file
  (`visititems`) will now also see `run_metadata/...`; skip it there if that matters.
- **Virtual files made before this patch, or with its first version,** have no metadata or no
  `dataset_attrs` records. Rebuild them with
  `overwrite=True`, or with `rerun_ada.py --replace virtual`, to get it. Reduced and model files
  copy whatever the virtual file has.
- **Builds on the previous two patches.** Apply in this order: `udqs_ada_performance.patch`,
  `vds_speedup.patch`, `attrs_propagation.patch`.

## Verification

Synthetic runs in the DAQ layout were given the metadata the DAQ writes: file attributes, a
constant event attribute, a `Caen_DT5730SB/config` subgroup with attributes and datasets, units
on the data, and `TrigDiagnostics` with its `columns` attribute. Each scenario was run with the
previous code and the patched code, and every output file was compared object by object:

| Scenario | Existing data | Attributes added |
|---|---|---|
| Sum mode, then `compute_model` from the reduced file | identical | 30 |
| Mean mode with `reference_arrays`, one attribute changing mid-run | identical | 35 |
| `compute_model` from the virtual file | identical | 11 |
| Two runs combined, different channel settings | identical | 45 |
| Same, with 2 workers | identical | 45 |
| Resumed run, a config value changing in the second file | identical | 18 |

The metadata itself was checked by inspection:

- channel settings in the right run group, with their data types
- the per-run settings of combined runs kept apart
- the setting that changed reported in `ada_varying` and in the warning, the one that did not
  change not reported
- ratio datasets keeping only the shared attributes

Merging attributes that differ between sources was also tested directly.

The extra read is two events per raw file, which is negligible next to building the virtual
file.

## Files

- `src/udqs_ada/meta_helpers.py` (new): reading, checking and writing the metadata
- `src/udqs_ada/vds_helpers.py`: writes the metadata when a virtual file is built or extended;
  `list_h5_datasets` skips `run_metadata`
- `src/udqs_ada/api.py`: combined runs, `compute_scan_avg` and `compute_model` copy the metadata
  and dataset attributes

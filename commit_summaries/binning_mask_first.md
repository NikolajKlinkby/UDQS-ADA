# Binning after masking

`compute_scan_avg` can group events into bins of a 1D dataset (`scan_step_array`,
`n_scan_bins`) instead of the scan steps, and drop events with a mask from `mask_data`
(`use_mask`). The bin edges were always computed from **all** events and the mask applied
afterwards, so a few outliers the mask removes still stretched the bins: for example, a handful of
shots with a near-zero reference left most of the bins empty. This change lets the mask act first.
Existing calls give the same results as before.

## Usage

```python
mask = api.mask_data(runnr, data_folder, {'Caen_DT5730SB/REF: Average': '(array > 1300)'})
api.compute_scan_avg(runnr, data_folder, arrays=['/'], sum_mode=False, use_mask=mask,
                     scan_step_array='Caen_DT5730SB/REF: Average', n_scan_bins=20,
                     mask_before_binning=True)
```

- **`mask_before_binning=True`:** the bin edges span only the events the mask keeps, and the
  removed events belong to no bin.
- **The default is `False`:** existing scripts keep their bins.
- **The masking stays explicit.** The only events removed are the ones your mask removes; there is
  no range option that drops events silently.

## Changes

### 1. `mask_before_binning`

Only a per-event mask (one entry per event, as `mask_data` returns) can be applied before binning.
A `(n_steps, n_events)` mask refers to steps that don't exist yet, and raises a `ValueError`, as
does a mask that removes every event. The keyword has no effect without both `scan_step_array` and
`use_mask`.

### 2. Bin centres and edges

| Dataset | Content | Where |
|---|---|---|
| `step_<array>_bin_center` | bin centres (new name) | virtual and reduced file |
| `step_<array>_bin_edges` | `n_scan_bins + 1` edges (new) | virtual and reduced file |
| `step_<array>_bin_val` | bin centres, as before | virtual file, unchanged |

`<array>` is the dataset path with `/` replaced by `_`, as before. `_bin_val` stays so existing
scripts keep working; new scripts should read `_bin_center`.

### 3. Sum mode recomputes when the bins change

In sum mode a resumed call only adds the new events to the sums already in the reduced file. With
binning, that is only right if the bins are still the same, but the edges are recomputed on every
call from the current events: new events outside the old range move every edge. The old sums then
belong to bins that no longer exist, and the result differed from a fresh run on the same files.

The reduced file now records the bins its sums were made with: the attributes
`ada_binning_array` and `ada_binning_mask_first`, and the edges dataset. When a call bins
differently (other edges, another array, the flag switched, binning switched on or off), the sums
and counts of the processed arrays are deleted and recomputed from all events, with the message
`The scan-step bins differ from those of the existing reduced file: recomputing the sums from all
events`. When the bins are unchanged, resuming works as before.

A reduced file made before this change has no record. If it is resumed with binning, it is
recomputed once, since there is no way to tell which bins it was made with. Without binning,
nothing changes.

## Verification

**Unchanged behaviour.** The previous code (the four earlier patches) and the patched code were
run on seven scenarios, and all output files were compared dataset by dataset:

- sum mode with a model, mean mode with `reference_arrays`, a model from the virtual file, two
  runs combined, a resumed run
- binned mean mode with a mask, binned sum mode, both without the new keyword

All existing datasets and attributes were identical. The only additions are the `_bin_center` and
`_bin_edges` datasets and the record attributes.

**New behaviour:**

| Test | Result |
|---|---|
| Outliers below the cut, `mask_before_binning=True` | edges span exactly the kept range |
| Same, compared with the previous code given the same data with the outliers moved into the kept range | identical reduced datasets |
| Same without the keyword | bins still start at the outliers, as before |
| 2D mask, or a mask removing every event | `ValueError` with an explanation |
| Resumed sum run, new events extend the range | recomputed; equal to a fresh run on the same files (previous code: not equal) |
| Resumed sum run, new events inside the range | not recomputed; equal to a fresh run |
| Resumed sum run binned on the delay | not recomputed; equal to a fresh run |

## Not changed

**Empty bins read 0 in mean mode.** A bin with no events gets `_mean` and `_std` rows of zeros,
not NaN, in the previous code too. In sum mode its `_count` is 0, so it can be recognised there.
Changing it to NaN would change the output of existing scripts, so this patch leaves it alone.

## Fix after the first version

The first version crashed with `KeyError: ... 'step_<array>_bin_center' doesn't exist` when a
binned call was made on a virtual file that already held the bin datasets from an earlier binned
call, which is the normal case when a script is rerun. The bin datasets of the virtual file were
put on the list of 1D arrays to copy, and the attribute step then looked for them in the reduced
file before they were written. Fixed in the commit after this one; a repeated binned call is now
part of the tests.

## Files

- `src/udqs_ada/mask_helpers.py`: `get_scan_step_groups` takes `use_mask`, writes the bin
  centres and edges; `binning_changed`, `write_binning`
- `src/udqs_ada/api.py`: `compute_scan_avg` takes `mask_before_binning` and recomputes sums when
  the bins changed

Apply after `udqs_ada_performance.patch`, `vds_speedup.patch`, `attrs_propagation.patch` and
`open_file_limit.patch`.

# ADA file schema 2: the filesorter's attributes, pumped direction, shot-level errors

Three commits add ADA's side of the filesorter's sorter_schema 2. Existing calls give the same
data. One call changes: `difference_arrays=['S1', '!S1']` on files without the new attributes (see
Pumped direction).

```python
api.create_virtual_file(runnr, data_folder)        # check_all_events=True: compare every event
api.compute_scan_avg(runnr, data_folder, arrays=['/'], sum_mode=False, n_std_filter=3,
                     reference_arrays=['!S1', 'S1'], difference_arrays=['!S1', 'S1'],
                     keep_pair_members=True)
api.compute_model(runnr, data_folder, arrays=['/Caen_DT5730SB'], use_scan_avg=True,
                  harmonics=(0, 1, 4, 8, 12), method='lsq', angle_grid='periodic')
```

The model call needs no `bin_offset`: it is read from the data.

## 1. Attributes on every derived dataset

**Where:** every reduced dataset (`_sum`, `_mean`, `_std`, `_count`, `_n`, `_shot_err`) and every
model dataset (coefficients, `_err`, `_shot_err`, `_resid_rms`) carries the attributes of its
source data. For sorter-2 files those are `sorter_schema`, `angle_variable`, `bins_per_turn`,
`bin_offset`, `zero_offset_deg`, `rotation_sense`, `chopper`, `chopper_state`, `pumped_state`,
`pumped`, `ref_power`, `units`, `scans_to_skip`, `averaging` and `angle_decoder`. Before, only
`_sum`, `_mean`, `_std` and the coefficients had them.

**Units:** counts (`_count`, `_n`) and ratios have no unit; everything else keeps the data's unit.

**Pairs** (ratio and difference):
- Attributes both members share are kept as they are.
- Scalar attributes that differ become two-element arrays in `pair_members` order and are named in `member_attrs`. For `CH3 !S1-S1_diff` with `pumped_state='low'`: `chopper_state = ['low', 'high']`, `pumped = [True, False]`.

**Runs whose events disagree:**

| Where | Checked | Result |
|---|---|---|
| Within a run | first, middle and last event of every raw file (was: first and last); every event with `check_all_events=True` | warning; the attribute is named in `ada_varying_attrs` on every dataset derived from it; the first value is kept |
| Combined runs | the value of every run | the same |
| `pumped`, `pumped_state`, `chopper_state` of a pair | as above | error: the pumped − unpumped direction is not defined |

**Limits of the check:**
- The default sample misses a change in an event it doesn't read. The tests confirm this: a change in an unsampled event is missed by default and caught with `check_all_events=True`.
- The full check costs about 0.6 ms per dataset and event: 21 s for 6,000 events with 6 datasets each. The docstring says "about 1 ms" to be safe.

**`bin_stats`:**
- The controller subgroup `bin_stats/` becomes virtual datasets `<ctrl>/bin_stats/CH{ch} S1_n`, `_std` (the same for `!S1`).
- `compute_scan_avg` and `compute_model` leave them out of `'/'` and group selections, and refuse them as explicit arrays.
- The current code treats `bin_stats` as a settings group and warns that it is not constant. That warning is gone.

## 2. Grid offset and pumped direction

**`bin_offset`:** `compute_model(bin_offset=None)` is the new default.
- **Where it comes from:** the data's `bin_offset` attribute, or 0.5 for files without it, as before. A value given in the call is used, with a warning if the data disagrees. The model records `bin_offset_from` (`'data'`, `'argument'` or `'default'`).
- **Checks:** arrays with different `bin_offset` values are an error. With `angle_grid='periodic'`, a `bins_per_turn` that differs from the number of bins is an error: the periodic grid assumes one full turn per row.

**Pumped direction:**
- **The difference** of two chopper states is always pumped − unpumped, whatever order you give, and its name follows that order: `CH3 !S1-S1_diff` when `!S1` is pumped, `CH3 S1-!S1_diff` when `S1` is.
- **Ratios** keep the order you give, since the second array is the reference.
- **Recorded:** both get `pumped_member` (the pumped array's path) and `pumped_from`.

**How the pumped state is decided**, first match wins:
1. The `pumped` attributes of the two members.
2. `pumped_state`, matched to `chopper_state` or to the `S1` / `!S1` name. A value that matches neither is an error.
3. Files without either attribute: `!S1` is pumped (the assumption so far).

Pairs that are not two chopper states of one signal give first − second, as before.

**Behaviour change:** on old files, `difference_arrays=['S1', '!S1']` now gives `!S1-S1_diff` instead
of `S1-!S1_diff`. The usual `['!S1', 'S1']` is unchanged, and so are ratios.

## 3. Shot-level errors

**Reduced data:** in mean mode, when every array involved has `bin_stats` (both members for a pair),
`<name>_shot_err` is written next to `_mean`. It is the shot-noise standard error of the mean of the
events kept by the outlier filter, with each event *k*'s variance per bin given by:

| Dataset | Per-event variance *v*ₖ |
|---|---|
| single array | std² / n |
| difference | sum of the two members' std² / n |
| ratio r = a / b | r² (var_a / a² + var_b / b²) |

Combined over the *K* kept events: `_shot_err` = √(Σₖ *v*ₖ) / *K*. A bin is NaN when a kept event
has no shots in it (n = 0). Sum mode has no `_shot_err`.

**Model:** `<name>_shot_err` holds the coefficients' shot-noise errors, propagated through the fit
like `_err`: linear operator, independent bins, not for robust fits. Both error datasets record an
`error_source` attribute.

**Which error to use:**
- `_err` comes from the scatter between events, so it includes everything that varies from event to event: shot noise, laser drift, pointing.
- `_shot_err` is shot noise only.
- So `_err / _shot_err` ≈ 1 means the measurement is shot-noise limited, and above 1 shows extra noise.
- `_shot_err` comes from the filesorter's statistics of the kept events, not from their scatter, so the outlier filter does not shrink it the way it shrinks `_std`.

**What ADA assumes about `bin_stats`:**
- `_n` is the number of shots in the bin.
- `_std` is their standard deviation with ddof = 1, so std²/n is the variance of the bin's mean. With ddof = 0 the errors would be low by √((n−1)/n), 2% at n = 25.
- `_std` is computed over all shots of the bin pooled across loops, consistent with the counts-weighted `nanmean`.
- Shots within a bin are independent.

## Cost

Measured on a synthetic run with 6,000 events in 6 files and 2 signal datasets per event, using
`difference_arrays` with `keep_pair_members`:

| Raw files | `create_virtual_file`, current → schema 2 | `compute_scan_avg`, current → schema 2 |
|---|---|---|
| with `bin_stats` | 8 → 15 s | 15 → 23 s |
| without `bin_stats` | 7 → 7 s | 14 → 15 s |

Each signal brings two more virtual datasets to map and read. Reading the metadata takes 0.1 s
either way.

## For readers of the files (RAX)

- **File schema:** `ada_schema = 2`.
- **Pair names** follow the pumped order. Rather than parsing the name, read `pair_members` and `pumped_member`.
- **New datasets:** `<name>_shot_err` in the reduced and model files, when the raw files have `bin_stats`.
- **Per-member pair attributes:** see `member_attrs`. Check `ada_varying_attrs` before trusting a run-level attribute.

## Verification

**Unchanged behaviour.** The seven existing scenarios were run with the current code (after the
schema-1 series) and with each of the three commits:
- sum mode with a model, mean mode with `reference_arrays`, a model from the virtual file, two runs combined, a resumed run, binned mean mode with a mask, binned sum mode.

Every dataset is identical; only attributes are added, and `ada_schema` is 2. The 31 schema-1 checks
and the binning and resume tests pass.

**New behaviour:** 24 checks on synthetic sorter-2 runs with known harmonics and shot noise (each
event holds per-bin means of 15–30 shots), all passing.
- **Attributes:** on all 16 reduced datasets and every model dataset; per member on pairs; no unit on ratios and counts.
- **`bin_stats`:** virtual, but not reduced or modelled; an explicit path is refused.
- **Consistency:** a different `ref_power` in the last or middle event of a file is warned about and flagged; in an unsampled event it is flagged only with `check_all_events=True`.
- **Grid:** `bin_offset = 0.25` taken from the data recovers the true harmonics to 3·10⁻⁶ of a 1000-count signal. A disagreeing argument warns; a `bins_per_turn` mismatch is refused.
- **Pumped direction:** right for `pumped_state` `'low'` and `'high'` and for old files. A `pumped_state` that changes within the run is refused.
- **Shot errors:** 300 identical rows of 6 events each, with shot noise only. The scatter of the means between rows over `_shot_err` has a median of 1.00 for a single state, for the difference and for the ratio, and the scatter of the coefficients over the model's `_shot_err` is 0.92–1.07 for every harmonic. `_err / _shot_err` is 1.0 for every harmonic, as it should be with no other noise.

## Commits

Apply after the schema-1 series:

| Commit | Files |
|---|---|
| Filesorter attributes on every derived dataset; bin_stats not averaged | `meta_helpers.py`, `vds_helpers.py`, `api.py`, `scan_helpers.py` |
| Pumped direction from pumped_state, periodic grid offset from bin_offset | `api.py` |
| Shot-level errors from the filesorter's bin_stats | `scan_helpers.py`, `model_helpers.py`, `api.py`, this file |

**Size:** about 300 lines added across the three commits, half of them docstrings and comments, so about 140 lines of code.

# ADA file schema 1: differences, counts, fit records, errors, run averages

Three patches implement the ADA side of the ADA ↔ RAX interface proposal. Everything is
additive: existing calls give the same data. The only exception is that a ratio no longer copies
its members' `unit` attribute.

```python
# pump-probe run: ratio, difference and both states in one pass
api.compute_scan_avg(runnr, data_folder, arrays=['/'], sum_mode=False, n_std_filter=3,
                     reference_arrays=['!S1', 'S1'], difference_arrays=['!S1', 'S1'],
                     keep_pair_members=True)
api.compute_model(runnr, data_folder, arrays=['/Caen_DT5730SB'], use_scan_avg=True,
                  harmonics=(0, 1, 4, 8, 12), method='lsq', angle_grid='periodic')

# average pattern of a whole run (or of a static run without scan steps)
api.compute_scan_avg(runnr, data_folder, arrays=['/'], sum_mode=False, n_std_filter=5,
                     single_step=True, reduced_name='StaticScan')
api.compute_model(runnr, data_folder, arrays=['/Caen_DT5730SB'], use_scan_avg=True,
                  harmonics=(0, 1, 4, 8, 12), method='lsq', angle_grid='periodic',
                  reduced_name='StaticScan', model_name='StaticModel')
```

## What the files contain

**Reduced file** (`Run-XXX_ReducedScan.h5`, or `_<reduced_name>.h5`); rows = scan steps, or one
row with `single_step`:

| Dataset | Content |
|---|---|
| `{ch} !S1-S1_mean`, `_std` | per-event ratio, averaged (as before) |
| `{ch} !S1-S1_diff_mean`, `_std` | per-event pumped − unpumped, averaged (new) |
| `{ch} S1_mean`, `{ch} !S1_mean`, `_std` | each state on its own, with `keep_pair_members=True` |
| `<name>_n` | events kept per element after the outlier filter (mean mode) |

**Model file** (`Run-XXX_ModelData.h5`, or `_<model_name>.h5`); same rows:

| Dataset | Content |
|---|---|
| `<name>` | coefficients; column order in the attribute `harmonic_keys` |
| `<name>_err` | standard errors of the coefficients (mean-mode input, non-robust fits) |
| `<name>_resid_rms` | rms over the angles of data − fit |

**Attributes:**
- **File root:** `ada_schema = 1`; the reduced file also has `single_step`.
- **Reduced datasets:** `pair_operation` (`'ratio'`, `'difference'`, `''`), `pair_members`, `n_std_filter`, `sum_mode`, plus the attributes of the source data.
- **Model datasets:** `harmonics`, `harmonic_keys`, `method`, `reg`, `robust`, `angle_grid`, `bin_offset`, `angles_rad`, `source_dataset`, `error_model` (`'independent_bins'` or `'none'`), plus the source attributes, including the reduced ones above.

## Conventions

- **Angles:**
  - `angle_grid='periodic'` places bin *b* at ψ = 2π(*b* + `bin_offset`)/*n*. The filesorter's bins are [2*b*°, 2*b*° + 2°) in waveplate angle, so `bin_offset=0.5` (the default) gives their centres.
  - The `'legacy'` grid, `linspace(0, 2π, n)`, stays the default. It has the same mean angle, so it doesn't rotate the frame; it stretches it by one bin.
  - Measured on synthetic data at the filesorter's bin centres: legacy returns harmonic 12 at 0.97 of its true amplitude; periodic recovers every coefficient to 4·10⁻⁶ of a 1000-count signal.
- **Harmonics:** labelled in ψ (the waveplate angle over one turn). `I1` is once per waveplate turn, and ψ-harmonic *k* is polarization harmonic *k*/2. Translating to polarization names is RAX's job.
- **Chopper states:** `S1` is the chopper-signal-high state. That `!S1` is pumped is an assumption until the filesorter records the hardware convention as an attribute. ADA only computes "first − second" of the pair you give it, so nothing in ADA depends on which state is pumped. *Schema 2 changes this: the difference of two chopper states is always pumped − unpumped, from the filesorter's `pumped_state` (see `sorter_schema2.md`).*

## Errors

The per-element standard error is `_std / sqrt(_n − 1)`: `_std` is the scatter with divisor *n*,
as it always was. It is propagated through the fit, which is linear for projection and plain least
squares, treating the angle bins as independent.

**Checked** on a synthetic run with 300 identical rows of 8 events each, with independent noise:
the scatter of the coefficients between rows divided by the mean `_err` is 0.97–1.08 for every
harmonic, for both the unpumped data and the difference.

**Limits:**
- **Common-mode noise** (a gain varying from event to event, like laser drift) correlates the bins. With 0.2% common-mode noise, `_err` of the unpumped `I0` is 5× too small. The other harmonics stay within 10%, and the difference is unaffected because the drift cancels per event. Use the scatter between rows to cross-check `I0` errors.
- **The outlier filter shrinks `_std`.** With the default `n_std_filter=1`, `_std` was 0.45 of the true scatter in the same test. Use `n_std_filter` ≥ 3 when the errors matter; the value is recorded on every dataset.
- **Not per shot:** events hold per-bin averages over many shots, so these are event-level errors. Per-bin shot counts are a planned filesorter addition. *Schema 2 adds shot-level errors `_shot_err` from the filesorter's `bin_stats` (see `sorter_schema2.md`).*

## Fixes included

- **`compute_scan_avg(arrays=...)`** accepted only `'/'`: the path check could never succeed for a dataset or group. Dataset and group paths now work.
- **`n_std_filter` above 10** crashed with `UnboundLocalError: mask_ok`. Results for values up to 10 are unchanged.
- **Fewer rows than workers** crashed both `compute_scan_avg` and `compute_model` (empty chunks). The number of workers is now capped at the number of rows.

## Verification

**Unchanged behaviour.** Seven existing scenarios were run with the previous series (up to the
binning patch and its fix) and with these three patches:
- sum mode with a model, mean mode with `reference_arrays`, a model from the virtual file, two runs combined, a resumed run, binned mean mode with a mask, binned sum mode.

Every existing dataset is identical. Added: `_n`, `_resid_rms`, and the attributes. Removed: only
the copied `unit` attribute of ratio datasets. The binning patch's own tests (mask-first bins,
sum-mode recompute, repeated binned calls) still pass.

**New behaviour:** 31 checks on synthetic runs with known harmonics, all passing.
- **Difference:** equals the pumped mean minus the unpumped mean with a wide filter.
- **Counts:** `_n` holds the events per row.
- **Unchanged ratio:** identical with and without the new options.
- **Array selection:** dataset and group paths select the right arrays.
- **Grid:** the periodic grid recovers the true coefficients with projection and lsq; the legacy grid is 3% low at harmonic 12.
- **Column order:** `harmonic_keys` follows the column order, also for projection with `harmonics=(4, 0, 1)`.
- **Residuals:** `_resid_rms` is about 0 for pure harmonic data and 5/√2 for an unmodelled 5 cos(16ψ).
- **Errors:** match the scatter between rows (see Errors).
- **Run average:** `single_step` gives the plain mean of all events, or of the masked events.
- **Separate files:** `StaticScan` and `StaticModel` leave ReducedScan and ModelData untouched.
- **Workers:** one row with 4 or 6 workers works.
- **Static run:** a run written without scan steps gives the harmonics of its pattern, and the normal call explains what to do.

## Files and order

Apply after the earlier patches:
1. `udqs_ada_performance`
2. `vds_speedup`
3. `attrs_propagation`
4. `open_file_limit`
5. `binning_mask_first`

Then these three:

| Patch | Files |
|---|---|
| `ada_schema1_reduced.patch` | `api.py` (pairing, provenance, path fix), `scan_helpers.py` (difference, `_n`) |
| `ada_schema1_model.patch` | `api.py` (keywords, attributes), `model_helpers.py` (grid, keys, residuals, errors) |
| `ada_schema1_static.patch` | `api.py` (`single_step`, file names, worker cap), `scan_helpers.py` (filter fix) |

**Size:** about 230 lines of code added across the three patches, plus docstrings, partly
replacing existing code. That is about twice the earlier estimate of 115 lines, mainly because the
pairing code was rewritten to serve both the ratio and the difference.

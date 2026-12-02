# Filesorter sorter_schema 3–5 in ADA

**ADA had only been fitted to sorter_schema 2.** From sorter_schema 3 on (UDQS-DAQ
`utils/FileSorter/FileSorter.py`, `sort_and_compress_CAEN`) the filesorter writes its attributes on the
controller group instead of on each sorted dataset, and its shot statistics as two datasets for all
channels:

```
Event_n/Caen_DT5730SB/CH1 !S1           (180,)          no attributes
Event_n/Caen_DT5730SB/bin_n, bin_std    (2, 3, 180)     (state S1 / !S1, channel, bin)
Event_n/Caen_DT5730SB attributes: sorter_schema, bins_per_turn, bin_offset, scans_to_skip, pumped_state ('!S1'),
    bin_channels, ref_normalized, dark_subtracted, move_margin_s, motion_margin_s,
    moving_shots_dropped, shots_to_previous_event, shots_from_next_event (+ the DAQ's proc_time, rep_rate, timestamp)
```

Run on these files, ADA (`main` included) would have handled them as follows (checked on synthetic runs):
- `bin_n` / `bin_std` would be averaged as if they were signals, with no `_shot_err`.
- Every group attribute would become a per-event dataset, and the array ones would be averaged too (`bin_channels_mean`, `ref_normalized_mean`).
- None of the attributes would reach the reduced or model datasets.
- The pumped direction and `bin_offset` would fall back to ADA's defaults. Those happen to agree with the filesorter today, but only by coincidence.

## What changes

All of it applies only to a controller group with `sorter_schema` ≥ 3. Other files take the same
path as before.

1. **Group attributes on the sorted datasets** (`meta_helpers.py`: `sorter_constants`,
   `PER_EVENT_GROUP_ATTRS`, `_snapshot`; `vds_helpers.py`: `process_event_group`).
   - **Constants become dataset attributes.** Every group attribute is a run constant except the per-event values in `PER_EVENT_GROUP_ATTRS`. The constants are put on the group's sorted datasets (`CH… S1`, `CH… !S1`), as sorter_schema 2 had them, and no longer become per-event datasets. Everything built for sorter_schema 2 then applies:
     - the attributes are copied onto every reduced and model dataset;
     - values that change within a run (first, middle and last event of every file) are named in `ada_varying_attrs`, with a warning;
     - `pumped_member` comes from `pumped_state`;
     - the model takes `bin_offset` (and the `bins_per_turn` check) from the data.
   - **Per-event values stay per-event datasets:** `moving_shots_dropped`, `shots_to_previous_event`, `shots_from_next_event`, `proc_time`, `rep_rate`, `timestamp`, `position`, and the reference level `REF: Average` / `REF: STD` (written by the filesorter before sorter_schema 3 and requested back, see the board).
   - **New attributes from later filesorters** are carried and checked without an ADA change. A new per-event value would be reported as not constant until it is added to `PER_EVENT_GROUP_ATTRS`.
2. **Shot statistics** (`scan_helpers.py`: `is_bin_stats`, `shot_stats`).
   - `bin_n` / `bin_std` are never reduced or modelled, and an explicit request is refused.
   - `_shot_err` reads them. The state comes from `S1` / `!S1` in the name and the channel from the attribute `bin_channels`. If `bin_channels` changes within the run, that array gets no `_shot_err`.
   - The sorter_schema 2 `bin_stats/` path is unchanged.
3. **Reference normalization** (`api.py`: `warn_ref_normalized`). ADA never divides by the
   reference channel by itself: `reference_arrays` is the ratio of the chopper states. A ratio
   that divides a channel listed in `ref_normalized` by another channel now gives a warning.

The `ada_schema` stays 2: the reduced and model files have the same layout as for sorter_schema 2.

## Before and after, for a sorter_schema 5 run

| | Before (would have been) | After |
|---|---|---|
| Virtual `CH1 !S1` | no attributes | `sorter_schema=5, bin_offset=0.5, bins_per_turn=180, pumped_state='!S1', bin_channels=[0,1,2], ref_normalized=[1], dark_subtracted='pump_on', scans_to_skip, move_margin_s, motion_margin_s` |
| Virtual `pumped_state`, `bin_offset`, `bin_channels`, … | per-event datasets | gone (now dataset attributes) |
| Virtual `moving_shots_dropped`, … | per-event datasets | unchanged |
| Reduced `bin_n_mean`, `bin_std_mean`, `bin_channels_mean`, `ref_normalized_mean`, constants per step | written | gone |
| Reduced `CH1 !S1-S1_diff_mean` | `pumped_from` = default | attributes above, `pumped_from="attribute 'pumped_state'"` |
| Reduced / model `…_shot_err` | missing | written |
| Model | `bin_offset_from='default'` | `bin_offset_from='data'` |

## Verification

**Runs sorted by the DAQ's own filesorter.** Synthetic raw DAQ files were sorted by
`sort_and_compress_CAEN` of UDQS-DAQ (commit 07b0796), with the angle decoder replaced. 32 checks
pass, among them:
- the attributes above, per-event values kept as datasets, and nothing of `bin_*` reduced or modelled;
- `_shot_err` equal to √(Σ std²/n)/K computed from `bin_n` / `bin_std`;
- across 40 identical rows, the scatter of the means divided by `_shot_err` is 1.01–1.02 for a state, the difference and the ratio, and 0.95–1.15 for the model coefficients;
- the pumped change recovered (I0 −15.01, I4c 6.03, I4s 3.02 for −15, 6, 3);
- a dark present in one file only is reported, and `pumped_state='S1'` swaps the difference while the ratio keeps its order;
- a changing `bin_channels` gives no `_shot_err`, and the reference warning fires;
- combining runs works.

**Unchanged for everything else.** `main`, `optimization` before this change, and this change were
run on runs from the old filesorter (no sorter attributes, `REF: Average`), sorter_schema 2 and a
Stresing PD layout, in mean and sum mode. This change gives the same datasets, values and attributes
as before.

**Known limit:** a bin with a single shot has no standard deviation, so `_shot_err` is NaN there.
The model's `_shot_err` is then NaN for all coefficients of that row (16 of 40 rows in the test,
with about 11 shots per bin and state).

import os
import gc
import re
import numpy as np
import h5py as h5
from concurrent.futures import ProcessPoolExecutor, as_completed
from multiprocessing import Manager, set_start_method
from tqdm import tqdm
import psutil
import dask.array as da
from dask.diagnostics import ProgressBar
import warnings

from .vds_helpers import (
    collect_from_meta,
    progress_bar,
    list_h5_datasets,
    _create_virtual_file,
)
from .mask_helpers import (get_scan_step_mask, get_scan_step_groups, calculate_chunk_size)
from .scan_helpers import (
    READ_BLOCK_BYTES,
    process_chunk,
    dry_run_process_chunk,
    find_dataset_containing,
    iterate_datasets,
    first_diff_index_simple,
    pair_name,
    pair_operation,
    is_bin_stats,
    shot_stats,
)
from .model_helpers import process_model_chunk, angle_grid_values, coefficient_keys
from .limits import ensure_open_file_limit
from .mask_helpers import binning_changed, write_binning, group_events
from .meta_helpers import RUN_METADATA

# Version of the layout of the reduced and model files written by this code, stored as the file
# attribute 'ada_schema'. 1: per-element counts '_n', '_diff' pairs, model metadata and errors.
# 2: the source attributes on every dataset (per member for pairs), 'pumped_member',
#    differences always pumped - unpumped, grid offset from the data, and shot-level errors
#    '_shot_err' from the filesorter's bin_stats.
ADA_SCHEMA = 2


def _text(v):
    return v.decode() if isinstance(v, bytes) else str(v)


def pumped_member(f, records, a, b):
    """(index, how) of the pumped array of a pair: 0 for a, 1 for b, or None if the pair is not
    two chopper states of one signal. Taken from the filesorter's 'pumped' attributes, else from
    its 'pumped_state' (matched to 'chopper_state' or to the S1 / !S1 name), else - files written
    before the filesorter recorded it - '!S1' is pumped."""
    attrs, varying = [], set()
    for x in (a, b):
        items, var = merged_items(source_attrs(f, x, records))
        attrs.append({k: v for k, v, dt in items})
        varying |= var
    tokens = [x.rsplit(' ', 1)[-1] for x in (a, b)]
    chopper = [_text(x['chopper_state']) if 'chopper_state' in x else None for x in attrs]
    is_states = (chopper[0] is not None and chopper[1] is not None and chopper[0] != chopper[1]) \
        or sorted(tokens) == ['!S1', 'S1']
    if not is_states:
        return None, ''
    unclear = varying & {'pumped', 'pumped_state', 'chopper_state'}
    if unclear:
        raise ValueError(f"Which state is pumped changes within the run ({', '.join(sorted(unclear))} of "
                         f"{a} / {b}); the pumped - unpumped direction is not defined")
    pa, pb = attrs[0].get('pumped'), attrs[1].get('pumped')
    if pa is not None and pb is not None and bool(pa) != bool(pb):
        return (0 if bool(pa) else 1), "attribute 'pumped'"
    states = {_text(x['pumped_state']) for x in attrs if 'pumped_state' in x}
    if len(states) > 1:
        raise ValueError(f"{a} and {b} disagree about pumped_state: {sorted(states)}")
    if states:
        ps = states.pop()
        for candidates in (chopper, tokens):
            if ps in candidates and candidates.count(ps) == 1:
                return candidates.index(ps), "attribute 'pumped_state'"
        raise ValueError(f"pumped_state {ps!r} matches neither {a} nor {b}")
    if sorted(tokens) == ['!S1', 'S1']:
        return tokens.index('!S1'), "default: '!S1' is pumped (no filesorter attributes)"
    return None, ''


def warn_ref_normalized(f, records, a, b):
    """Warn if the ratio a / b divides a channel the filesorter already divided by its reference
    channel (attribute ref_normalized, sorter_schema >= 4) by another channel."""
    ch = [re.match(r'CH(\d+) ', x.rsplit('/', 1)[-1]) for x in (a, b)]
    if ch[0] is None or ch[1] is None or ch[0].group(1) == ch[1].group(1):
        return
    done = merged_items(source_attrs(f, a, records))[0]
    normalized = [int(c) for k, v, dt in done if k == 'ref_normalized' for c in np.atleast_1d(v)]
    if int(ch[0].group(1)) in normalized:
        warnings.warn(f'{a} was already divided by the reference channel in the filesorter (ref_normalized); '
                      f'dividing it by {b} normalizes it twice', stacklevel=3)


def match_pairs(arrays, pairs):
    """[a, b] pairs of arrays that differ only by the two strings of a pair, e.g. 'X !S1' and
    'X S1' for ['!S1', 'S1'] (the matching reference_arrays always used)."""
    if pairs is None:
        return []
    if not isinstance(pairs[0], (list, tuple)):
        pairs = [pairs]
    found = []
    for nom, denom in pairs:
        for a in [arr for arr in arrays if nom in arr]:
            for b in [arr for arr in arrays if denom in arr]:
                if a.replace(nom, '') == b.replace(denom, '') and [a, b] not in found:
                    found.append([a, b])
    return found
from .meta_helpers import (copy_run_metadata, dataset_attr_records, merge_attr_lists, merged_items, pair_items,
                           source_attrs, write_items)


def create_virtual_file(runnr, dataDir, fileprefix='File', overwrite=None, n_workers=1, check_all_events=False):
    """
    Create (or combine) a virtual HDF5 dataset file for a run or multiple runs.

    If `runnr` is a single run identifier (string) this creates a single
    `Run-<runnr>_VirtualData.h5` file by scanning the files in
    `dataDir/Run-<runnr>`. If `runnr` is a list/tuple/ndarray of run ids the
    function ensures each run has a corresponding virtual file and then
    combines their virtual sources into a single combined virtual file
    `Run-<runnr1>-...-<runnrn>_VirtualData.h5`.

    Parameters:
    - runnr: str or sequence
        Single run identifier string or iterable of run identifier strings.
    - dataDir: str
        Directory containing `Run-<runnr>` subdirectories and HDF5 files.
    - fileprefix: str, optional
        Prefix of files to include (default 'File').
    - overwrite: bool or None, optional
        If True, overwrite existing virtual dataset files. If False, do not
        overwrite and only add missing sources. If None, prompt the user
        for interactive confirmation when necessary.
    - n_workers: int, optional
        Number of processes used to read the raw files, one file per process
        (default 1: read them one after the other). The result is the same
        for any value. With more than one, a script must make this call
        inside `if __name__ == '__main__':`, as for `compute_scan_avg`.
    - check_all_events: bool, optional
        Settings and dataset attributes (e.g. the filesorter's) are checked
        to be constant over the run; ones that are not are named in
        'ada_varying' / 'ada_varying_attrs' and reported with a warning. By
        default the first, middle and last event of every raw file are
        compared. True compares every event (about 1 ms per dataset and
        event, e.g. 1.5 minutes for 16,000 events with 6 datasets each).
    The filesorter's per-bin shot counts and standard deviations (the
    controller subgroup 'bin_stats' of sorter_schema 2; the datasets 'bin_n',
    'bin_std' from sorter_schema 3 on) become virtual datasets like the others;
    they are used for shot-level errors and never averaged as signals.
    From sorter_schema 3 on the filesorter writes its attributes on the
    controller group: the run constants among them are put on its sorted
    datasets ('CH1 S1', ...), as sorter_schema 2 had them, and no longer become
    per-event datasets; per-event values (moving_shots_dropped, ...) still do.

    Returns:
    - int
        Returns 1 when changes were written, 0 when no changes were needed.
    """
    # Support both single-run (string) and multi-run (sequence) inputs.
    # When a sequence is passed we ensure each run has a VDS and then
    # build a combined virtual file that concatenates their virtual sources.
    if isinstance(runnr, (list, tuple, np.ndarray)):
        if isinstance(runnr,tuple):
            runnr = np.array(runnr)
        runnr.sort()
        vds_files = []
        files_changed = 0
        for r in runnr:
            vds_files.append(os.path.join(dataDir, 'Run-' + r + '_VirtualData.h5'))
            files_changed += _create_virtual_file(r,dataDir, fileprefix=fileprefix, overwrite=overwrite, n_workers=n_workers,
                                                  check_all_events=check_all_events)
        run_str = "-".join(runnr)
        combined_vds = os.path.join(dataDir, f"Run-{run_str}_VirtualData.h5")
        if files_changed == 0 and os.path.exists(combined_vds) and not overwrite:
            print('No change to virtual files')
            return 0
        vsource_lists = {}
        scan_val_dict = {}
        # Metadata is read before the combined file is written: with a single run in the list
        # the combined file is the run's own virtual file, which is overwritten below.
        run_meta = h5.File(combined_vds + '.meta', 'w', driver='core', backing_store=False)
        for vfile in vds_files:
            with h5.File(vfile, 'r') as f:
                copy_run_metadata(f, run_meta)
                meta_grp = f["vds_metadata"]
                vsource_meta_names = collect_from_meta(meta_grp)
                for dataset_name in vsource_meta_names:
                    item = meta_grp[dataset_name]
                    filenames = [fn.decode("utf-8") for fn in item["filenames"][:]]
                    dset_names = [dn.decode("utf-8") for dn in item["dset_names"][:]]
                    shapes     = [tuple(s) for s in item["shapes"][:]]
                    dtypes     = [np.dtype(dt.decode("utf-8")) for dt in item["dtypes"][:]]
                    # Recreate the VirtualSource entries recorded in the
                    # per-run VDS metadata so we can assemble a combined
                    # VirtualLayout below.
                    vsources = [
                        h5.VirtualSource(fn, dset, shape=shape, dtype=dt)
                        for fn, dset, shape, dt in zip(filenames, dset_names, shapes, dtypes)
                    ]
                    vsource_lists.setdefault(dataset_name, []).extend(vsources)
                for dset_name in list_h5_datasets(f):
                    if dset_name.strip('/') not in vsource_meta_names and dset_name.strip('/') != 'scan_step_mask':
                        dset = f[dset_name]
                        if isinstance(dset, h5.Dataset):
                            arr = dset[()]
                            scan_val_dict.setdefault(dset_name, []).append(arr)
        records = dataset_attr_records(run_meta) or {}
        with h5.File(combined_vds, "w") as vds:
            meta_grp = vds.require_group("vds_metadata")
            for n_done, (dataset_name, vsource_list) in enumerate(vsource_lists.items(), 1):
                progress_bar(n_done, len(vsource_lists), prefix='Writing combined datasets', every=1)
                layout_shape = (len(vsource_list),) + vsource_list[0].shape
                layout = h5.VirtualLayout(shape=layout_shape, dtype=vsource_list[0].dtype)
                for idx, vs in enumerate(vsource_list):
                    layout[idx] = vs
                merge_attr_lists(records.get(dataset_name.strip('/'), []), vds.create_virtual_dataset(dataset_name, layout))
                # Record metadata describing the combined virtual sources
                # so the combined VDS can be introspected or reconstructed
                # later (e.g. filenames, dataset names, shapes, dtypes).
                filenames = np.array([vs.path.encode("utf-8") for vs in vsource_list])
                dset_names = np.array([vs.name.encode("utf-8") for vs in vsource_list])
                shapes = np.array([vs.shape for vs in vsource_list], dtype=np.int64)
                dtypes = np.array([str(vs.dtype).encode("utf-8") for vs in vsource_list])
                ds_grp = meta_grp.create_group(dataset_name)
                ds_grp.create_dataset("filenames", data=filenames)
                ds_grp.create_dataset("dset_names", data=dset_names)
                ds_grp.create_dataset("shapes", data=shapes)
                ds_grp.create_dataset("dtypes", data=dtypes)
            for dataset_name, arrays in scan_val_dict.items():
                vds.create_dataset(dataset_name, data=np.concatenate(arrays))
            # constant metadata: each run's settings, channel configuration and dataset attributes
            copy_run_metadata(run_meta, vds)
            run_meta.close()
        print(f"Combined virtual dataset written: {combined_vds}")
        return 1
    else:
        return _create_virtual_file(runnr,dataDir, fileprefix=fileprefix, overwrite=None, n_workers=n_workers,
                                    check_all_events=check_all_events)

def compute_scan_avg(runnr, dataDir, arrays, n_std_filter=1.0, use_mask=None, memory_fraction=0.001, sum_mode=True, n_workers=4, 
                     scan_step_array=None, n_scan_bins=None, reference_arrays=None, mask_before_binning=False,
                     difference_arrays=None, keep_pair_members=False, single_step=False,
                     reduced_name='ReducedScan'):
    """
    Compute scan-averaged datasets from a virtual dataset file and store the
    reduced scan results in a `Run-<runnr>_ReducedScan.h5` file.

    This function supports single or multiple run identifiers (which are
    combined into a single virtual file). It finds target datasets, applies a
    scan-step mask, and computes sums/medians or other aggregated quantities
    per scan-step using parallel worker processes. Temporary chunk files are
    created under `tmp_chunks_<run>` during processing and cleaned up on
    completion.

    Parameters:
    - runnr: str or sequence
        Run identifier or list/array of identifiers to combine.
    - dataDir: str
        Directory containing virtual and raw run files.
    - arrays: str or sequence
        Dataset path(s) inside the virtual HDF5 file to process.
    - n_std_filter: float, optional
        Number of standard deviations used to define an acceptance window
        around the median when filtering outliers (default 1.0).
    - use_mask: ndarray or None, optional
        Boolean mask, one entry per event (e.g. from `mask_data`), to select the
        events that go into the averages.
    - memory_fraction: float, optional
        No longer used; kept so existing calls keep working. (It set the chunk
        size for building the scan-step table, which is not built any more.)
    - sum_mode: bool, optional
        If True compute aggregated sums/Counts; otherwise do per-step storage.
    - n_workers: int, optional
        Maximum number of parallel worker processes to spawn.
    - scan_step_array: str or None, optional
        If provided, use this 1D dataset path inside the virtual file to
        compute scan steps via histogram binning instead of the existing
        `scan_step` dataset.
    - n_scan_bins: int or None, optional
        Number of bins to use when computing scan steps from `scan_step_array`.
    - reference_arrays: [str,str] or sequence of [str,str] or None, optional
        If provided, use these array pairs to compute per-scan-step reference
    - difference_arrays: [str,str] or sequence of [str,str] or None, optional
        Pairs of arrays matched like `reference_arrays`, e.g. ['!S1', 'S1'].
        For each pair the per-event difference is averaged and stored as
        '<name>_diff', e.g. 'Caen_DT5730SB/CH3 !S1-S1_diff_mean'. For the two
        chopper states of a signal it is always pumped - unpumped, whatever the
        order given, and the name follows that order: the pumped state comes
        from the filesorter's 'pumped' / 'pumped_state' attributes, or is '!S1'
        in files without them. It is recorded as 'pumped_member' (also on
        ratios). Other pairs give first - second.
        Can be combined with `reference_arrays` on the same arrays.
    - keep_pair_members: bool, optional
        If True, the arrays used in `reference_arrays` / `difference_arrays`
        pairs are also averaged on their own in the same pass (e.g.
        'CH3 S1_mean' next to 'CH3 !S1-S1_mean'). Default False: as before,
        paired arrays are only stored as the pair.
    - single_step: bool, optional
        If True, all events (those kept by `use_mask`) form one row, whatever
        their scan step: the average pattern of a whole run, or of a static run
        without scan steps. Not together with `scan_step_array`. The per-step
        'step_*' datasets are not copied, since they do not describe the row.
    - reduced_name: str, optional
        Output file name part: `Run-<runnr>_<reduced_name>.h5` (default
        'ReducedScan'), e.g. 'StaticScan' for a single_step average kept apart
        from the per-step results.
    - mask_before_binning: bool, optional
        Only with `scan_step_array` and `use_mask`. If True, the events removed by
        `use_mask` are left out before the bins are made, so the bin edges span
        the kept events only. If False (default) the edges span all events and
        the mask is applied afterwards, as before.
        The bin centres and edges are written to the reduced file as
        `step_<array>_bin_center` and `step_<array>_bin_edges`. In sum mode the
        averages are recomputed from all events whenever the bins differ from
        the ones the reduced file was made with.

    Returns:
    - None
        Results are written into `Run-<runnr>_ReducedScan.h5` inside `dataDir`.
        In mean mode every '<name>_mean' comes with '<name>_std' (scatter of the
        events kept by the outlier filter, divisor n) and '<name>_n' (number of
        events kept, per element), so '<name>_std / sqrt(<name>_n - 1)' is the
        standard error. If the raw files have the filesorter's shot counts and
        standard deviations per bin ('bin_stats', or 'bin_n' / 'bin_std'),
        '<name>_shot_err' is the shot-noise standard error of each mean,
        combined over the kept events; the statistics are not averaged themselves.
        Every dataset carries the attributes of its source data (e.g. the
        filesorter's). For a pair, attributes that differ between the two
        members (e.g. 'chopper_state') are stored as [first, second] arrays in
        'pair_members' order and named in 'member_attrs'.
    """
    # High-level steps:
    # 1. Expand input array/group paths to concrete dataset paths.
    # 2. Copy 1D scalar datasets straight into the reduced file.
    # 3. Compute the scan-step mask (can be combined with `use_mask`).
    # 4. Spawn parallel workers to process spatial chunks and write
    #    temporary HDF5 chunk files.
    # 5. Merge the chunk outputs back into the final reduced HDF5.
    
    # Determine file paths and prepare temporary directory
    if isinstance(runnr, (list, tuple, np.ndarray)):
        if isinstance(runnr,tuple):
            runnr = np.array(runnr)
        runnr.sort()
        run_str = "-".join(runnr)
        virtual_file_path = os.path.join(dataDir, f"Run-{run_str}_VirtualData.h5")
        scan_file_path = os.path.join(dataDir, f'Run-{run_str}_{reduced_name}.h5')
        tmp_dir = os.path.join(dataDir, f"tmp_chunks_{run_str}")
    # Single run case
    else:
        virtual_file_path = os.path.join(dataDir, 'Run-' + runnr + '_VirtualData.h5')
        scan_file_path = os.path.join(dataDir, f'Run-{runnr}_{reduced_name}.h5')
        tmp_dir = os.path.join(dataDir, f"tmp_chunks_{runnr}")

    # Every worker keeps all raw files of the run open while it reads (see limits.py)
    ensure_open_file_limit(virtual_file_path)
    
    # Step 1: Expand input array/group paths to concrete dataset paths.
    if not isinstance(arrays,(tuple,list,np.ndarray)):
        arrays = [arrays]
    with h5.File(virtual_file_path, "r") as f:
        expanded_arrays = []
        for arr in arrays:
            # Determine whether the given path is a Group or Dataset
            # inside the virtual file so we can expand groups into
            # a list of datasets to process.
            # (this used to test isinstance(type(...), ...), which is never true, so only '/'
            # worked)
            obj_type = f.get(arr, getclass=True) if arr not in ('/', '') else None
            internal = 'vds_metadata' in arr or arr.lstrip('/').startswith(RUN_METADATA)
            if arr == "/" or arr == "":
                expanded_arrays.extend(list_h5_datasets(f, "/"))
            elif obj_type is not None and issubclass(obj_type, h5.Group) and not internal:
                expanded_arrays.extend(list_h5_datasets(f, arr))
            elif obj_type is not None and issubclass(obj_type, h5.Dataset) and not internal:
                if is_bin_stats(arr):
                    raise ValueError(f"{arr} holds shot statistics, which are not averaged as signals")
                expanded_arrays.append('/' + arr.lstrip('/'))
            else:
                raise ValueError(f"Invalid array/group path: {arr}")
    gc.collect()
    # shot statistics (bin_stats) are not signals: they go into the '_shot_err' of their arrays
    arrays = [arr for arr in expanded_arrays if not is_bin_stats(arr)]

    print(f"Found {len(arrays)} datasets to process.")
    
    # Step 2: Copy 1D scalar datasets straight into the reduced file.
    # By default create `scan_step_mask` using the existing `scan_step`
    # dataset. If `scan_step_array` is provided it will be used to build
    # the scan steps by histogram-binning that 1D array (one bin == one
    # scan step). Optionally provide `n_scan_bins` to override bin count.
    mask_first = bool(mask_before_binning) and scan_step_array is not None and use_mask is not None
    if single_step:
        if scan_step_array is not None:
            raise ValueError("single_step and scan_step_array cannot be combined")
        with h5.File(virtual_file_path, 'r') as f:
            groups = group_events(np.zeros(f['eventnr'].shape[0], dtype=np.int64), 1)   # one row
    else:
        groups = get_scan_step_groups(runnr, dataDir, scan_step_array=scan_step_array, n_scan_bins=n_scan_bins,
                                      use_mask=use_mask if mask_first else None)
    
    # Check validity of computed mask
    if isinstance(use_mask, np.ndarray):
        if use_mask.sum() == 0:
            raise ValueError("Mask has no truth values")
        groups = groups.filtered(use_mask)
    n_steps, n_events = groups.n_steps, groups.n_events
    if n_steps == 0 or groups.counts.sum() == 0:
        raise ValueError("No events to average: the run has no scan steps (use single_step=True for a "
                         "run without them) or the mask removes every event")
    # `mask` is a boolean array (per-scan-step) used to include/exclude
    # events during aggregation. If `use_mask` is provided it is applied
    # elementwise (logical AND) with the computed mask.

    # Copy/appended 1D datasets directly
    with h5.File(virtual_file_path, "r") as f_in, h5.File(scan_file_path, "a") as f_out:
        one_d_arrays = []
        binning_records = []
        for arr_name in arrays:
            data = f_in[arr_name]
            if arr_name.endswith(('_bin_center', '_bin_edges')) and arr_name.lstrip('/').startswith('step_'):
                binning_records.append(arr_name)     # written later with the bins of this call
                continue
            if single_step and arr_name.lstrip('/').startswith('step_'):
                binning_records.append(arr_name)     # per-step values: they do not describe the row
                continue
            if data.ndim == 1:
                one_d_arrays.append(arr_name)
                print(f'Processing array: {arr_name}')
                existing_len = f_out[arr_name].shape[0] if arr_name in f_out else 0
                new_data_len = data.shape[0] - existing_len
                if new_data_len <= 0:
                    continue
                data_array = data[existing_len:]
                if data.dtype == 'O':
                    dtype = h5.string_dtype(encoding='ascii')
                else:
                    dtype = data.dtype
                if arr_name in f_out:
                    existing_data = f_out[arr_name][:]
                    data_array = np.concatenate([existing_data, data_array])
                if arr_name in f_out:
                    del f_out[arr_name]
                f_out.create_dataset(arr_name, shape=data_array.shape, dtype=dtype, data=data_array)
        records = dataset_attr_records(f_in)
        for arr_name in one_d_arrays:
            merge_attr_lists(source_attrs(f_in, arr_name, records), f_out[arr_name])
        copy_run_metadata(f_in, f_out)
        arrays = [arr for arr in arrays if arr not in one_d_arrays and arr not in binning_records]
    
    # 1D datasets are handled above (copied/appended) — remove them from
    # the list of arrays requiring spatial aggregation.
    if not arrays:
        print("All datasets were 1D — processing complete.")
        return
    
    # Pairs: ratio (reference_arrays) and/or difference (difference_arrays) of matching arrays
    ratio_pairs = match_pairs(arrays, reference_arrays)
    diff_pairs = [(a, b, 'difference') for a, b in match_pairs(arrays, difference_arrays)]
    # A difference of chopper states is always pumped - unpumped; a ratio keeps the order given
    # (its second array is the reference). Which array is pumped is recorded for both.
    pumped = {}
    with h5.File(virtual_file_path, 'r') as f:
        records = dataset_attr_records(f)
        for k, pair in enumerate(diff_pairs):
            idx, how = pumped_member(f, records, pair[0], pair[1])
            if idx == 1:
                diff_pairs[k] = (pair[1], pair[0], 'difference')
            if idx is not None:
                pumped[pair_name(diff_pairs[k])] = (diff_pairs[k][0], how)
        for pair in ratio_pairs:
            idx, how = pumped_member(f, records, pair[0], pair[1])
            if idx is not None:
                pumped[pair_name(pair)] = (pair[idx], how)
            warn_ref_normalized(f, records, pair[0], pair[1])
    paired = {x for pair in ratio_pairs + diff_pairs for x in pair[:2]}
    if not keep_pair_members:
        arrays = [arr for arr in arrays if arr not in paired]      # as before: only the pair
    arrays = arrays + ratio_pairs + diff_pairs

    # Make an array of array names
    array_names = [pair_name(arr) for arr in arrays]

    # The bins of this call; in sum mode, start again if they differ from the stored ones
    with h5.File(scan_file_path, 'a') as f_out:
        existing = [arr_name.lstrip('/') + suffix for arr_name in array_names for suffix in ('_sum', '_count')
                    if arr_name.lstrip('/') + suffix in f_out]
        if sum_mode and existing and binning_changed(f_out, scan_step_array, groups.bin_edges, mask_first):
            print('The scan-step bins differ from those of the existing reduced file: '
                  'recomputing the sums from all events')
            for key in existing:
                del f_out[key]
        write_binning(f_out, scan_step_array, groups.bin_edges, mask_first)

    # Step 3: Compute the scan-step mask (can be combined with `use_mask`).
    remaining_events = []
    if sum_mode:
        with h5.File(scan_file_path, 'a') as f_out:
            for arr_name in array_names:
                matches = find_dataset_containing(f_out, arr_name)
                if matches:
                    if 'Events' in f_out[matches[0]].attrs.keys():
                        remaining_events.append(f_out[matches[0]].attrs['Events'])
                    else:
                        remaining_events.append(0)
                else:
                    remaining_events.append(0)
    else:
        remaining_events = np.zeros(len(arrays))
    
    # Remove any existing temporary chunk files
    if os.path.exists(tmp_dir):
        for filename in os.listdir(tmp_dir):
            file_path = os.path.join(tmp_dir, filename)
            if os.path.isfile(file_path):
                os.remove(file_path)
    os.makedirs(tmp_dir, exist_ok=True)

    # Measure per-worker memory usage via a dry-run
    set_start_method("spawn", force=True)
    print('Measuring worker size')
    with Manager() as manager:
        max_mem = 0
        
        # Run a single dry-run worker to estimate per-worker memory needs.
        with ProcessPoolExecutor(max_workers=1) as executor:
            futures = [
                executor.submit(
                    dry_run_process_chunk, 0, [0,0,0,0], None, arrays, remaining_events, virtual_file_path, tmp_dir,
                    sum_mode, n_std_filter
                )
            ]
            for future in as_completed(futures):
                mem = future.result()
                if mem > max_mem:
                    max_mem = mem
    # A worker holds the events of one scan step at a time. Add that block (and the temporary
    # copies made while filtering/averaging it) to the measured size of an idle worker.
    largest_step = int(groups.counts.max()) if n_steps else 0
    with h5.File(virtual_file_path, 'r') as f:
        row_bytes = 0
        has_stats = False
        for arr in arrays:
            for name in (arr[:2] if isinstance(arr, (list, tuple)) else [arr]):
                if f[name].ndim > 1:
                    row_bytes = max(row_bytes, int(np.prod(f[name].shape[1:])) * 8)
                has_stats = has_stats or shot_stats(f, name) is not None
    block_mem = largest_step * row_bytes / (1024 ** 2)
    # ... plus the batch of events a worker reads at once (the array and its reference array,
    # and their shot counts and standard deviations if there are any)
    read_mem = (6 if has_stats else 2) * max(READ_BLOCK_BYTES / (1024 ** 2), block_mem)
    max_mem = max_mem * 2 + read_mem + 6 * block_mem
    print(f'Assuming worker size {max_mem:.2f} MB (largest scan step: {largest_step} events, {block_mem:.2f} MB)')
    # Run a single dry-run worker to estimate per-worker memory needs.
    # This allows computing a safe number of parallel workers given
    # current available system memory.

    # Determine safe number of workers based on available memory
    available_mem = psutil.virtual_memory().available / (1024 ** 2) * 0.8
    safe_n_workers = max(1, int(available_mem // max_mem))
    if n_workers > safe_n_workers:
        print(f'Can not allocate {n_workers} workers. Using maximum workers {safe_n_workers}')
        n_workers = safe_n_workers
    n_workers = max(1, min(n_workers, n_steps))          # never more tasks than rows
    indices_chunks = np.array_split(np.arange(n_steps), n_workers)
    # Each task only gets the event numbers of its own steps
    events_chunks = [[groups.events(i) for i in chunk] for chunk in indices_chunks]
    
    # Step 4: Spawn parallel workers to process spatial chunks and write
    with Manager() as manager:
        # Setup shared counters and locks for progress tracking
        dataset_counters = {arr: manager.Value('i', 0) for arr in array_names}
        dataset_locks = {arr: manager.Lock() for arr in array_names}
        dataset_totals = {arr: n_steps for arr in array_names}
        tmp_paths = []
        tmp_indices = []
        arr_names = []

        # Spawn parallel workers to process spatial chunks and write
        with ProcessPoolExecutor(max_workers=n_workers) as executor:
            futures = []
            for arr_name, arr, remaining_idx in zip(array_names, arrays, remaining_events):
                for idx, chunk in enumerate(indices_chunks):
                    futures.append(
                            executor.submit(
                                process_chunk, idx, chunk, events_chunks[idx], arr, remaining_idx,
                                virtual_file_path, tmp_dir, sum_mode, n_std_filter,
                                dataset_counters[arr_name], dataset_locks[arr_name]
                            )
                    )
            active_bars = {}

            # Monitor progress and update progress bars
            while any(not f.done() for f in futures):
                for arr in array_names:
                    with dataset_locks[arr]:
                        val = dataset_counters[arr].value
                    total = dataset_totals[arr]
                    if val >= total and arr in active_bars:
                        active_bars[arr].update(total-active_bars[arr].n)
                        active_bars[arr].close()
                        del active_bars[arr]
                        continue
                    if 0 < val < total:
                        if arr not in active_bars:
                            active_bars[arr] = tqdm(total=total, desc=f"Processing {arr}", unit='Steps')
                        bar = active_bars[arr]
                        delta = val - bar.n
                        if delta > 0:
                            bar.update(delta)

            # Close any progress bars that remain open after workers finish.
            for bar in active_bars.values():
                bar.close()

            # Collect results from completed futures
            for future in as_completed(futures):
                fut_tmp_paths, fut_indicies, arr_name = future.result()
                tmp_paths.append(fut_tmp_paths)
                tmp_indices.append(fut_indicies)
                arr_names.append(arr_name)
    
    # Step 5: Merge the chunk outputs back into the final reduced HDF5.
    with h5.File(scan_file_path, 'a') as f_out:
        for tmp_path, chunk_indices, arr_name in zip(tmp_paths, tmp_indices, arr_names):
            with h5.File(tmp_path, 'r') as f_tmp:
                # Check if the chunk processing was completed successfully
                if not f_tmp.attrs.get('done', False):
                    print(f"[Merge] Skipping incomplete chunk {tmp_path}")
                    continue
                
                # Merge datasets from the temporary chunk file into the final output
                for key, dset_tmp in iterate_datasets(f_tmp):
                    
                    # Create or resize the output dataset as needed
                    if key not in f_out:
                        chunks = (min(1000,n_steps),) + dset_tmp.shape[1:]
                        f_out.create_dataset(
                            key,
                            shape=(n_steps,) + dset_tmp.shape[1:],
                            dtype=dset_tmp.dtype,
                            chunks=chunks,
                            maxshape=(None,) + dset_tmp.shape[1:],
                        )
                    else:
                        if f_out[key].shape[0] < n_steps:
                            f_out[key].resize((n_steps,) + dset_tmp.shape[1:])
                    
                    # Merge data from the temporary dataset into the output dataset
                    dset_out = f_out[key]
                    dset_out.attrs.modify('Events', n_events)
                    for local_idx, global_idx in zip(range(dset_tmp.shape[0]), chunk_indices):
                        # Handle sum/Count datasets by accumulating values
                        if key.endswith('_count') or key.endswith('_sum'):
                            if dset_out.ndim == 1:
                                dset_out[global_idx] += dset_tmp[local_idx]
                            else:
                                dset_out[global_idx, ...] += dset_tmp[local_idx, ...]
                        # Handle mean/median datasets by direct assignment
                        else:
                            if dset_out.ndim == 1:
                                dset_out[global_idx] = dset_tmp[local_idx]
                            else:
                                dset_out[global_idx, ...] = dset_tmp[local_idx, ...]
            print(f"[Merge] Finished merging {tmp_path}")
            os.remove(tmp_path)

    # The reduced datasets carry the attributes of the datasets they were made from
    with h5.File(virtual_file_path, 'r') as f_in, h5.File(scan_file_path, 'a') as f_out:
        records = dataset_attr_records(f_in)
        for arr, arr_name in zip(arrays, array_names):
            op = pair_operation(arr)
            if op:
                # attributes the members share are kept; ones that differ (chopper_state, pumped)
                # become two-element arrays in pair_members order
                items, varying = pair_items(source_attrs(f_in, arr[0], records), source_attrs(f_in, arr[1], records))
            else:
                items, varying = merged_items(source_attrs(f_in, arr, records))
            units = [k for k, v, dt in items if k.lower() in ('unit', 'units')]
            provenance = {'pair_operation': op or '', 'n_std_filter': float(n_std_filter), 'sum_mode': bool(sum_mode)}
            if op:
                provenance['pair_members'] = np.array([a.lstrip('/') for a in arr[:2]], dtype=h5.string_dtype())
                if arr_name in pumped:
                    provenance['pumped_member'] = pumped[arr_name][0].lstrip('/')
                    provenance['pumped_from'] = pumped[arr_name][1]
            for suffix in ('_sum', '_mean', '_std', '_shot_err', '_count', '_n'):
                if arr_name + suffix in f_out:
                    dset = f_out[arr_name + suffix]
                    no_unit = op == 'ratio' or suffix in ('_count', '_n')     # a ratio and a count have no unit
                    for k in [k for k in dset.attrs if no_unit and k.lower() in ('unit', 'units')]:
                        del dset.attrs[k]
                    write_items(dset, items, varying, drop=units if no_unit else ())
                    for k, v in provenance.items():
                        dset.attrs[k] = v
        f_out.attrs['ada_schema'] = ADA_SCHEMA
        f_out.attrs['single_step'] = bool(single_step)
    
    # remove the contents of the temporary directory
    for filename in os.listdir(tmp_dir):
        file_path = os.path.join(tmp_dir, filename)
        if os.path.isfile(file_path):
            os.remove(file_path)
    os.rmdir(tmp_dir)
    gc.collect()

def compute_model(runnr, dataDir, arrays, n_workers=6, method='projection', 
                harmonics=(0,4,8), reg=1e-8, robust=False, 
                use_scan_avg=False, angle_index = 1, angle_grid='legacy', bin_offset=None,
                reduced_name='ReducedScan', model_name='ModelData'):
    """
    Compute model parameters from angular-resolved datasets using parallel
    processing and write results to `Run-<runnr>_ModelData.h5`.

    This function reads datasets from the virtual dataset file and computes
    model coefficients (for example via projection) for each spatial index.
    It splits the work into chunks, launches worker processes that run
    `process_model_chunk`, and merges chunk outputs into a final model HDF5
    file. Temporary chunk files are written under `tmp_chunks_<run>`.

    Parameters:
    - runnr: str or sequence
        Single run identifier or iterable of runs to combine.
    - dataDir: str
        Directory containing the run virtual file and where model output is
        written.
    - arrays: sequence
        List of dataset paths (within virtual file) to model.
    - n_workers: int, optional
        Number of parallel worker processes.
    - method: str, optional
        Modeling method name passed to `process_model_chunk` (e.g. 'projection').
    - harmonics: tuple, optional
        Harmonics to include in model fitting.
    - reg: float, optional
        Regularization parameter for model inversion.
    - weights: array-like or None, optional
        Per-angle weights passed to the chunk processing routine.
    - robust: bool, optional
        Whether to use robust fitting options.
    - use_scan_avg: bool, optional
        If True, use reduced-scan data during model calculations.
    - angle_index: int, optional
        Index of the angle dimension in the datasets (default 1).
    - angle_grid: 'legacy' or 'periodic', optional
        Angles assigned to the bins. 'legacy' (default, as before):
        linspace(0, 2 pi, n) with the end point included, which stretches the
        grid by one bin. 'periodic': bin centres 2 pi (b + bin_offset) / n of n
        equal bins over one turn; projection then sums over the bins.
    - bin_offset: float or None, optional
        Position of the angle inside a bin, in bins, for 'periodic'. None
        (default): the 'bin_offset' attribute the filesorter writes on the
        data (0.5 for its [b, b+1) bins), or 0.5 for data without it. A
        value given here is used, with a warning if the data says otherwise.
        With 'periodic', a 'bins_per_turn' attribute must match the number of
        bins.
    - reduced_name, model_name: str, optional
        File name parts: reads `Run-<runnr>_<reduced_name>.h5` (with
        use_scan_avg) and writes `Run-<runnr>_<model_name>.h5` (defaults
        'ReducedScan' and 'ModelData'), e.g. 'StaticScan' and 'StaticModel'.

    Returns:
    - None
        Model datasets are written into `Run-<runnr>_ModelData.h5`. Next to
        each '<name>' (coefficients, columns as in its 'harmonic_keys'
        attribute) the file holds '<name>_resid_rms' (rms over the angles of
        data - fit) and, for mean-mode reduced data, '<name>_err' (standard
        errors of the coefficients from '_std' and '_n', angle bins treated as
        independent; not for robust fits). With '<name>_shot_err' in the
        reduced data, '<name>_shot_err' holds the coefficients' shot-noise
        errors. Every dataset carries the attributes of its source data.
    """
    # Determine file paths and prepare temporary directory
    if isinstance(runnr, (list, tuple, np.ndarray)):
        if isinstance(runnr,tuple):
            runnr = np.array(runnr)
        runnr.sort()
        run_str = "-".join(runnr)
        run_prefix = f"Run-{run_str}"
        tmp_dir = os.path.join(dataDir, f"tmp_chunks_{run_str}")
    else:
        run_prefix = f"Run-{runnr}"
        tmp_dir = os.path.join(dataDir, f"tmp_chunks_{runnr}")

    # Define file paths
    virtual_file_path = os.path.join(dataDir,run_prefix + '_VirtualData.h5')
    model_file_path = os.path.join(dataDir, run_prefix + '_' + model_name + '.h5')
    reduced_scan_path = os.path.join(dataDir, run_prefix + '_' + reduced_name + '.h5')

    # Step 1: Expand input array/group paths to concrete dataset paths.
    if not isinstance(arrays,(tuple,list,np.ndarray)):
        arrays = [arrays]
    
    array_path = virtual_file_path if not use_scan_avg else reduced_scan_path
    # Every worker keeps all raw files of the run open while it reads (see limits.py)
    ensure_open_file_limit(array_path)
    with h5.File(array_path, "r") as f:
        expanded_arrays = []
        for arr in arrays:
            # Determine whether the given path is a Group or Dataset
            # inside the virtual file so we can expand groups into
            # a list of datasets to process.
            obj_type = f.get(arr, getclass=True)
            if arr in f and issubclass(obj_type, h5.Group) and 'vds_metadata' not in arr:
                datasets_list = list_h5_datasets(f, arr)
                # Check that the datasets have a name matching the expected '_mean' or '_sum' suffix
                # only include those datasets if they exist. otherwise use all datasets in the group
                valid_datasets = []
                for ds in datasets_list:
                    if re.match(r'.*(_mean|_sum)$', ds):
                        valid_datasets.append(ds)
                if len(valid_datasets) == 0:
                    valid_datasets = datasets_list
                expanded_arrays.extend(valid_datasets)
            elif arr == "/" or arr == "":
                datasets_list = list_h5_datasets(f, "/")
                valid_datasets = []
                for ds in datasets_list:
                    if re.match(r'.*(_mean|_sum)$', ds):
                        valid_datasets.append(ds)
                if len(valid_datasets) == 0:
                    valid_datasets = datasets_list
                expanded_arrays.extend(valid_datasets)
            elif arr in f and issubclass(obj_type, h5.Dataset) and 'vds_metadata' not in arr:
                expanded_arrays.append(arr)
            else:
                raise ValueError(f"Invalid array/group path: {arr}")
    gc.collect()
    # Use only datasets with expected suffixes if found otherwise try original list
    if len(expanded_arrays) != 0:
        arrays = expanded_arrays
    # shot statistics (bin_stats) are not signals
    arrays = [arr for arr in arrays if not is_bin_stats(arr)]
    
    # get the shape of the datasets and make sure the model_file is created
    with h5.File(array_path, 'r') as f_scan, h5.File(model_file_path, 'w') as f_m:
        # try candidate names: arr_name, arr_name + '_mean', arr_name + '_sum'
        candidates = [arrays[0], f"{arrays[0]}_mean", f"{arrays[0]}_sum"]
        dset = None
        for c in candidates:
            if c in f_scan:
                dset = f_scan[c]
                break
        if dset is None or not isinstance(dset, h5.Dataset):
            raise KeyError(f"Could not find reduced dataset for '{arrays[0]}' in {array_path}; tried: {candidates}")
        
        # Get shape from the first array
        shape = dset.shape
        del dset
    # Make some static arrays used in the modeling. The bin offset and the number of bins per turn
    # come from the filesorter's attributes on the data, if it wrote them.
    with h5.File(array_path, 'r') as f_scan:
        offsets, turns = set(), set()
        for arr_name in arrays:
            a = f_scan[arr_name].attrs
            if 'bin_offset' in a:
                offsets.add(float(a['bin_offset']))
            if 'bins_per_turn' in a:
                turns.add(int(a['bins_per_turn']))
    if len(offsets) > 1:
        raise ValueError(f"The arrays have different bin_offset attributes: {sorted(offsets)}")
    data_offset = offsets.pop() if offsets else None
    if bin_offset is None:
        bin_offset, offset_from = (data_offset, 'data') if data_offset is not None else (0.5, 'default')
    else:
        offset_from = 'argument'
        if data_offset is not None and not np.isclose(bin_offset, data_offset):
            warnings.warn(f"bin_offset={bin_offset} given, but the data's bin_offset attribute is {data_offset}; "
                          f"using {bin_offset}", stacklevel=2)
    periodic = angle_grid == 'periodic'
    if periodic and turns and turns != {shape[angle_index]}:
        raise ValueError(f"angle_grid='periodic' needs one full turn per row: the data has {shape[angle_index]} "
                         f"bins but bins_per_turn = {sorted(turns)}")
    angles = angle_grid_values(shape[angle_index], angle_grid, bin_offset)

    # Check all arrays have the same leading dimension
    arrays_to_remove = []
    with h5.File(array_path, 'r') as f_scan:
        for arr_name in arrays:
            dset = f_scan[arr_name]
            if dset.shape[angle_index] != shape[angle_index]:
                # Remove array from list if leading dimension does not match
                arrays_to_remove.append(arr_name)
    
    for arr_name in arrays_to_remove:
        arrays.remove(arr_name)
    
    # Prepare temporary directory
    if os.path.exists(tmp_dir):
        for filename in os.listdir(tmp_dir):
            file_path = os.path.join(tmp_dir, filename)
            if os.path.isfile(file_path):
                os.remove(file_path)
    os.makedirs(tmp_dir, exist_ok=True)

    # Prepare and launch worker processes
    n_workers = max(1, min(n_workers, shape[0]))          # never more tasks than rows
    indices_chunks = np.array_split(np.arange(shape[0]), n_workers)
    set_start_method("spawn", force=True)

    # Setup manager to track progress across workers
    with Manager() as manager:
        dataset_counters = {arr: manager.Value('i', 0) for arr in arrays}
        dataset_locks = {arr: manager.Lock() for arr in arrays}
        dataset_totals = {arr: shape[0] for arr in arrays}
        tmp_paths = []
        tmp_indices = []
        arr_names = []

        # Launch worker processes to compute model chunks
        with ProcessPoolExecutor(max_workers=n_workers) as executor:
            futures = []
            for arr_name in arrays:
                    for idx, chunk in enumerate(indices_chunks):
                        futures.append(
                            executor.submit(
                                process_model_chunk,
                                idx,
                                chunk,
                                arr_name,
                                angles,
                                virtual_file_path,
                                tmp_dir,
                                dataset_counters[arr_name],
                                dataset_locks[arr_name],
                                method=method,
                                harmonics=harmonics,
                                reg=reg,
                                weights=None,
                                robust=robust,
                                use_scan_avg=use_scan_avg,
                                reduced_scan_path=reduced_scan_path,
                                angle_index=angle_index,
                                periodic=periodic,
                            )
                        )
            active_bars = {}

            # Monitor progress of workers and update progress bars
            while any(not f.done() for f in futures):
                for arr in arrays:
                    with dataset_locks[arr]:
                        val = dataset_counters[arr].value
                    total = dataset_totals[arr]
                    if val >= total and arr in active_bars:
                        active_bars[arr].update(total-active_bars[arr].n)
                        active_bars[arr].close()
                        del active_bars[arr]
                        continue
                    if 0 < val < total:
                        if arr not in active_bars:
                            active_bars[arr] = tqdm(total=total, desc=f"Processing {arr}", unit='Steps')
                        bar = active_bars[arr]
                        delta = val - bar.n
                        if delta > 0:
                            bar.update(delta)

            # Close any remaining progress bars after completion
            for bar in active_bars.values():
                bar.close()

            # Collect results from completed futures
            for future in as_completed(futures):
                fut_tmp_paths, fut_indicies, arr_name = future.result()
                tmp_paths.append(fut_tmp_paths)
                tmp_indices.append(fut_indicies)
                arr_names.append(arr_name)

    with h5.File(model_file_path, 'a') as f_out:
        for tmp_path, chunk_indices, arr_name in zip(tmp_paths, tmp_indices, arr_names):
            with h5.File(tmp_path, 'r') as f_tmp:
                for key, dset_tmp in iterate_datasets(f_tmp):
                    if key not in f_out:
                        chunks = (min(1000,shape[0]),) + dset_tmp.shape[1:]
                        f_out.create_dataset(
                            key,
                            shape=(shape[0],) + dset_tmp.shape[1:],
                            dtype=dset_tmp.dtype,
                            chunks=chunks,
                            maxshape=(None,) + dset_tmp.shape[1:],
                        )
                    else:
                        if f_out[key].shape[0] < shape[0]:
                            f_out[key].resize((shape[0],) + dset_tmp.shape[1:])
                    dset_out = f_out[key]
                    for local_idx, global_idx in zip(range(dset_tmp.shape[0]), chunk_indices):
                        dset_out[global_idx, ...] = dset_tmp[local_idx, ...]
            print(f"[Merge] Finished merging {tmp_path}")
            os.remove(tmp_path)
    
    # if tmp directory is empty then remove it
    if os.path.exists(tmp_dir):
        if len(os.listdir(tmp_dir)) == 0:
            os.rmdir(tmp_dir)
    gc.collect()

    # Move the step values from the virtual file to the model file (not for a single-step average,
    # whose one row is not a scan step)
    single_row = False
    if use_scan_avg:
        with h5.File(reduced_scan_path, 'r') as f_red:
            single_row = bool(f_red.attrs.get('single_step', False))
    with h5.File(virtual_file_path, 'r') as f_vds, h5.File(model_file_path, 'a') as f_model:
        records = dataset_attr_records(f_vds)
        # Find all datasets in the top level of the virtual file starting with 'step_'
        for dset_name in list_h5_datasets(f_vds):
            if dset_name.startswith('/step_') and not single_row:
                data = f_vds[dset_name][:]
                if dset_name in f_model:
                    del f_model[dset_name]
                f_model.create_dataset(dset_name, data=data)
                merge_attr_lists(source_attrs(f_vds, dset_name, records), f_model[dset_name])
        copy_run_metadata(f_vds, f_model)

    # The model datasets carry the attributes of the datasets they were computed from
    with h5.File(array_path, 'r') as f_src, h5.File(model_file_path, 'a') as f_model:
        records = dataset_attr_records(f_src)
        keys = np.array(coefficient_keys(harmonics, method), dtype=h5.string_dtype())
        for arr_name in arrays:
            if arr_name not in f_model:
                continue
            sources = source_attrs(f_src, arr_name, records)
            has_err = arr_name + '_err' in f_model or arr_name + '_shot_err' in f_model
            fit = {'harmonics': np.asarray(harmonics, dtype=np.int64), 'harmonic_keys': keys, 'method': method,
                   'reg': float(reg), 'robust': bool(robust), 'angle_grid': angle_grid,
                   'bin_offset': float(bin_offset), 'bin_offset_from': offset_from, 'angles_rad': angles,
                   'source_dataset': arr_name.lstrip('/'),
                   'error_model': 'independent_bins' if has_err else 'none'}
            error_source = {'_err': "event scatter: '_std' / sqrt('_n' - 1) per bin",
                            '_shot_err': "shot statistics: '_shot_err' per bin, from the filesorter's bin_stats"}
            for suffix in ('', '_err', '_shot_err', '_resid_rms'):
                if arr_name + suffix in f_model:
                    dset = f_model[arr_name + suffix]
                    merge_attr_lists(sources, dset)            # the data's attributes, e.g. the filesorter's
                    for k, v in fit.items():
                        dset.attrs[k] = v
                    if suffix in error_source:
                        dset.attrs['error_source'] = error_source[suffix]
        f_model.attrs['ada_schema'] = ADA_SCHEMA

def mask_data(runnr, dataDir, mask, memory_fraction=0.001):
    if isinstance(runnr, (list, tuple, np.ndarray)):
        if isinstance(runnr,tuple):
            runnr = np.array(runnr)
        runnr.sort()
        run_str = "-".join(runnr)
        virtual_file_path = os.path.join(dataDir, f"Run-{run_str}_VirtualData.h5")
    else:
        virtual_file_path = os.path.join(dataDir, 'Run-' + runnr + '_VirtualData.h5')
    array_mask = None
    with h5.File(virtual_file_path, 'r') as f:
        dset = f['eventnr']
        chunk_shape = calculate_chunk_size(dset, memory_fraction=memory_fraction)
        dask_array = da.from_array(dset, chunks=chunk_shape)

        array_mask = da.ones(dask_array.shape[0], dtype='bool')
        for mask_key in mask.keys():
            if mask_key in f:
                mask_string = mask[mask_key]
                array = da.from_array(f[mask_key])
                evaluated_mask = eval(mask_string)
                if evaluated_mask.shape != array.shape:
                    raise ValueError(f"Mask shape {evaluated_mask.shape} does not match dataset shape {array.shape}")
                if evaluated_mask.dtype != 'bool':
                    raise ValueError(f"Mask for {mask_key} is not a boolean array")
                if not isinstance(evaluated_mask, da.Array):
                    raise ValueError(f"Mask for {mask_key} is not a dask array")
                array_mask *= evaluated_mask
            elif mask_key.lower() == 'condition':
                mask_string = mask[mask_key]
                m = re.match(r"(.+?)([<>=!]+)(.+)", mask_string.strip())
                if not m:
                    raise ValueError(f"Could not parse condition: {mask_string.strip()}")

                left_key, operator, right_key = [s.strip() for s in m.groups()]

                left_array = da.from_array(f[left_key], chunks=chunk_shape)
                right_array = da.from_array(f[right_key], chunks=chunk_shape)

                ops = {
                    "<": left_array < right_array,
                    "<=": left_array <= right_array,
                    ">": left_array > right_array,
                    ">=": left_array >= right_array,
                    "==": left_array == right_array,
                    "!=": left_array != right_array,
                }

                if operator not in ops:
                    raise ValueError(f"Unsupported operator {operator} in {mask_string.strip()}")

                evaluated_mask = ops[operator]

                if evaluated_mask.shape[0] == array_mask.shape[0]*2:
                    evaluated_mask = evaluated_mask[::2]

                array_mask &= evaluated_mask
            else:
                print(f"Group {mask_key} does not exist")

        with ProgressBar():
            print('Computing mask')
            array_mask = array_mask.compute()

    return array_mask
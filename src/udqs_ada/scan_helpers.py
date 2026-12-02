import h5py as h5
import numpy as np
import os
import re
import gc
import psutil
import dask.array as da

def first_diff_index_simple(a: str, b: str) -> int:
    return next((i for i, (x, y) in enumerate(zip(a, b)) if x != y), min(len(a), len(b)))

# How much of one array a worker reads from the virtual file in a single call. Every read of a
# virtual dataset costs time proportional to the number of events in the run, so reading the
# events of many scan steps together is far cheaper than one read per step.
READ_BLOCK_BYTES = 64 * 1024 * 1024


def pair_operation(arr):
    """'ratio' or 'difference' for a pair of arrays, None for a single array. Ratio pairs are
    [a, b] (as before); difference pairs are (a, b, 'difference')."""
    if not isinstance(arr, (list, tuple)):
        return None
    return arr[2] if len(arr) > 2 else 'ratio'


def pair_name(arr):
    """Output name of an array or a pair: 'X !S1-S1' for the ratio of 'X !S1' and 'X S1' (as
    before), 'X !S1-S1_diff' for their difference."""
    if not isinstance(arr, (list, tuple)):
        return arr
    name = arr[0] + '-' + arr[1][first_diff_index_simple(arr[0], arr[1]):]
    return name + '_diff' if pair_operation(arr) == 'difference' else name


def is_bin_stats(path):
    """True for the filesorter's per-bin shot statistics: the subgroup 'bin_stats' (sorter_schema 2)
    and the controller datasets 'bin_n', 'bin_std' (sorter_schema >= 3). They are not signals, so
    they are never averaged or modelled themselves."""
    path = '/' + path.strip('/')
    return '/bin_stats/' in path + '/' or path.rsplit('/', 1)[-1] in ('bin_n', 'bin_std')


def bin_stats_paths(arr):
    """Paths of the shot counts and standard deviations belonging to an array (sorter_schema 2):
    'G/X' -> ('G/bin_stats/X_n', 'G/bin_stats/X_std')."""
    parent, name = ('/' + arr.lstrip('/')).rsplit('/', 1)
    return parent + '/bin_stats/' + name + '_n', parent + '/bin_stats/' + name + '_std'


class _StatsView:
    """One channel and chopper state of 'bin_n' / 'bin_std' (events, state, channel, bin), read
    like a dataset of shape (events, bin)."""
    def __init__(self, dset, state, channel):
        self.dset, self.state, self.channel = dset, state, channel
        self.shape = dset.shape[:1] + dset.shape[3:]
        self.dtype = dset.dtype

    def __getitem__(self, sel):
        return np.asarray(self.dset[sel])[:, self.state, self.channel]


def shot_stats(f, arr):
    """(counts, std) of the shots in the bins of array `arr` of the virtual file f, each read like
    a dataset of the array's shape, or None if there are none:
    - sorter_schema 2: 'G/bin_stats/X_n' and '_std';
    - sorter_schema >= 3: 'G/bin_n' and 'G/bin_std', for the channel and state of 'G/CH<c> S1' or
      '!S1' (channels in the attribute bin_channels; not used if it changes within the run)."""
    pn, ps = bin_stats_paths(arr)
    if pn in f and ps in f:
        return f[pn], f[ps]
    parent, name = ('/' + arr.lstrip('/')).rsplit('/', 1)
    m = re.fullmatch(r'CH(\d+) (!?S1)', name)
    if m is None or parent + '/bin_n' not in f or parent + '/bin_std' not in f:
        return None
    attrs = f[arr].attrs
    varying = [x.decode() if isinstance(x, bytes) else str(x) for x in np.atleast_1d(attrs.get('ada_varying_attrs', []))]
    channels = [int(c) for c in np.atleast_1d(attrs.get('bin_channels', []))]
    if 'bin_channels' in varying or int(m.group(1)) not in channels:
        return None
    state, channel = ('S1', '!S1').index(m.group(2)), channels.index(int(m.group(1)))
    return _StatsView(f[parent + '/bin_n'], state, channel), _StatsView(f[parent + '/bin_std'], state, channel)


def shot_variance(data, n, std, op=None, ref=None, n_ref=None, std_ref=None):
    """Shot-noise variance of each event's value (per bin), from the shot counts and standard
    deviations of the bins: std^2/n for one array; the two added for a difference; propagated
    for a ratio. NaN where a bin has no shots."""
    with np.errstate(divide='ignore', invalid='ignore'):
        var = np.where(n > 0, std.astype(float) ** 2 / n, np.nan)
        if op is None:
            return var
        var_ref = np.where(n_ref > 0, std_ref.astype(float) ** 2 / n_ref, np.nan)
        if op == 'difference':
            return var + var_ref
        ratio = np.where(ref != 0, data / ref, np.nan)
        return ratio ** 2 * (var / data.astype(float) ** 2 + var_ref / ref.astype(float) ** 2)


def combine(data, ref, op):
    """Per-event value of a pair: data / ref (0 where ref is 0), or data - ref."""
    if op == 'difference':
        return data - ref
    return np.where(ref != 0, data / ref, 0)


def read_events(dset, events):
    """Rows `events` (ascending, unique) of an HDF5 dataset, read as a few contiguous slices
    where possible (events of neighbouring scan steps are usually neighbours in time)."""
    if len(events) == 0:
        return np.empty((0,) + dset.shape[1:], dtype=dset.dtype)
    breaks = np.nonzero(np.diff(events) != 1)[0] + 1
    if len(breaks) + 1 > max(8, len(events) // 4):
        return dset[events]                      # too fragmented: let h5py pick the rows
    starts = np.concatenate(([0], breaks))
    stops = np.concatenate((breaks, [len(events)]))
    parts = [dset[int(events[a]):int(events[b - 1]) + 1] for a, b in zip(starts, stops)]
    return parts[0] if len(parts) == 1 else np.concatenate(parts, axis=0)


def process_chunk(chunk_idx, chunk_indices, step_events, arr, remaining_idx, virtual_file_path, tmp_dir, sum_mode, n_std_filter, counter, lock, batch_size=10):
    # step_events: one array of event numbers (ascending) per entry of chunk_indices, i.e. only
    # the events of the steps this worker handles.
    ref_arr_available = isinstance(arr, (list, tuple))
    op = pair_operation(arr)
    arr_name = pair_name(arr)
    
    safe_arr_name = arr_name.replace('/', '_')
    tmp_path = os.path.join(tmp_dir, f"chunk_{chunk_idx}_{safe_arr_name.replace('/','_')}.h5")
    if os.path.exists(tmp_path):
        with h5.File(tmp_path, 'r') as f_tmp:
            if f_tmp.attrs.get('done', False):
                return tmp_path, chunk_indices, arr_name
            
    with h5.File(virtual_file_path, 'r', rdcc_nbytes=1024*1024, rdcc_nslots=1000, rdcc_w0=0) as f_in, h5.File(tmp_path, 'a', rdcc_nbytes=1024*1024, rdcc_nslots=1000, rdcc_w0=0) as f_tmp:
        if sum_mode:
            # Events before remaining_idx are already in the reduced file (resumed run)
            step_events = [ev[np.searchsorted(ev, remaining_idx):] for ev in step_events]
        
        if ref_arr_available:
            data = f_in[arr[0]]
            ref_data = f_in[arr[1]]
        else:
            data = f_in[arr]

        data_ndim = data.ndim
        _data_shape = data.shape
        _ref_shape = ref_data.shape if ref_arr_available else None

        if ref_arr_available:
            if _data_shape != _ref_shape:
                print(f"Warning: Shape mismatch between paired arrays '{arr[0]}' and '{arr[1]}'. Skipping chunk.")
                return tmp_path, chunk_indices, arr_name
            
        if data_ndim == 1 or 'scan_step_mask' in arr_name:
            return tmp_path, chunk_indices, arr_name

        chunk_shape = (1,) + _data_shape[1:]
        data_shape = (len(chunk_indices),) + _data_shape[1:]
        if sum_mode:
            sum_key = f"{arr_name}_sum"
            count_key = f"{arr_name}_count"
            f_tmp_sum = f_tmp.create_dataset(sum_key, shape=data_shape, dtype='f', chunks=chunk_shape)
            f_tmp_count = f_tmp.create_dataset(count_key, shape=(len(chunk_indices),), dtype='i')
        else:
            mean_key = f"{arr_name}_mean"
            f_tmp_mean = f_tmp.create_dataset(mean_key, shape=data_shape, dtype='f', chunks=chunk_shape)
            std_key = f"{arr_name}_std"
            f_tmp_std = f_tmp.create_dataset(std_key, shape=data_shape, dtype='f', chunks=chunk_shape)
            # events that went into each element of the mean (after the outlier filter)
            f_tmp_n = f_tmp.create_dataset(f"{arr_name}_n", shape=data_shape, dtype=np.int32, chunks=chunk_shape)

        # Shot statistics of the bins (filesorter 'bin_stats'), if every array involved has them:
        # the shot-noise standard error of each mean, '<name>_shot_err' (mean mode)
        stats = None
        if not sum_mode:
            found = [shot_stats(f_in, a) for a in (arr[:2] if ref_arr_available else [arr])]
            if all(x is not None and x[0].shape == _data_shape and x[1].shape == _data_shape for x in found):
                stats = found
                f_tmp_shot = f_tmp.create_dataset(f"{arr_name}_shot_err", shape=data_shape, dtype='f', chunks=chunk_shape)
        stats_batch = None

        # Events are read for a batch of steps at a time (see READ_BLOCK_BYTES); a batch always
        # holds at least one whole step.
        row_bytes = max(1, int(np.prod(_data_shape[1:])) * data.dtype.itemsize)
        events_per_read = max(1, READ_BLOCK_BYTES // row_bytes)
        batch_end = 0
        batch_events = np.empty(0, dtype=np.int64)
        data_batch = ref_batch = None

        local_count = 0
        for idx, i in enumerate(chunk_indices):
            if idx >= batch_end:
                # Start a new batch: take steps until the event budget is used up
                n_batch = len(step_events[idx])
                batch_end = idx + 1
                while batch_end < len(chunk_indices) and n_batch + len(step_events[batch_end]) <= events_per_read:
                    n_batch += len(step_events[batch_end])
                    batch_end += 1
                del data_batch, ref_batch, stats_batch
                batch_events = np.unique(np.concatenate(step_events[idx:batch_end])) if n_batch else np.empty(0, dtype=np.int64)
                data_batch = read_events(data, batch_events)
                ref_batch = read_events(ref_data, batch_events) if ref_arr_available else None
                stats_batch = [(read_events(dn, batch_events), read_events(ds, batch_events)) for dn, ds in stats] if stats else None

            indices = step_events[idx]
            rows = np.searchsorted(batch_events, indices)      # where this step's events sit in the batch
            shot_var = None
            if stats_batch is not None and len(indices):
                (n_a, s_a), *rest = [(n[rows], sd[rows]) for n, sd in stats_batch]
                if ref_arr_available:
                    (n_b, s_b), = rest
                    shot_var = shot_variance(data_batch[rows], n_a, s_a, op, ref_batch[rows], n_b, s_b)
                else:
                    shot_var = shot_variance(data_batch[rows], n_a, s_a)
            if sum_mode:
                if len(indices) == 0:
                    step_val = np.zeros(_data_shape[1:])
                else:
                    step_val = np.sum(combine(data_batch[rows], ref_batch[rows], op), axis=0) if ref_arr_available else np.sum(data_batch[rows], axis=0)
                f_tmp_sum[idx, :] = step_val
                f_tmp_count[idx] = len(indices)
            else:
                if len(indices) == 0:
                    mean_step = np.zeros(_data_shape[1:], dtype=float)
                    mean_std_step = np.zeros(_data_shape[1:], dtype=float)
                    n_step = np.zeros(_data_shape[1:], dtype=np.int32)
                    shot_err = np.full(_data_shape[1:], np.nan)
                elif len(indices) == 1:
                    mean_step = np.array(combine(data_batch[rows[0]], ref_batch[rows[0]], op), dtype=float) if ref_arr_available else np.array(data_batch[rows[0]], dtype=float)
                    mean_std_step = np.zeros_like(mean_step)
                    n_step = np.ones(_data_shape[1:], dtype=np.int32)
                    shot_err = np.sqrt(shot_var[0]) if shot_var is not None else None
                else:
                    block = combine(data_batch[rows], ref_batch[rows], op) if ref_arr_available else data_batch[rows]
                    n_std = n_std_filter
                    median_step = np.median(block, axis=0, keepdims=True)
                    std_step = np.std(block, axis=0, keepdims=True)
                    # widen the acceptance window in steps until every element has at least one
                    # valid sample. Window is median +/- std * n_std. Increase n_std in
                    # small increments (0.1) until all elements have at least one
                    # valid sample or until a reasonable cap is reached.
                    # (The window is always computed at least once: n_std_filter above the cap
                    # used to leave it undefined.)
                    max_n_std = 10.0
                    while True:
                        delta = std_step * n_std
                        lower = median_step - delta
                        upper = median_step + delta
                        mask_ok = (block >= lower) & (block <= upper)
                        valid_counts = np.sum(mask_ok, axis=0)
                        if np.all(valid_counts > 0):
                            break
                        n_std += 0.1
                        if n_std > max_n_std:
                            break
                    # mask out outliers and compute sums/stats on the retained samples
                    filtered_block = np.where(mask_ok, block, np.nan)
                    sums = np.nansum(filtered_block, axis=0, dtype=float)
                    sumsq = np.nansum(filtered_block**2, axis=0, dtype=float)
                    total_count = np.sum(~np.isnan(filtered_block), axis=0)
                    n_step = total_count.astype(np.int32)       # events kept per element
                    # guard against divide-by-zero (shouldn't happen because of the while condition)
                    total_count = np.where(total_count == 0, 1, total_count)
                    mean_step = sums / total_count
                    mean_std_step = np.sqrt(np.maximum(sumsq / total_count - mean_step**2, 0))
                    # shot-noise error of the mean of the kept events: sqrt(sum of their variances) / count
                    # (NaN where a kept event has no shot statistics for that bin)
                    shot_err = (np.sqrt(np.sum(np.where(mask_ok, shot_var, 0.0), axis=0)) / total_count
                                if shot_var is not None else None)
                    del block, filtered_block, mask_ok, median_step, std_step, valid_counts, sums, sumsq, total_count
                f_tmp_std[idx, :] = mean_std_step
                f_tmp_mean[idx, :] = mean_step
                f_tmp_n[idx, :] = n_step
                if stats is not None:
                    f_tmp_shot[idx, :] = shot_err
            local_count += 1
            if local_count % batch_size == 0 or idx == len(chunk_indices) - 1:
                with lock:
                    counter.value += local_count
                local_count = 0
            if sum_mode:
                del step_val, indices, rows
            else:
                del mean_step, mean_std_step, n_step, shot_var, indices, rows
            # No gc.collect() here: the arrays of a step are freed as soon as they are deleted
            # (numpy arrays have no reference cycles), while a full collection costs tens of
            # milliseconds - far more than the step itself. One collection per chunk follows below.
        del data_batch, ref_batch, stats_batch, batch_events
        if sum_mode:
            f_tmp_sum.flush()
            f_tmp_count.flush()
            del f_tmp_sum, f_tmp_count, data
            if ref_arr_available:
                del ref_data
        else:
            f_tmp_mean.flush()
            f_tmp_std.flush()
            f_tmp_n.flush()
            del f_tmp_mean, f_tmp_std, f_tmp_n, data
            if ref_arr_available:
                del ref_data
        f_in.flush()
        f_tmp.flush()
        gc.collect()

    with h5.File(tmp_path, 'a') as f_tmp:
        f_tmp.attrs['done'] = True
    return tmp_path, chunk_indices, arr_name

def dry_run_process_chunk(chunk_idx, chunk_indices, step_events, arrays, remaining_events, virtual_file_path, tmp_dir, sum_mode, n_std_filter, batch_size=10):
    proc = psutil.Process(os.getpid())
    mem = proc.memory_info().rss / (1024 ** 2)
    tmp_path = os.path.join(tmp_dir, f"chunk_{chunk_idx}.h5")
    for arr_name, remaining_idx in zip(arrays,remaining_events):
        if isinstance(arr_name, (list, tuple)):
            _arr_name = arr_name[0]
        else:
            _arr_name = arr_name
        with h5.File(virtual_file_path, 'r') as f_in, h5.File(tmp_path, 'a') as f_tmp:
            data = f_in[_arr_name]
            gc.collect()
            _mem = proc.memory_info().rss / (1024 ** 2)
            if _mem > mem:
                mem = _mem
        if isinstance(arr_name, (list, tuple)):
            with h5.File(virtual_file_path, 'r') as f_in, h5.File(tmp_path, 'a') as f_tmp:
                data = f_in[arr_name[1]]
                gc.collect()
                _mem = proc.memory_info().rss / (1024 ** 2)
                if _mem > mem:
                    mem = _mem
    return mem

def find_dataset_containing(h5group, substring):
    if substring[0] == '/':
        substring = substring[1:]
    matches = []
    def visitor(name, obj):
        if isinstance(obj, h5.Dataset) and substring in name and ('_sum' in name or '_count' in name):
            matches.append(name)
    h5group.visititems(visitor)
    return matches

def iterate_datasets(h5_group, path=""):
    for key in h5_group.keys():
        item = h5_group[key]
        item_path = f"{path}/{key}" if path else key
        if isinstance(item, h5.Dataset):
            yield item_path, item
        elif isinstance(item, h5.Group):
            yield from iterate_datasets(item, path=item_path)

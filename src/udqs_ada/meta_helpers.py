"""
Metadata that is constant over a run, carried from the raw files to the virtual, reduced and
model files.

Two kinds of metadata are propagated:

- Dataset attributes: the attributes of a raw dataset such as `/Event_<n>/Caen_DT5730SB/X`
  (units, column names, ...) are put on the datasets made from it: the virtual dataset
  `/Caen_DT5730SB/X`, the reduced `X_mean`, `X_std` and `X_sum`, and the model output.
- Run metadata: the root attributes of the raw files, the event attributes that are not scan
  values, and the subgroups of the controller groups (for example `Caen_DT5730SB/config` with
  the channel configuration). They are stored in the group `/run_metadata/Run-<runnr>`, one
  subgroup per run, so combined runs keep the settings of each run.

The raw files are not read event by event for this. The first and the last event of every file
are compared, which catches a setting that changes within a file or from one file to the next.
Anything that differs is kept with the value of the first event that has it and named in the
attribute `ada_varying` (run metadata) or `ada_varying_attrs` (a dataset), and a warning is
printed. Event attributes that change (an event counter, say) are per-event values rather than
settings and are left out without a warning.
"""
import os
import warnings

import h5py as h5
import numpy as np

RUN_METADATA = 'run_metadata'          # top-level group in the virtual, reduced and model files
EVENT_ATTRS = 'event_attrs'            # subgroup holding the constant event attributes
VARYING = 'ada_varying'                # run group attribute: items that were not constant
VARYING_ATTRS = 'ada_varying_attrs'    # dataset attribute: attributes that were not constant
DATASET_ATTRS = 'dataset_attrs'        # run subgroup: a copy of the dataset attributes
MAX_COPY_BYTES = 1 << 20               # subgroup datasets larger than this are not copied
BIN_STATS = 'bin_stats'                # controller subgroup with per-bin shot counts and std (data, not settings)
MEMBER_ATTRS = 'member_attrs'          # pair dataset attribute: attributes stored per member

# Event attributes that ADA already turns into per-event datasets
_SCAN_ATTRS = ('scan_step', 'scan_cycle')
_SCAN_SUFFIXES = ('_set_val', '_mon_val')

# From sorter_schema 3 on, the filesorter writes its attributes on the controller group instead of
# on each sorted dataset. All of them describe the run except these, which change from event to event.
PER_EVENT_GROUP_ATTRS = ('proc_time', 'rep_rate', 'timestamp', 'position', 'REF: Average', 'REF: STD',
                         'moving_shots_dropped', 'shots_to_previous_event', 'shots_from_next_event')


def sorter_constants(grp_attrs):
    """Names of the run-constant attributes of a controller group sorted with sorter_schema >= 3:
    they belong to its sorted datasets. Empty for any other group."""
    try:
        schema = int(grp_attrs.get('sorter_schema', 0))
    except (TypeError, ValueError):
        return set()
    if schema < 3:
        return set()
    return {k for k in grp_attrs.keys() if k not in PER_EVENT_GROUP_ATTRS}


def is_sorted_dataset(name):
    """A dataset the filesorter made, one per channel and chopper state: 'CH1 S1', 'CH1 !S1'."""
    return name.endswith(' S1') or name.endswith(' !S1')


# ====================================================================== attribute values
def attr_items(obj):
    """[(name, value, dtype)] of an object's attributes, keeping the stored data types."""
    out = []
    for k in obj.attrs.keys():
        out.append((k, obj.attrs[k], obj.attrs.get_id(k).dtype))
    return out


def _same(a, b):
    try:
        if isinstance(a, np.ndarray) or isinstance(b, np.ndarray):
            a, b = np.asarray(a), np.asarray(b)
            if a.shape != b.shape:
                return False
            if a.dtype.kind in 'fc' and b.dtype.kind in 'fc':
                return bool(np.array_equal(a, b, equal_nan=True))
            return bool(np.array_equal(a, b))
        if isinstance(a, float) and isinstance(b, float) and np.isnan(a) and np.isnan(b):
            return True
        return bool(a == b)
    except Exception:
        return False


def write_attrs(obj, items):
    """Write [(name, value, dtype)] onto an HDF5 object."""
    for k, v, dt in items:
        if k in obj.attrs:
            del obj.attrs[k]
        try:
            obj.attrs.create(k, v, dtype=dt)
        except (TypeError, ValueError):
            obj.attrs[k] = v


def copy_attrs(src, dst, skip=()):
    """Copy all attributes of src onto dst with their data types, except the names in skip."""
    write_attrs(dst, [it for it in attr_items(src) if it[0] not in skip])


# ====================================================================== reading raw files
def _event_keys(f):
    """Event group names of a file, ordered by event number."""
    keys = [k for k in f.keys() if k.startswith('Event_')]
    return sorted(keys, key=lambda k: int(k.split('_')[1]))


def _snapshot(f, event_key):
    """Flat dict of everything that should be constant, for one event of a raw file.

    Keys are tuples; values are (value, dtype) for attributes and (data, dtype, attrs) for
    datasets copied from subgroups."""
    snap = {}
    for k, v, dt in attr_items(f):
        snap[('file', '', k)] = (v, dt)
    event = f[event_key]
    for k, v, dt in attr_items(event):
        if k in _SCAN_ATTRS or k.endswith(_SCAN_SUFFIXES):
            continue
        snap[('event', '', k)] = (v, dt)
    for group in event.keys():
        grp = event[group]
        if not isinstance(grp, h5.Group):
            continue
        constants = sorter_constants(grp.attrs)
        group_items = [it for it in attr_items(grp) if it[0] in constants]
        for name in grp.keys():
            obj = grp[name]
            if isinstance(obj, h5.Dataset):
                # attributes of a data set that ADA turns into a virtual dataset
                for k, v, dt in attr_items(obj):
                    snap[('dset', group + '/' + name, k)] = (v, dt)
                # sorter_schema >= 3: the filesorter's attributes, kept on the group
                if group_items and is_sorted_dataset(name):
                    for k, v, dt in group_items:
                        snap[('dset', group + '/' + name, k)] = (v, dt)
            elif isinstance(obj, h5.Group) and name != BIN_STATS:
                # a settings subgroup such as config: copied whole (bin_stats is per-event data)
                def visit(rel, item, base=group + '/' + name):
                    path = base + ('/' + rel if rel else '')
                    if isinstance(item, h5.Group):
                        snap[('group', path, None)] = (None, None)
                        for k, v, dt in attr_items(item):
                            snap[('gattr', path, k)] = (v, dt)
                    elif isinstance(item, h5.Dataset):
                        if item.size * item.dtype.itemsize > MAX_COPY_BYTES:
                            return
                        snap[('data', path, None)] = (item[()], item.dtype)
                        for k, v, dt in attr_items(item):
                            snap[('gattr', path, k)] = (v, dt)
                visit('', obj)
                obj.visititems(visit)
    return snap


def _describe(key):
    kind, path, name = key
    if kind == 'file':
        return 'file attribute ' + name
    if kind == 'event':
        return 'event attribute ' + name
    if kind == 'dset':
        return path + ' attribute ' + name
    if kind == 'gattr':
        return path + ' attribute ' + name
    return path


class RunMetadata:
    """The constant metadata of one run, read from its raw files."""

    def __init__(self, items=None, varying=None):
        self.items = {} if items is None else items       # key -> stored value (see _snapshot)
        self.varying = set() if varying is None else varying

    def add(self, snap):
        first = not self.items
        for key, val in snap.items():
            if key not in self.items:
                if not first:
                    # missing in the events seen before: not constant
                    self.varying.add(key)
                self.items[key] = val
            elif not _same(self.items[key][0], val[0]):
                self.varying.add(key)

    # ------------------------------------------------------------------ dataset attributes
    def dataset_attrs(self):
        """{'Group/dataset': [(name, value, dtype)]}, with ada_varying_attrs where needed."""
        out, varying = {}, {}
        for (kind, path, name), (v, dt) in self.items.items():
            if kind != 'dset':
                continue
            out.setdefault(path, []).append((name, v, dt))
            if (kind, path, name) in self.varying:
                varying.setdefault(path, []).append(name)
        for path, names in varying.items():
            out[path].append((VARYING_ATTRS, np.array(sorted(names), dtype=object), h5.string_dtype()))
        return out

    def attr_lists(self, name):
        """Attributes for the derived dataset `name`, in the form merge_attr_lists takes."""
        items = self.dataset_attrs().get(name.strip('/'))
        return [items] if items else []

    # ------------------------------------------------------------------ run group
    def write(self, parent, run_name):
        """Write the run metadata into parent/run_name (replacing what was there)."""
        if run_name in parent:
            del parent[run_name]
        grp = parent.create_group(run_name)
        groups = sorted({path for (kind, path, _) in self.items if kind == 'group'}, key=lambda p: p.count('/'))
        for path in groups:
            grp.require_group(path)
        for key, val in self.items.items():
            kind, path, name = key
            if kind == 'file':
                write_attrs(grp, [(name, val[0], val[1])])
            elif kind == 'event' and key not in self.varying:
                # an event attribute that changes is a per-event value, not a setting
                write_attrs(grp.require_group(EVENT_ATTRS), [(name, val[0], val[1])])
            elif kind == 'data':
                if path in grp:
                    del grp[path]
                grp.create_dataset(path, data=val[0], dtype=val[1])
        for (kind, path, name), val in self.items.items():
            if kind == 'gattr' and path in grp:
                write_attrs(grp[path], [(name, val[0], val[1])])
        # The dataset attributes are also kept here, so later steps can read them without
        # opening the virtual datasets (which is slow for long runs)
        records = grp.create_group(DATASET_ATTRS)
        for path, items in self.dataset_attrs().items():
            write_attrs(records.require_group(path), items)
        varying = sorted(_describe(k) for k in self.varying if k[0] not in ('dset', 'event'))
        if varying:
            grp.attrs[VARYING] = np.array(varying, dtype=h5.string_dtype())
        return grp


def collect_run_metadata(file_list, progress=None, every_event=False):
    """Read the constant metadata of a run from its raw files and check that it is constant.
    By default the first, middle and last event of every file are compared; with
    every_event=True all events are (about 1 ms per dataset and event).
    progress(i, n) is called after each file."""
    meta = RunMetadata()
    seen_per_event = []
    for i, file in enumerate(file_list):
        with h5.File(file, 'r', swmr=True) as f:
            keys = _event_keys(f)
            sample = keys if every_event else keys[:1] + keys[len(keys) // 2:len(keys) // 2 + 1] + keys[-1:]
            for key in dict.fromkeys(sample):
                snap = _snapshot(f, key)
                meta.add(snap)
                seen_per_event.append(set(snap))
        if progress is not None:
            progress(i + 1, len(file_list))
    # an item missing from any event looked at is not constant
    for seen in seen_per_event:
        for key in meta.items:
            if key not in seen:
                meta.varying.add(key)
    for key in sorted(meta.varying, key=str):
        if key[0] != 'event':            # changing event attributes are simply left out
            warnings.warn('Not constant over the run, the first value is kept: ' + _describe(key), stacklevel=2)
    return meta


# ====================================================================== writing derived files
def write_run_metadata(vds, meta, runnr):
    """Write one run's metadata into /run_metadata/Run-<runnr>."""
    meta.write(vds.require_group(RUN_METADATA), 'Run-' + runnr)


def dataset_attr_records(f):
    """{'Group/dataset': [attribute list per run]} from the run_metadata of a file, or None if the
    file has no records (made before they were added)."""
    if RUN_METADATA not in f:
        return None
    out, found = {}, False
    for run in f[RUN_METADATA].values():
        if DATASET_ATTRS not in run:
            continue
        found = True
        def visit(name, obj):
            if isinstance(obj, h5.Group) and len(obj.attrs):
                out.setdefault(name, []).append(attr_items(obj))
        run[DATASET_ATTRS].visititems(visit)
    return out if found else None


def source_attrs(f, path, records):
    """Attribute lists of the dataset `path` of file f, for merge_attr_lists. Virtual datasets
    are looked up in the records rather than opened."""
    p = path.strip('/')
    if records is not None:
        if p in records:
            return records[p]
        if 'vds_metadata' in f and p in f['vds_metadata']:
            return []                    # virtual dataset whose raw data had no attributes
    if p in f and isinstance(f[p], h5.Dataset):
        return [attr_items(f[p])]
    return []


def copy_run_metadata(src, dst):
    """Copy /run_metadata (all runs) from one file to another, replacing runs already there."""
    if RUN_METADATA not in src:
        return
    out = dst.require_group(RUN_METADATA)
    for run in src[RUN_METADATA].keys():
        if run in out:
            del out[run]
        src.copy(src[RUN_METADATA][run], out, name=run)


def merge_dataset_attrs(sources, dst):
    """Put on dst the attributes of the source datasets. With several sources (combined runs, a
    ratio of two arrays), an attribute whose value differs between them keeps the first value and
    is listed in ada_varying_attrs; one missing from some sources is left out."""
    merge_attr_lists([attr_items(s) for s in sources if s is not None], dst)


def merge_attr_lists(sources, dst):
    """merge_dataset_attrs for attributes already read with attr_items."""
    if not sources:
        return
    items, varying = merged_items(sources)
    write_attrs(dst, items)
    if varying:
        dst.attrs[VARYING_ATTRS] = np.array(sorted(varying), dtype=h5.string_dtype())


def merged_items(sources):
    """(items, varying) for several attribute lists (combined runs): attributes missing from some
    source are left out; ones whose value differs keep the first value and are named in varying."""
    if not sources:
        return [], set()
    lists = [dict((k, (v, dt)) for k, v, dt in items if k != VARYING_ATTRS) for items in sources]
    varying = set()
    for items in sources:
        for k, v, dt in items:
            if k == VARYING_ATTRS:
                varying.update(str(x.decode() if isinstance(x, bytes) else x) for x in np.atleast_1d(v))
    items = []
    for k, (v, dt) in lists[0].items():
        if not all(k in other for other in lists[1:]):
            continue
        if not all(_same(v, other[k][0]) for other in lists[1:]):
            varying.add(k)
        items.append((k, v, dt))
    return items, varying


def attr_dict(sources):
    """{name: value} of the merged attributes of one dataset."""
    return {k: v for k, v, dt in merged_items(sources)[0]}


def pair_items(sources_a, sources_b, drop=()):
    """(items, varying) for a dataset made from two arrays (ratio or difference). Attributes equal
    for both members are kept as they are; scalar attributes that differ between the members (such
    as chopper_state or pumped) are stored as two-element arrays in member order and named in the
    attribute member_attrs. Names in `drop` are left out."""
    a, var_a = merged_items(sources_a)
    b, var_b = merged_items(sources_b)
    b = {k: (v, dt) for k, v, dt in b}
    items, varying, per_member = [], var_a | var_b, []
    for k, v, dt in a:
        if k in drop or k == MEMBER_ATTRS or k not in b:
            continue
        vb = b[k][0]
        if _same(v, vb):
            items.append((k, v, dt))
        elif np.ndim(v) == 0 and np.ndim(vb) == 0:
            pair = np.array([v, vb], dtype=h5.string_dtype() if isinstance(v, (str, bytes)) or isinstance(vb, (str, bytes)) else None)
            items.append((k, pair, pair.dtype))
            per_member.append(k)
        else:
            items.append((k, v, dt))
            varying.add(k)
    if per_member:
        items.append((MEMBER_ATTRS, np.array(sorted(per_member), dtype=object), h5.string_dtype()))
    return items, varying


def write_items(dst, items, varying, drop=()):
    """Write merged attributes (and the list of varying ones) onto a dataset."""
    write_attrs(dst, [it for it in items if it[0] not in drop])
    if varying:
        dst.attrs[VARYING_ATTRS] = np.array(sorted(varying), dtype=h5.string_dtype())

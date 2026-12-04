"""
A Zarr store holding every ensemble member of a forecast, next to its ensemble
mean. See docs/decisions/0002 for the layout and the options that were rejected.

Each variable is three arrays:

    <name>            (issued, leadtime, member, y, x)  the members, unit as retrieved
    <name>_mean       (issued, leadtime, y, x)          their mean, same unit
    <name>_n_members  (issued, leadtime)                how many members were written

`<name>_n_members` is the completeness record and is written last. An issue with
fewer members than the store has slots for, a lead time that was never
retrieved and a write that failed half way are all NaN in the data; only the
record tells them apart. Readers should trust the data only where it is not 0.

Only one process may write to a store at a time: every write updates the single
chunk that holds `<name>_n_members`.
"""

import logging
import math

import numpy as np
import pandas as pd
import zarr
from numcodecs import Blosc

from ..config.settings import (
    SAS_TOKEN_DEV,
    SAS_TOKEN_PROD,
    STORAGE_ACCOUNT_DEV,
    STORAGE_ACCOUNT_PROD,
)

logger = logging.getLogger(__name__)

# Lossless. The byte-level bit shuffle is what makes float32 fields compress:
# without it, zstd left 2 metre temperature larger than the GRIB it came from.
COMPRESSOR = Blosc(cname="zstd", clevel=5, shuffle=Blosc.BITSHUFFLE)
# Each (issue, lead time) is cut into this many tiles along y and along x, so a
# reader of one country fetches one or two tiles and not the globe
SPATIAL_TILES = 4
TIME_UNITS = "days since 1970-01-01"
DIMS = ("issued", "leadtime", "member", "y", "x")


class MemberStore:
    def __init__(
        self,
        mode,
        container_name,
        path,
        local_base_dir,
        issued_start,
        issued_end,
        n_members,
        n_leadtimes,
    ):
        """
        The store is laid out for every monthly issue from `issued_start` to
        `issued_end`. Issues that are never written cost no storage, so
        `issued_end` can be well ahead of the present. An issue outside that
        range is an error and not a silent extension.
        """
        self.mode = mode
        self.container_name = container_name
        self.path = str(path)
        self.local_root = local_base_dir / self.path
        self.issued = pd.date_range(issued_start, issued_end, freq="MS")
        if len(self.issued) == 0:
            raise ValueError(
                f"Member store has no issue dates between {issued_start} and {issued_end}."
            )
        self.n_members = n_members
        self.n_leadtimes = n_leadtimes

    def _open_store(self):
        if self.mode == "local":
            return zarr.DirectoryStore(str(self.local_root))
        # Imported here so that local runs and tests do not need adlfs
        import adlfs

        prod = self.mode == "prod"
        fs = adlfs.AzureBlobFileSystem(
            account_name=STORAGE_ACCOUNT_PROD if prod else STORAGE_ACCOUNT_DEV,
            sas_token=SAS_TOKEN_PROD if prod else SAS_TOKEN_DEV,
        )
        return fs.get_mapper(f"{self.container_name}/{self.path}")

    def _coords(self, y, x):
        epoch = pd.Timestamp("1970-01-01")
        return {
            "issued": np.asarray((self.issued - epoch).days, dtype="int64"),
            "leadtime": np.arange(self.n_leadtimes, dtype="int64"),
            "member": np.arange(self.n_members, dtype="int64"),
            "y": np.asarray(y, dtype="float64"),
            "x": np.asarray(x, dtype="float64"),
        }

    def _create_coords(self, group, coords):
        attrs = {
            "issued": {"units": TIME_UNITS, "calendar": "proleptic_gregorian"},
            "leadtime": {
                "units": "months",
                "long_name": "months after the issue month (0 is the issue month)",
            },
        }
        for name, values in coords.items():
            array = group.create_dataset(
                name,
                data=values,
                chunks=values.shape,
                fill_value=None,
                compressor=None,
            )
            # `_ARRAY_DIMENSIONS` is how xarray finds the dimension names
            array.attrs.update({"_ARRAY_DIMENSIONS": [name], **attrs.get(name, {})})

    def _check_coords(self, group, coords):
        for name, expected in coords.items():
            found = group[name][:]
            if found.shape != expected.shape or not np.array_equal(found, expected):
                raise ValueError(
                    f"Member store at {self.path} has a different '{name}' coordinate "
                    f"from the data being written ({found.shape[0]} values from "
                    f"{found[0]} to {found[-1]}, expected {expected.shape[0]} from "
                    f"{expected[0]} to {expected[-1]}). Refusing to write: the store "
                    "was built for another grid, area or issue range."
                )

    def _layout(self, ny, nx):
        """Shape, chunks, dtype and fill value of the three arrays of a variable."""
        n_issued, n_lt, n_mem = len(self.issued), self.n_leadtimes, self.n_members
        tile = (math.ceil(ny / SPATIAL_TILES), math.ceil(nx / SPATIAL_TILES))
        return {
            "": ((n_issued, n_lt, n_mem, ny, nx), (1, 1, n_mem, *tile), "float32"),
            "_mean": ((n_issued, n_lt, ny, nx), (1, 1, *tile), "float32"),
            # One chunk, so that reading the whole record is a single request
            "_n_members": ((n_issued, n_lt), (n_issued, n_lt), "int16"),
        }

    def _create_variable(self, group, name, attrs, ny, nx):
        for suffix, (shape, chunks, dtype) in self._layout(ny, nx).items():
            is_record = suffix == "_n_members"
            array = group.create_dataset(
                name + suffix,
                shape=shape,
                chunks=chunks,
                dtype=dtype,
                # No fill value on the record: xarray would otherwise read its
                # zeros ("not written") back as missing. It is written as zeros.
                fill_value=None if is_record else np.nan,
                compressor=COMPRESSOR,
            )
            dims = [d for d in DIMS if d != "member"] if suffix == "_mean" else DIMS
            if is_record:
                array[:] = 0
                array.attrs.update(
                    {
                        "_ARRAY_DIMENSIONS": ["issued", "leadtime"],
                        "long_name": f"members of {name} written (0 is not written)",
                    }
                )
            else:
                array.attrs.update({"_ARRAY_DIMENSIONS": list(dims), **attrs})

    def _check_variable(self, group, name, ny, nx):
        for suffix, (shape, chunks, dtype) in self._layout(ny, nx).items():
            if name + suffix not in group:
                raise ValueError(
                    f"Member store at {self.path} holds '{name}' but not "
                    f"'{name + suffix}': it was left half created. Delete the "
                    f"'{name}*' arrays and rerun."
                )
            array = group[name + suffix]
            found = (array.shape, array.chunks, str(array.dtype), array.compressor)
            if found != (shape, chunks, dtype, COMPRESSOR):
                raise ValueError(
                    f"Member store at {self.path}: '{name + suffix}' is laid out as "
                    f"{found}, expected {(shape, chunks, dtype, COMPRESSOR)}. "
                    "Refusing to write into a store with another layout."
                )

    def _prepare(self, store, name, attrs, y, x):
        """Creates the store and the variable if missing, checks them if present."""
        coords = self._coords(y, x)
        group = zarr.open_group(store, mode="a")
        changed = False
        if "issued" not in group:
            logger.info(f"Creating member store at {self.path}")
            self._create_coords(group, coords)
            changed = True
        else:
            self._check_coords(group, coords)
        if name not in group:
            logger.info(f"Adding '{name}' to the member store at {self.path}")
            self._create_variable(group, name, attrs, len(y), len(x))
            changed = True
        else:
            self._check_variable(group, name, len(y), len(x))
        if changed:
            # One metadata object for readers, instead of one request per array
            zarr.consolidate_metadata(store)
        return group

    def write_issue(self, name, attrs, issued, leadtimes, members, mean, y, x):
        """
        Writes one issue of one variable.

        name: array name in the store, e.g. "t2m"
        attrs: attributes for a newly created variable (units, long_name, ...)
        issued: issue date
        leadtimes: consecutive lead times (months) covered, e.g. [0, 1, 2]
        members: float32 array (leadtime, member, y, x); member i is ensemble member i
        mean: float32 array (leadtime, y, x), the mean of `members` over member
        y, x: coordinates of the grid, checked against the store
        """
        issued = pd.Timestamp(issued)
        if issued not in self.issued:
            raise ValueError(
                f"Issue {issued.date()} is outside the member store's range "
                f"({self.issued[0].date()} to {self.issued[-1].date()}). Extending "
                "the range is a deliberate change to the store, not done on write."
            )
        leadtimes = [int(lt) for lt in leadtimes]
        first, last = leadtimes[0], leadtimes[-1]
        if leadtimes != list(range(first, last + 1)) or not (
            0 <= first and last < self.n_leadtimes
        ):
            raise ValueError(
                f"Lead times {leadtimes} are not a consecutive run within "
                f"0 to {self.n_leadtimes - 1}."
            )
        n = members.shape[1]
        expected = (len(leadtimes), n, len(y), len(x))
        if members.shape != expected or mean.shape != (expected[0], *expected[2:]):
            raise ValueError(
                f"Shapes do not match the coordinates: members {members.shape}, "
                f"mean {mean.shape}, expected {expected} and its mean."
            )
        if not 0 < n <= self.n_members:
            raise ValueError(
                f"{n} members for issue {issued.date()}: the store holds 1 to "
                f"{self.n_members}."
            )
        if members.dtype != np.float32 or mean.dtype != np.float32:
            raise ValueError(
                f"Expected float32, got members {members.dtype} and mean {mean.dtype}. "
                "The store keeps values exactly as retrieved, so it does not cast."
            )

        group = self._prepare(self._open_store(), name, attrs, y, x)
        i = self.issued.get_loc(issued)
        lt = slice(first, last + 1)
        # Every member slot is written, the unused ones as NaN. Each chunk is then
        # replaced whole, which needs no read of what it held before, and a rerun
        # with fewer members cannot leave stale ones behind.
        padded = np.full(
            (len(leadtimes), self.n_members, len(y), len(x)), np.nan, dtype="float32"
        )
        padded[:, :n] = members
        group[name][i, lt] = padded
        group[name + "_mean"][i, lt] = mean
        # Last: an issue is only marked written once its data is in the store
        group[name + "_n_members"][i, lt] = n
        logger.info(
            f"Wrote {name} issue {issued.date()}, lead times {first} to {last}, "
            f"{n} members to the member store"
        )

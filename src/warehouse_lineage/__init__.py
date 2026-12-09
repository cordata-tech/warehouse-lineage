"""OpenLineage events from the history a warehouse keeps about its own queries."""

__version__ = "0.1.0.dev0"

#: The `producer` of every event written here, so a reader can tell lineage rebuilt from
#: a warehouse's history afterwards from lineage emitted while the job ran.
PRODUCER = f"https://github.com/cordata-tech/warehouse-lineage/tree/v{__version__}"

"""What the alert points exports (integrated alerts, VIIRS fire alerts) share."""

# The most points one export file holds; the newest are kept. Keeps shapefiles
# far below the 2 GB DBF limit and an export's memory bounded.
POINTS_EXPORT_MAX_POINTS = 1_000_000

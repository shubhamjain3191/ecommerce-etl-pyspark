# Known Issues and Future Improvements

This document tracks observations from running the pipeline on the synthetic dataset, along with improvements I'd make for production use.

## Customer Segmentation - Threshold Calibration

When I ran the pipeline on 5,000 orders / 1,425 unique customers, the customer segment distribution came out skewed:

| Segment   | Count | Percentage |
|-----------|-------|------------|
| VIP       | 795   | 57%        |
| Loyal     | 569   | 41%        |
| At Risk   | 55    | 4%         |
| New       | 6     | 0.4%       |

A 57% VIP segment dilutes the meaning of "VIP." In a real business, VIPs should be a small, exclusive group — typically 5-15% of the customer base.

The root cause is the fixed thresholds in `silver.py`:
- VIP requires frequency >= 3 AND monetary >= 500
- With ~3.5 orders per customer on average, most customers easily clear this bar

### Proposed fix

Switch from fixed thresholds to percentile-based thresholds:
- VIP: top 10% by RFM composite score
- Loyal: next 20%
- At Risk: bottom 40% by recency
- New: customers with first_order_date within last 90 days

Percentile-based thresholds adapt to data drift over time and produce more meaningful segments.

## Window Functions Without Partitions

The pipeline emits Spark warnings during gold layer execution:
WARN WindowExec: No Partition Defined for Window operation!
Moving all data to a single partition, this can cause serious performance degradation.

This is intentional — the monthly revenue MoM calculation uses a global window because we want one continuous time sequence across all months. For small datasets (24 months) this is fine, but for larger fact tables I'd consider:
- Pre-aggregating to a smaller intermediate table first
- Or partitioning by a higher-level dimension like year if MoM-within-year is acceptable

## Windows Setup Notes

This pipeline was developed on Windows. A few environment quirks to be aware of:
- PySpark on Windows requires winutils.exe + HADOOP_HOME setup
- Spark executor workers fail to spawn when Windows' "App Execution Aliases" intercept the python command — fixed by setting PYSPARK_PYTHON and PYSPARK_DRIVER_PYTHON explicitly to the venv interpreter
- I started with PySpark 4.0 but hit a Java class file version error — PySpark 4.0 needs Java 17, and I had Java 11. Downgraded to PySpark 3.5, which supports Java 11.

## Future Improvements

- [ ] Switch RFM segmentation to percentile-based thresholds
- [ ] Add Delta Lake for ACID writes and time-travel queries
- [ ] Add lightweight DQ checks to gold layer (currently only silver has DQ)
- [ ] Add pipeline metrics — runtime per stage, row count tracking over time
- [ ] Migrate to Databricks for production-scale runs
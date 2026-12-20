"""What the bronze landing check hands to the upload of the same DAG run.

``refuse_duplicate_demos`` runs under the task id ``LANDING_CHECK_TASK_ID`` in every demo DAG and pushes the
notes of the demos that land over a holder of their game under ``LANDED_OVER_XCOM_KEY``;
``upload_parquet_to_minio`` pulls them from that task and alerts them once it has written the demos. The DAGs
set the task id from this constant, so the wiring tests fail when the check runs under another id.
"""

LANDING_CHECK_TASK_ID = "refuse_duplicate_demos"
LANDED_OVER_XCOM_KEY = "landed_over"

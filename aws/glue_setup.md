
# AWS Glue Deployment and Recovery

Job: retailx-bronze-to-silver

Glue 5.0, Python/PySpark, G.1X, 2 workers.
Timeout: 20 minutes. Max concurrent runs: 1.
Job bookmarks disabled; application manages snapshot identity.

Initial successful run: 160 seconds.

## Incident
Glue launch failed due to incorrect dependency paths,
an incorrect script reference and incorrect job arguments.

## Resolution
Restored the project IAM role, run_etl.py,
retailx_dependency.zip and correct --output argument.

Recovery execution: SUCCEEDED in 85 seconds.

Original commit manifest was preserved during rerun.

See configurations/glue_job.json for corrected settings.

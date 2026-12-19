"""Glue job: hack-abc-motors-bronze-to-silver  (stage = bronze_to_silver).  Package is supplied via --extra-py-files abc_motors.zip."""
from abc_motors.glue_entry import run_glue_job

run_glue_job("bronze_to_silver")

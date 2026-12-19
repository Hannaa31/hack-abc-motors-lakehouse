"""Glue job: hack-abc-motors-landing-to-bronze  (stage = landing_to_bronze).  Package is supplied via --extra-py-files abc_motors.zip."""
from abc_motors.glue_entry import run_glue_job

run_glue_job("landing_to_bronze")

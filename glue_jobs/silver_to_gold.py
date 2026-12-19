"""Glue job: hack-abc-motors-silver-to-gold  (stage = silver_to_gold).  Package is supplied via --extra-py-files abc_motors.zip."""
from abc_motors.glue_entry import run_glue_job

run_glue_job("silver_to_gold")

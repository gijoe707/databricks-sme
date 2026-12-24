# Databricks notebook source
# Writes the files of one day. In real life, the source systems do this.
import os, sys
from datetime import date
sys.path.append(os.path.abspath(".."))
from kirana.generator import write_day

dbutils.widgets.text("catalog", "kirana_dev")
dbutils.widgets.text("run_date", "2026-11-01")
expected = write_day(f"/Volumes/{dbutils.widgets.get('catalog')}/bronze/landing", date.fromisoformat(dbutils.widgets.get("run_date")))
dbutils.jobs.taskValues.set(key="expected_orders", value=expected["silver"])
print(expected)

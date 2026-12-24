# Databricks notebook source
# Measures the ticket classifier on the labelled set and keeps the result with its version.
import json, os, sys
sys.path.append(os.path.abspath(".."))
from kirana.evaluate import evaluate
from kirana.tickets import LABELS, TICKETS, keyword_baseline

dbutils.widgets.text("catalog", "kirana_dev")
c, version = dbutils.widgets.get("catalog"), "labels-v1"
df = spark.createDataFrame([(i, t, l) for i, (t, l) in enumerate(TICKETS)], "id INT, body STRING, label STRING")
labels = json.dumps(LABELS).replace("'", "''")
pred = df.selectExpr("id", "label", f"""ai_classify(body, '{labels}', map('version', '2.1',
        'instructions', 'Support tickets of an Indian grocery delivery app')):response[0].value::string AS predicted""")
rows = pred.orderBy("id").collect()
model = evaluate([r.label for r in rows], [r.predicted for r in rows])
base = evaluate([l for _, l in TICKETS], [keyword_baseline(t) for t, _ in TICKETS])
print("baseline", base["accuracy"], "| model", model["accuracy"], model["recall"])
for i, want, got in model["errors"]:
    print("  wrong:", TICKETS[i][0], "| expected", want, "| got", got)
(spark.createDataFrame([(version, model["n"], model["accuracy"], base["accuracy"], json.dumps(model["recall"]))],
                       "version STRING, n INT, accuracy DOUBLE, baseline DOUBLE, recall STRING")
    .selectExpr("*", "current_timestamp() AS evaluated_at").write.mode("append").saveAsTable(f"{c}.governance.ticket_evaluations"))
assert model["accuracy"] > base["accuracy"], "the model is not better than keywords: do not deploy it"

# Day 20: Machine learning on Databricks

**Time:** 150 min lesson, 120 min lab, 60 min drills (SQL 39–40, Python 39–40), 30 min speaking practice

## Outcomes

You can build a training set without data leakage, track and register a model with MLflow and Unity Catalog, serve it in batch and in real time, monitor it, and explain an MLOps design. The goal is not to become a data scientist. It is to be the engineer whom data scientists rely on.

## Why it matters

"Senior data engineer" roles at this level increasingly own feature pipelines and model deployment. Most models that fail in production fail because of data problems: leakage, skew, stale features and silent schema changes. Those are your problems.

## Lesson

### The life cycle

```text
 Features -> Training set -> Train + track -> Register -> Validate -> Deploy -> Monitor
 (gold)      (point in      (MLflow          (Unity      (metrics,   (batch or  (drift,
              time join)      experiment)     Catalog)    approval)   endpoint)   quality)
    ^                                                                               |
    +----------------------------------- retrain ----------------------------------+
```

### Features and the Feature Store

A **feature** is an input to a model, such as "orders in the last 30 days". A **feature store** gives you one definition for training and serving, history, discovery, and online lookup.

Databricks offers two ways to define features:

| | Feature Views (recommended for new projects) | Feature tables |
|---|---|---|
| Definition | Declarative: source, entity, time column, aggregation window | You write a Delta table with a primary key |
| Pipeline | Managed by Databricks | Yours |
| Choose when | Windowed aggregates, streaming features | You need OpenSharing or a third-party online store, or already have the table |

*Python · Not executed here*

```python
from datetime import timedelta
from databricks.feature_engineering import FeatureEngineeringClient
from databricks.feature_engineering.entities import (AggregationFunction, DeltaTableSource, Feature,
                                                     SlidingWindow, Sum)

orders = DeltaTableSource(catalog_name="kirana_prod", schema_name="silver", table_name="orders")
spend_30d = Feature(
    source=orders, entity=["customer_id"], timeseries_column="order_ts",
    function=AggregationFunction(Sum(input="total_amount"),
                                 SlidingWindow(window_duration=timedelta(days=30), slide_duration=timedelta(days=1))),
    name="spend_30d")

fe = FeatureEngineeringClient()
training_set = fe.create_training_set(df=labels, features=[spend_30d], label="churned")
```

### Data leakage: the most important idea today

**Leakage** means that training data contains information that would not be known at prediction time. The model looks excellent offline and fails in production.

The usual cause is a join to the *current* value of a feature. The fix is a **point-in-time join**: for each label, take the latest feature value *at or before* the label's timestamp.

*SQL · Tested on local Spark*

```sql
WITH labels AS (            -- on this date, we predicted whether the customer would order in the next 7 days
  SELECT * FROM VALUES (1, DATE'2026-11-02'), (2, DATE'2026-11-02'), (3, DATE'2026-11-02') AS t(customer_id, as_of)),
naive AS (
  SELECT l.customer_id, COUNT(o.order_id) AS orders_leaky
  FROM labels l LEFT JOIN orders o ON o.customer_id = l.customer_id AND o.status = 'DELIVERED' GROUP BY l.customer_id),
correct AS (
  SELECT l.customer_id, COUNT(o.order_id) AS orders_point_in_time
  FROM labels l LEFT JOIN orders o ON o.customer_id = l.customer_id AND o.status = 'DELIVERED' AND o.order_ts < l.as_of
  GROUP BY l.customer_id)
SELECT * FROM naive JOIN correct USING (customer_id) ORDER BY customer_id;
```

**Output (from an actual run)**

| customer_id | orders_leaky | orders_point_in_time |
|---|---|---|
| 1 | 6 | 6 |
| 2 | 3 | 2 |
| 3 | 3 | 2 |

The left count includes orders placed *after* the prediction date, which are the very thing the model should predict.

The effect on model quality, shown with synthetic data:

*Python · Tested*

```python
import numpy as np
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import roc_auc_score
from sklearn.model_selection import train_test_split

rng = np.random.default_rng(7)
n = 4000
past_orders = rng.poisson(3, n)
churned = (rng.random(n) < 1 / (1 + np.exp(0.5 * past_orders - 1.0))).astype(int)
orders_total_today = past_orders + rng.poisson(4, n) * (1 - churned)      # contains the future: churned customers stop ordering

def auc(feature, live_feature):
    X = feature.reshape(-1, 1); L = live_feature.reshape(-1, 1)
    tr, te = train_test_split(np.arange(n), test_size=0.3, random_state=1)
    m = LogisticRegression().fit(X[tr], churned[tr])
    return (roc_auc_score(churned[te], m.predict_proba(X[te])[:, 1]),     # offline test, same flawed data
            roc_auc_score(churned[te], m.predict_proba(L[te])[:, 1]))     # production: only the past is known

print("leaky feature   offline AUC %.2f   production AUC %.2f" % auc(orders_total_today, past_orders))
print("correct feature offline AUC %.2f   production AUC %.2f" % auc(past_orders, past_orders))
```

**Output (from an actual run)**

```text
leaky feature   offline AUC 0.97   production AUC 0.71
correct feature offline AUC 0.71   production AUC 0.71
```

The leaky model promised much and delivered no more than the honest one. (AUC of 0.5 is guessing, and 1.0 is perfect.) A result that looks too good is a reason to look for leakage.

**Training-serving skew** is the related problem: the feature is calculated by one code path in training (Spark SQL) and another in production (Java). Small differences, such as time zones or null handling, damage the model quietly. One definition for both, through the feature store, prevents it.

### Tracking with MLflow

**MLflow** records what produced a model: parameters, metrics, code version, data version and artifacts.

*Python · Not executed here*

```python
import mlflow
from sklearn.ensemble import GradientBoostingClassifier

mlflow.set_registry_uri("databricks-uc")
mlflow.set_experiment("/Shared/churn")

with mlflow.start_run(run_name="gbc-baseline"):
    mlflow.log_params({"n_estimators": 200, "learning_rate": 0.05, "training_table_version": 418})
    model = GradientBoostingClassifier(n_estimators=200, learning_rate=0.05).fit(X_train, y_train)
    mlflow.log_metric("auc", roc_auc_score(y_test, model.predict_proba(X_test)[:, 1]))
    mlflow.sklearn.log_model(model, name="model", input_example=X_train[:5],
                             registered_model_name="kirana_prod.ml.churn")
```

Three details to remember:

- Models in Unity Catalog need a **signature** (input and output schema). It is inferred from `input_example`.
- Record the **Delta version** of the training table. Then you can answer "which data trained this model?"
- `autolog` records much of this without extra code for common libraries.

In MLflow 3, a logged model is an object of its own, with links to runs, evaluations and traces.

### Registry: versions and aliases

A registered model lives in Unity Catalog as `catalog.schema.model`, with numbered versions. **Aliases** point to versions:

*Python · Not executed here*

```python
from mlflow import MlflowClient
client = MlflowClient()
client.set_registered_model_alias("kirana_prod.ml.churn", "Champion", version=7)
model = mlflow.pyfunc.load_model("models:/kirana_prod.ml.churn@Champion")
```

Production code loads `@Champion`. Promotion and rollback only move the alias. The older "Staging" and "Production" stages belong to the legacy workspace registry and should not be used for new work.

**Deployment jobs** run automatically when a new model version appears. They evaluate, wait for approval, and deploy. Databricks recommends running them as a service principal with minimal permissions, because whoever can create a model version can trigger code that runs as the owner.

### Batch or real-time?

| | Batch inference | Real-time serving |
|---|---|---|
| How | A job scores a table and writes results | A REST endpoint on Model Serving |
| Latency | Minutes to hours | Milliseconds |
| Cost | While the job runs | While the endpoint is up (can scale to zero, with cold starts) |
| Features | Offline store | Online Feature Store, powered by Lakebase |
| Use for | Churn lists, demand forecasts | Fraud at payment, delivery-time estimates |

**Choose batch unless the decision needs data that exists only at request time.** Many "real-time" requirements are satisfied by scoring every night and storing the results in a fast table.

*SQL · Not executed here*

```sql
-- Batch scoring from SQL with an endpoint
SELECT customer_id, ai_query('churn-endpoint',
         request => named_struct('spend_30d', spend_30d, 'orders_30d', orders_30d),
         returnType => 'DOUBLE') AS churn_score
FROM kirana_prod.gold.customer_features;
```

For scale, use `mlflow.pyfunc.spark_udf` or the feature engineering client's `score_batch`, which looks up features automatically.

### Monitoring

A model decays although its code does not change. Watch four layers:

1. **Service:** latency, errors, cost.
2. **Input data:** freshness, nulls, and distribution drift.
3. **Predictions:** distribution over time. If the churn rate predicted jumps from 8% to 30%, something changed.
4. **Outcome:** accuracy, when the truth arrives. For churn, that takes weeks, so layers 2 and 3 are your early warning.

A simple and widely used drift measure is the **population stability index (PSI)**:

*Python · Tested*

```python
import numpy as np

def psi(expected, actual, bins=10):
    edges = np.quantile(expected, np.linspace(0, 1, bins + 1))
    edges[0], edges[-1] = -np.inf, np.inf
    e = np.histogram(expected, edges)[0] / len(expected)
    a = np.histogram(actual, edges)[0] / len(actual)
    e, a = np.clip(e, 1e-6, None), np.clip(a, 1e-6, None)
    return float(np.sum((a - e) * np.log(a / e)))

rng = np.random.default_rng(1)
train = rng.normal(400, 100, 20_000)
print("same distribution :", round(psi(train, rng.normal(400, 100, 5_000)), 3))
print("prices up by 10%  :", round(psi(train, rng.normal(440, 110, 5_000)), 3))
print("prices up by 40%  :", round(psi(train, rng.normal(560, 140, 5_000)), 3))
```

**Output (from an actual run)**

```text
same distribution : 0.001
prices up by 10%  : 0.152
prices up by 40%  : 1.471
```

A common rule of thumb reads below 0.1 as stable, 0.1 to 0.25 as worth checking, and above 0.25 as a significant shift. These limits are conventions, not laws. Data profiling in Unity Catalog calculates drift statistics for tables and inference logs.

### MLOps design

Databricks recommends **deploy code, not models**. Training code moves through dev, staging and production like any other code, and the model is trained in production on production data. The alternative, promoting a trained model artifact, makes sense when training is very expensive.

```text
 dev catalog          staging catalog         prod catalog
 experiments    PR    CI: unit + small  release  scheduled training -> Challenger
 notebooks    ----->  training run    --------->  compare with Champion -> approve -> alias
```

### AI Runtime and GPUs

**AI Runtime** provides serverless GPUs for deep learning and fine-tuning. For tabular data, start with gradient-boosted trees on a single node. Distributed training is needed less often than people assume. Many models can be trained in parallel, one per store, with `applyInPandas`.

## Learn by example

**Problem.** KiranaKart wants a demand forecast per store and product, for 400 stores × 4,000 products.

**Naive solution.** A loop over 1.6 million series on the driver.

**What goes wrong.** At one second each, that takes 18 days. The driver runs out of memory, and one failed series stops the run.

**Improved solution.** Group, distribute and isolate failures:

*PySpark · Tested on local Spark*

```python
import pandas as pd

history = spark.sql("""SELECT s.store_id, d.day, CAST(COALESCE(SUM(total_amount), 0) AS DOUBLE) AS revenue
  FROM stores s CROSS JOIN (SELECT explode(sequence(DATE'2026-10-28', DATE'2026-11-06')) AS day) d
  LEFT JOIN orders o ON o.store_id = s.store_id AND to_date(o.order_ts) = d.day AND o.status = 'DELIVERED'
  GROUP BY s.store_id, d.day""")

def forecast(pdf: pd.DataFrame) -> pd.DataFrame:
    store = int(pdf["store_id"].iloc[0])
    try:
        recent = pdf.sort_values("day")["revenue"].tail(7)
        return pd.DataFrame([(store, round(float(recent.mean()), 1), None)], columns=["store_id", "forecast", "error"])
    except Exception as e:                       # one bad series must not fail the other 1.6 million
        return pd.DataFrame([(store, None, str(e)[:200])], columns=["store_id", "forecast", "error"])

history.groupBy("store_id").applyInPandas(forecast, "store_id INT, forecast DOUBLE, error STRING").orderBy("store_id").show()
```

**Output (from an actual run)**

```text
+--------+--------+-----+
|store_id|forecast|error|
+--------+--------+-----+
|       1|    84.3| NULL|
|       2|    73.7| NULL|
|       3|   127.1| NULL|
|       4|    75.7| NULL|
+--------+--------+-----+
```

A seven-day average is deliberately the first model. It is the **baseline** that any complex model must beat. Note the `CROSS JOIN` that creates days without sales: without it, zero-demand days disappear and the average is too high.

Next questions for a senior engineer: most of the 1.6 million series are nearly empty, so forecast sparse products at category level. Use `ai_forecast` in SQL as a quick alternative before you build your own.

## Lab

1. Build a point-in-time training set for churn from `silver.orders`: label = no order in the next 14 days.
2. Train a logistic regression and a gradient-boosted model with MLflow tracking. Compare them in the UI.
3. Register the better one with an input example, and set the alias `Champion`.
4. Score the customers in batch, and write `gold.churn_scores` with model version and scoring time.
5. Add one deliberately leaky feature. See the metric improve, and write down how you would detect it in review.
6. **Check:** you can state the Delta version of the training data for a given model version.
7. **Clean up:** delete any endpoint. Endpoints without scale-to-zero cost money while idle.

## Decision table

| Situation | Choose |
|---|---|
| Next-day campaign list | Batch |
| Fraud score inside a payment call | Real-time endpoint with online features |
| Quick forecast for a dashboard | `ai_forecast` |
| Text classification in a pipeline | `ai_classify` or `ai_query` (Day 21) |
| Same model for 400 stores | `applyInPandas` or one global model with store features |

## Common mistakes and failure modes

| Symptom | Cause | Fix |
|---|---|---|
| Offline 0.95, production 0.70 | Leakage or skew | Point-in-time join; shared feature code |
| Registration fails in Unity Catalog | No signature | Log with `input_example` |
| Scores change without a new model | Input drift or an upstream schema change | Monitor inputs; data contracts |
| First request takes a minute | Scale to zero | Keep minimum capacity for production |
| Nobody can reproduce the model | Data version not recorded | Log the Delta version |

## Check yourself

**1. (Recall) What is a point-in-time join?** A join that takes the latest feature value at or before each label's timestamp.

**2. (Recall) What does a model alias do?** It points to a version, so that callers do not change when the version does.

**3. (Recall) Where are online features stored?** In the Online Feature Store, powered by Lakebase.

**4. (Applied) A model needs the customer's balance *at request time*. Batch or real time?** Real time.

**5. (Applied) How do you roll back a bad model?** Move the `Champion` alias to the previous version.

**6. (Applied) Why "deploy code, not models"?** The training code is reviewed and tested, and the production model is trained on production data without copying data to dev.

**7. (Scenario) Accuracy drops, input distributions are stable. What could it be?** Concept drift: the relation between inputs and outcome changed, for example a competitor opened. Retrain on recent data.

**8. (Scenario) A data scientist asks for write access to production tables to add features.** Offer a feature pipeline through review and CI. Give read access to production data where policy allows.

## Interview questions

**1. What is the data engineer's role in ML?**
*Strong answer:* "Reliable, documented features with point-in-time history; the same calculation for training and serving; pipelines for training and scoring; deployment, monitoring and cost. I also protect the team from leakage, because I know when each value became available."
*Follow-up:* "Give an example of leakage you would catch." A `status` column that is updated after the event, such as "refunded", used to predict refunds.
*Weak answer:* "I give data scientists the tables."

**2. Explain training-serving skew.**
*Strong answer:* "Features are computed differently in training and in production, so the model receives inputs it was not trained on. Causes are duplicated logic, time zones, late data and defaults for nulls. I prevent it with one definition in a feature store, and detect it by logging served features and comparing them to the offline values."
*Follow-up:* "And if the online store lags?" Measure freshness, set a limit, and define a fallback.
*Weak answer:* "The model is overfitted."

**3. Design real-time fraud scoring for payments.**
*Strong answer:* "Event goes to Event Hubs. A streaming job in real-time mode maintains counters, such as payments in the last 5 minutes per card, and writes to the online store. The payment service calls a serving endpoint, which looks up features and returns a score in tens of milliseconds, with a timeout and a rule-based fallback. Requests are logged for monitoring and labels arrive later through chargebacks."
*Follow-up:* "What if the endpoint is down?" Fail open for small amounts and use rules or manual review for large ones. The business decides, not engineering.
*Weak answer:* "A streaming job that calls the model."

**4. How do you know when to retrain?**
*Strong answer:* "Three triggers: schedule, drift in inputs or predictions, and a measured drop in outcome quality. A new model becomes Challenger and replaces Champion only if it wins on recent data and in important segments. Automatic training, yes. Automatic promotion only with strong checks."
*Follow-up:* "What if labels take 60 days?" Rely on proxies and drift, and state the uncertainty.
*Weak answer:* "Every month."

**5. How is a model governed in Unity Catalog?**
*Strong answer:* "It is a securable like a table: `EXECUTE` to use it, `CREATE MODEL VERSION` to add versions, lineage back to the training tables, tags and comments. So I can answer who can use it and which data trained it, which matters for privacy requests."
*Follow-up:* "A customer asks for erasure. What about the model?" Remove them from training data and features. Whether a trained model must be retrained is a legal and risk question. Lineage tells you which models are affected.
*Weak answer:* "It is stored in MLflow."

## Recap

- Leakage is the most expensive ML mistake, and it is a data engineering mistake.
- One feature definition for training and serving.
- MLflow records; Unity Catalog governs; aliases deploy.
- Batch first, real time only when the decision requires it.
- Monitor inputs and predictions, because the truth arrives late.

**Sources:** [Feature Store](https://learn.microsoft.com/en-us/azure/databricks/machine-learning/feature-store/), [Feature Views](https://learn.microsoft.com/en-us/azure/databricks/machine-learning/feature-store/feature-views), [Point-in-time joins](https://learn.microsoft.com/en-us/azure/databricks/machine-learning/feature-store/time-series), [Models in Unity Catalog](https://learn.microsoft.com/en-us/azure/databricks/machine-learning/manage-model-lifecycle/), [Deployment jobs](https://learn.microsoft.com/en-us/azure/databricks/mlflow/deployment-job), [Model Serving](https://learn.microsoft.com/en-us/azure/databricks/machine-learning/model-serving/), [MLOps workflow](https://learn.microsoft.com/en-us/azure/databricks/machine-learning/mlops/mlops-workflow)

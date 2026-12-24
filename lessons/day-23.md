# Day 23: CI/CD, bundles and testing

**Time:** 75 min lesson, 45 min lab, 45 min drills (SQL 45–46, Python 45–46), 15 min speaking practice

## Outcomes

You can structure a Databricks project, test it at three levels, deploy it to several environments with Declarative Automation Bundles from GitHub Actions or Azure DevOps, and roll back.

## Why it matters

This is where your background as a developer counts most. Many data teams still edit notebooks in production. A candidate who can describe a tested, automated release process for data stands out immediately. Debugging and deployment is also 10% of the Professional exam.

## Lesson

### What is different about data

| Application | Data pipeline |
|---|---|
| Stateless code, replaceable | State in tables and checkpoints; code rollback does not roll back data |
| Test data is small and invented | Bugs appear only with real volume and dirt |
| A deploy changes behaviour at once | A deploy changes the *next* run |
| Rollback = previous version | Rollback = previous code **and** repaired data |

### Project structure

```text
kirana-lakehouse/
  databricks.yml                 bundle: targets, variables
  resources/                     jobs, pipelines, dashboards as YAML
    orders_job.yml
  src/kirana/                    importable Python package: pure functions
    transforms.py
    quality.py
  notebooks/ or pipelines/       thin entry points that call the package
  tests/unit/                    no workspace needed
  tests/integration/             needs a workspace
  pyproject.toml
```

The main rule: **notebooks are thin, and logic is in functions.** A function that takes a DataFrame and returns a DataFrame can be tested. A 600-line notebook cannot.

*Python · Not executed here*

```python
# src/kirana/transforms.py
from pyspark.sql import DataFrame, functions as F

def with_net_amount(df: DataFrame) -> DataFrame:
    return df.withColumn("net_amount", F.col("quantity") * F.col("unit_price") - F.coalesce(F.col("discount"), F.lit(0)))
```

Chain transformations with `df.transform(with_net_amount).transform(...)`. It reads in order, and each step has its own test.

### Three levels of testing

| Level | What | Where | Speed |
|---|---|---|---|
| Unit | One transformation, 3 to 10 rows | Local Spark or Databricks Connect, on each pull request | Seconds |
| Integration | The job on a small dataset in a test catalog | Test workspace, before merge or nightly | Minutes |
| Data quality | Real data in production | Expectations, alerts (Day 13) | Every run |

*PySpark · Tested on local Spark*

```python
from pyspark.sql import functions as F
from pyspark.testing.utils import assertDataFrameEqual, assertSchemaEqual

def with_net_amount(df):
    return df.withColumn("net_amount", F.col("quantity") * F.col("unit_price") - F.coalesce(F.col("discount"), F.lit(0)))

def test_null_discount_means_no_discount():
    src = spark.createDataFrame([(2, 50, None), (1, 100, 10)], "quantity INT, unit_price INT, discount INT")
    want = spark.createDataFrame([(2, 50, None, 100), (1, 100, 10, 90)],
                                 "quantity INT, unit_price INT, discount INT, net_amount INT")
    assertDataFrameEqual(src.transform(with_net_amount), want)

def test_row_count_is_unchanged():
    src = spark.table("order_items").withColumn("discount", F.lit(None).cast("int"))
    assert src.transform(with_net_amount).count() == src.count()

test_null_discount_means_no_discount(); test_row_count_is_unchanged()
print("2 passed")
try:                                                     # what a failure looks like
    assertDataFrameEqual(spark.createDataFrame([(1, 90)], "id INT, net INT"), spark.createDataFrame([(1, 100)], "id INT, net INT"))
except AssertionError as e:
    print(str(e).splitlines()[0][:110])
```

**Output (from an actual run)**

```text
2 passed
[DIFFERENT_ROWS] Results do not match: ( 100.00000 % )
```

**What to test:** nulls, duplicates, empty input, boundary dates, late rows, and each bug that you have ever fixed. **What not to test:** that Spark can sum.

**Databricks Connect** runs your local code on remote compute. It is useful for debugging and integration tests from your editor. It and a plain `pyspark` installation exclude each other in one environment, so use two environments.

### Declarative Automation Bundles

A **bundle** (formerly Databricks Asset Bundle) is a project whose resources are described in YAML and deployed with the CLI.

*YAML · Not executed here*

```yaml
# databricks.yml
bundle:
  name: kirana-lakehouse

include:
  - resources/*.yml

variables:
  catalog:
    description: Target catalog
  notify:
    default: data-oncall@example.com

artifacts:
  kirana:
    type: whl
    build: uv build --wheel
    path: .

targets:
  dev:
    mode: development
    default: true
    workspace:
      host: https://adb-1111111111111111.1.azuredatabricks.net
    variables:
      catalog: kirana_dev
  prod:
    mode: production
    workspace:
      host: https://adb-2222222222222222.2.azuredatabricks.net
      root_path: /Workspace/Shared/.bundle/${bundle.name}/${bundle.target}
    variables:
      catalog: kirana_prod
    run_as:
      service_principal_name: 11111111-aaaa-bbbb-cccc-222222222222
```

*YAML · Not executed here*

```yaml
# resources/orders_job.yml
resources:
  jobs:
    orders_daily:
      name: orders_daily
      max_concurrent_runs: 1
      parameters:
        - name: run_date
          default: "{{(job.start_time - 1.day).iso_date}}"   # yesterday, in UTC
      tasks:
        - task_key: load
          environment_key: default
          python_wheel_task:
            package_name: kirana
            entry_point: load_orders
            named_parameters:
              catalog: ${var.catalog}
              run_date: "{{job.parameters.run_date}}"
          max_retries: 2
      environments:
        - environment_key: default
          spec:
            environment_version: "4"
            dependencies:
              - ../dist/*.whl
      email_notifications:
        on_failure:
          - ${var.notify}
```

| Command | Purpose |
|---|---|
| `databricks bundle validate -t dev` | Checks the configuration |
| `databricks bundle plan -t prod` | Shows what will change |
| `databricks bundle deploy -t dev` | Uploads files, creates and updates resources |
| `databricks bundle run orders_daily -t dev` | Runs a job |
| `databricks bundle destroy -t dev` | Deletes deployed resources |

**Modes matter.** `mode: development` adds a `[dev your_name]` prefix, pauses schedules and allows parallel copies per developer. `mode: production` enforces checks, such as that pipelines are not in development mode, and recommends a service principal for `run_as`.

**Deployment engine.** Current CLI versions deploy directly through the Databricks APIs. Older versions used Terraform inside, and that engine is removed in the newest CLI. For your own Terraform code, nothing changes.

`${var.x}` is replaced at **deploy** time. `{{job.parameters.x}}` is resolved at **run** time. Mixing them up is a frequent mistake.

### Bundles or Terraform?

Use **Terraform** for the platform: workspaces, networks, catalogs, external locations, groups, warehouses. Use **bundles** for the project: jobs, pipelines, dashboards, code. Platform changes are rare and owned by a platform team. Project changes are daily and owned by the data team. Never manage one resource with both.

### Dependencies

| Place | How to declare |
|---|---|
| Serverless jobs | `environments` with `dependencies` and a fixed `environment_version` |
| Classic compute | `libraries`: `whl`, `pypi`, `maven`, or a requirements file |
| Pipelines | `environment.dependencies` in the pipeline definition |

Debugging a library problem, in order: print the version that is really imported (`module.__version__`, `module.__file__`); compare with the version included in the runtime; look for a second installation in the notebook, cluster or job; pin exact versions; and restart Python after `%pip install`. A package with compiled code that ships only as a source archive may fail to build on the cluster, so provide a wheel.

### Branching and pipelines

The documentation recommends **trunk-based development**: short branches, one main branch, deploy from main.

```text
 feature branch -> pull request -> main -> release/tag
      |                |             |            |
  deploy to dev   unit tests,    deploy to     approval, plan,
  (own prefix)    validate,      test, run     deploy to prod
                  lint           integration
```

**GitHub Actions** without stored secrets (workload identity federation):

*YAML · Not executed here*

```yaml
name: deploy
on:
  pull_request:
  push:
    branches: [main]
permissions:
  id-token: write
  contents: read
jobs:
  test:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v4
      - uses: actions/setup-python@v5
        with:
          python-version: "3.12"
      - run: pip install -e ".[dev]"
      - run: pytest tests/unit -q
  prod:
    if: github.ref == 'refs/heads/main'
    needs: test
    runs-on: ubuntu-latest
    environment: prod
    concurrency: prod
    env:
      DATABRICKS_AUTH_TYPE: github-oidc
      DATABRICKS_HOST: ${{ vars.DATABRICKS_HOST }}
      DATABRICKS_CLIENT_ID: ${{ vars.DATABRICKS_CLIENT_ID }}
    steps:
      - uses: actions/checkout@v4
      - uses: databricks/setup-cli@main
      - run: databricks bundle validate -t prod
      - run: databricks bundle deploy -t prod
```

The `environment: prod` line gives you required reviewers in GitHub, and is part of the identity that Databricks trusts. Pin third-party actions to a commit hash in real projects.

**Azure DevOps** uses the same commands:

*YAML · Not executed here*

```yaml
trigger:
  branches:
    include: [main]
pool:
  vmImage: ubuntu-latest
stages:
  - stage: test
    jobs:
      - job: unit
        steps:
          - task: UsePythonVersion@0
            inputs:
              versionSpec: "3.12"
          - script: pip install -e ".[dev]" && pytest tests/unit -q
            displayName: Unit tests
  - stage: prod
    dependsOn: test
    jobs:
      - deployment: deploy
        environment: databricks-prod
        strategy:
          runOnce:
            deploy:
              steps:
                - checkout: self
                - script: curl -fsSL https://raw.githubusercontent.com/databricks/setup-cli/main/install.sh | sh
                  displayName: Install Databricks CLI
                - task: AzureCLI@2
                  displayName: Deploy
                  inputs:
                    azureSubscription: sc-databricks-prod
                    scriptType: bash
                    scriptLocation: inlineScript
                    inlineScript: |
                      export DATABRICKS_AUTH_TYPE=azure-cli
                      databricks bundle deploy -t prod
                  env:
                    DATABRICKS_HOST: $(DATABRICKS_HOST)
```

### Deploying changes to data

Schema and logic changes need a plan beyond the code:

- **Expand, then contract.** Add the new column, write both, move readers, then remove the old one in a later release. No consumer breaks.
- **Backfill** is a separate, parameterised and restartable job.
- **Large rewrites:** build `table_v2` next to the old table, compare, then switch the view that consumers use.
- **Streaming changes:** know whether the checkpoint survives (Day 9). If not, plan the restart.

## Learn by example

**Problem.** An engineer changes `silver.orders` logic in a production notebook on Friday evening. Revenue is wrong until Monday.

**Naive solution.** A rule: "do not change production on Fridays".

**What goes wrong.** It happens on Thursday.

**Improved solution.** Remove the possibility, then make the correct way easy.

1. People have read-only access to production. Only the deployment identity can change jobs.
2. The logic is a function with tests, including the exact case that failed.
3. A pull request runs unit tests in 3 minutes, and an integration test on a fixed small dataset compares results with an approved table.
4. The deployment writes the Git commit into a job tag, so that any bad row can be traced to a version.
5. **Recovery is rehearsed:** redeploy the previous commit, then rerun the affected dates. This works because the job is idempotent and has a `run_date` parameter (Day 13).

Point 5 is where data differs from applications. Redeploying the old code does not repair Friday's data.

## Lab

1. Install the Databricks CLI. Run `databricks bundle init default-python` and look at the result.
2. Move one transformation from your capstone into `src/` and write four unit tests.
3. Deploy to `dev`, and find the prefix and the paused schedule.
4. Add a `prod` target with another catalog. Run `validate` and `plan`. On Free Edition, use one workspace with two targets and two schemas.
5. Create the GitHub workflow with the test job.
6. **Check:** break a test, open a pull request and see that it is blocked.

## Decision table

| Need | Use |
|---|---|
| Jobs, pipelines and code of one project | Bundle |
| Workspace, network, catalogs | Terraform |
| Quick team notebooks under version control | Git folders |
| Custom automation | Databricks SDK or REST API |
| Local debugging on real data | Databricks Connect |

## Common mistakes and failure modes

| Symptom | Cause | Fix |
|---|---|---|
| Job runs with old code after deploy | A running job keeps its version, or the wheel version did not change | Bump the version; check the next run |
| Works in dev, permission denied in prod | Different `run_as` identity | Test with a service principal in the test stage |
| Two deploys overwrite each other | No concurrency limit | One deployment at a time per target |
| Someone changed a job in the UI | Manual drift | `bundle plan` in CI; restrict edit rights |
| Import error only on serverless | Package missing in the environment | Declare dependencies explicitly |

## Check yourself

**1. (Recall) What does development mode do to schedules?** It pauses them.

**2. (Recall) Which command shows changes without applying them?** `databricks bundle plan`.

**3. (Recall) What is `assertSchemaEqual` for?** Comparing two schemas in a test.

**4. (Applied) Where do you put the catalog name?** In a target variable, passed as a parameter.

**5. (Applied) `${var.run_date}` always shows yesterday's deploy date. Why?** It is replaced at deploy time. Use a job parameter with a dynamic value.

**6. (Applied) Which identity should deploy, and which should run?** Separate service principals for deployment and for running.

**7. (Scenario) A release added a wrong filter, and three days of silver data are missing rows.** Redeploy the previous version, rerun the three dates from bronze, refresh gold, compare counts, inform consumers, and add a test for the case.

**8. (Scenario) The team has 200 notebooks and no tests. Where do you begin?** With the five most important pipelines: version control, a bundle, one end-to-end test each. Extract functions when a notebook is changed anyway.

## Interview questions

**1. Describe your ideal CI/CD for Databricks.**
*Strong answer:* "Code as a package with thin entry points. A pull request runs lint, unit tests and `bundle validate`. Merging to main deploys to test and runs an integration job on fixed data. Production needs approval, shows a plan and deploys with a federated service principal. Jobs run as another principal. Rollback is a redeploy of the previous commit plus a rerun of affected partitions."
*Follow-up:* "How long should CI take?" Under 10 minutes for pull requests, or people avoid it.
*Weak answer:* "We copy notebooks from dev to prod with the API."

**2. How do you test a pipeline when the logic depends on data?**
*Strong answer:* "Unit tests with small, nasty inputs. Integration on a fixed, anonymised sample with approved output. In production, expectations and reconciliation. For a risky change, I run old and new versions side by side and compare."
*Follow-up:* "How do you compare?" Row counts, sums by key dimensions, then `EXCEPT` in both directions.
*Weak answer:* "We check the output manually."

**3. How do you roll back a data release?**
*Strong answer:* "Code by redeploying. Data by rerunning idempotent partitions, or `RESTORE` for one table if nothing else has been written since. I check downstream tables, which have consumed bad data. Streams need special care, because their checkpoint has moved on."
*Follow-up:* "What if a consumer has exported the data?" Communicate, with exact dates and tables, and offer a corrected extract.
*Weak answer:* "Delta time travel."

**4. Bundles or Terraform?**
*Strong answer:* "Both, with a border: Terraform for platform resources that live for years, bundles for project resources that change daily. Bundles understand Databricks development, for example prefixes per developer and building wheels. One owner per resource."
*Follow-up:* "Where do catalogs and schemas go?" Catalogs in Terraform. Schemas can go with the project, if the project owns them.
*Weak answer:* "Terraform for everything."

**5. How do you handle secrets and environments?**
*Strong answer:* "No secrets in the repository or pipeline: federation for deployment, Unity Catalog credentials and Key Vault at run time. Environments differ only in target variables. If code contains `if env == 'prod'`, then production runs untested code."
*Follow-up:* "How does dev get realistic data?" Masked samples or generated data, or read-only access to production gold with masks where policy allows.
*Weak answer:* "Config files per environment with passwords."

## Recap

- Thin notebooks, tested functions.
- Bundles for projects, Terraform for the platform.
- Deploy-time `${}` and run-time `{{}}` are different.
- Rolling back code does not roll back data.
- Expand, migrate, contract.

**Sources:** [Bundles](https://learn.microsoft.com/en-us/azure/databricks/dev-tools/bundles/), [Deployment modes](https://learn.microsoft.com/en-us/azure/databricks/dev-tools/bundles/deployment-modes), [Direct deployment](https://learn.microsoft.com/en-us/azure/databricks/dev-tools/bundles/direct), [CI/CD workflows](https://learn.microsoft.com/en-us/azure/databricks/dev-tools/ci-cd/flows), [GitHub Actions](https://learn.microsoft.com/en-us/azure/databricks/dev-tools/ci-cd/github), [Azure DevOps](https://learn.microsoft.com/en-us/azure/databricks/dev-tools/ci-cd/azure-devops), [Workload identity federation](https://learn.microsoft.com/en-us/azure/databricks/dev-tools/auth/provider-github), [Library dependencies](https://learn.microsoft.com/en-us/azure/databricks/dev-tools/bundles/library-dependencies), [Databricks Connect testing](https://learn.microsoft.com/en-us/azure/databricks/dev-tools/databricks-connect/python/testing)

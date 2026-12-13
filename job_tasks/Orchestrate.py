# Databricks notebook source
# MAGIC %run ../setup/data_generator

# COMMAND ----------

# MAGIC %run ../setup/bootstrap_helpers

# COMMAND ----------

from databricks.sdk import WorkspaceClient
from databricks.sdk.service import jobs

catalog = helios_identity()
username = spark.sql("SELECT current_user()").first()[0]
w = WorkspaceClient()

# Land the source for the Job to process (the Job tasks are pure ETL and do not land anything themselves).
for layer in ["helios_bronze", "helios_silver", "helios_gold"]:
    reset_schema(catalog, layer)
clear_landing(catalog)
ensure_landing(catalog, up_to_batch=3)

# Resolve the workspace folder of this notebook so the Job can point at the sibling job_tasks notebooks.
_ctx = dbutils.notebook.entry_point.getDbutils().notebook().getContext()
print(f"{_ctx}")
res = _ctx.notebookPath().get().rsplit("/", 1)[0]
print(f"{res}")
tasks_dir = _ctx.notebookPath().get().rsplit("/", 1)[0]
job_name = f"helios_medallion_{catalog}"


def find_job():
    """Look the Job up by name, so the self checks pass whether you built it with the SDK or in the UI."""
    return next(iter(w.jobs.list(name=job_name)), None)

# COMMAND ----------

def nb_task(key, notebook, deps=None):
    return jobs.Task(
        task_key=key,
        notebook_task=jobs.NotebookTask(notebook_path=f"{tasks_dir}/{notebook}", source=jobs.Source.WORKSPACE),
        depends_on=[jobs.TaskDependency(task_key=d) for d in (deps or [])],
        max_retries=2, min_retry_interval_millis=30_000,
    )


tasks = [nb_task("bronze", "01_bronze"),
         nb_task("silver", "02_silver", ["bronze"]),
         nb_task("scd", "03_scd", ["bronze"]),
         nb_task("gold", "04_gold", ["silver", "scd"]),
         nb_task("self_check", "05_self_check", ["gold"])]

for existing in w.jobs.list(name=job_name):     # replace any existing Job of this name
    w.jobs.delete(job_id=existing.job_id)

job_id = w.jobs.create(name=job_name, tasks=tasks, max_concurrent_runs=1).job_id
print(f"Created Job {job_id}: {job_name}")

# COMMAND ----------

def nb_task(key, notebook, deps=None):
    return jobs.Task(
        task_key=key,
        notebook_task=jobs.NotebookTask(notebook_path=f"{tasks_dir}/{notebook}", source=jobs.Source.WORKSPACE),
        depends_on=[jobs.TaskDependency(task_key=d) for d in (deps or [])],
        max_retries=2, min_retry_interval_millis=30_000,
    )


tasks = [nb_task("task_bronze", "Bronze"),
         nb_task("task_silver", "Silver", ["task_bronze"]),
         nb_task("task_scd", "SCD", ["task_bronze"]),
         nb_task("task_gold", "GOLD", ["task_silver", "task_scd"])]

for existing in w.jobs.list(name=job_name):     # replace any existing Job of this name
    w.jobs.delete(job_id=existing.job_id)

job_id = w.jobs.create(name=job_name, tasks=tasks, max_concurrent_runs=1).job_id
print(f"Created Job {job_id}: {job_name}")

# COMMAND ----------

job = find_job()
check_true("the medallion Job exists", job is not None)
info = w.jobs.get(job_id=job.job_id)
check("the Job has five tasks", 5, len(info.settings.tasks))
deps = {t.task_key: sorted(d.task_key for d in (t.depends_on or [])) for t in info.settings.tasks}
check("silver depends on bronze", ["task_bronze"], deps.get("task_silver"))
check("scd depends on bronze", ["task_bronze"], deps.get("task_scd"))
check("gold depends on silver and scd", ["task_scd", "task_silver"], deps.get("task_gold"))
# check("self_check depends on gold", ["gold"], deps.get("self_check"))
check_true("every task has retries", all((t.max_retries or 0) >= 2 for t in info.settings.tasks))

# COMMAND ----------

job = find_job()
info = w.jobs.get(job_id=job.job_id)
w.jobs.update(
    job_id=job.job_id,
    new_settings=jobs.JobSettings(
        tasks=info.settings.tasks, # keep the task graph from Task1
        schedule=jobs.CronSchedule(
            quartz_cron_expression="0 0 6 * * ?",     # 06:00 daily
            timezone_id="UTC",
            pause_status=jobs.PauseStatus.PAUSED,     # paused: this lab triggers runs on demand
        ),
        email_notifications=jobs.JobEmailNotifications(on_failure=[username]),
    ),
)
print("Schedule and failure alert added")

# COMMAND ----------

run = w.jobs.run_now(job_id=find_job().job_id).result()    # trigger and wait
print(f"Run {run.run_id} finished with {run.state.result_state}")
for t in run.tasks:
    print(f"  {t.task_key:<12} {t.state.result_state}")

# COMMAND ----------


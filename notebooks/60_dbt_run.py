# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "949c422a-f218-4114-a86e-1c00c83e4878",
# META       "default_lakehouse_name": "BankLakehouse",
# META       "default_lakehouse_workspace_id": "f2298ade-6dd2-4456-91d3-8fbcd24b8b37"
# META     }
# META   }
# META }

# MARKDOWN ********************

# # 60 · Run the dbt project
#
# Runs the `dbt/` project against a **Fabric Warehouse**. This is the bridge between
# the repository and the pipeline: the models live in Git, this notebook executes them.
#
# **Preconditions — this notebook cannot succeed without them:**
# 1. A `Warehouse` item in this workspace (a Lakehouse SQL endpoint is read-only, so
#    dbt cannot build there).
# 2. A service principal with Contributor on the workspace.
# 3. `FABRIC_SQL_SERVER`, `FABRIC_WAREHOUSE`, `AZURE_TENANT_ID`, `AZURE_CLIENT_ID`,
#    `AZURE_CLIENT_SECRET` available as environment variables. In production these come
#    from Key Vault via `notebookutils.credentials.getSecret`; never hardcode them.
# 4. The dbt project copied to `Files/dbt` in the lakehouse.
#
# It is **not** wired into `PL_BankDailyLoad`. Adding an activity that is guaranteed to
# fail would make the pipeline red for the wrong reason. Wire it as an optional branch
# once 1-3 exist.

# CELL ********************

import os
import shutil
import subprocess

PROJECT_SRC = "Files/dbt"
LOCAL_DIR = "/tmp/meridian_dbt"
PROFILES_DIR = "/tmp/dbt_profiles"

REQUIRED = [
    "FABRIC_SQL_SERVER",
    "FABRIC_WAREHOUSE",
    "AZURE_TENANT_ID",
    "AZURE_CLIENT_ID",
    "AZURE_CLIENT_SECRET",
]
missing = [k for k in REQUIRED if not os.getenv(k)]
if missing:
    raise RuntimeError(
        "dbt prerequisites not met. Missing environment variables: "
        + ", ".join(missing)
        + ". See the markdown cell above and dbt/README.md."
    )

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

%pip install dbt-fabric --quiet

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Stage the project and materialise the profile
#
# The profile is written at run time from environment variables so that no credential
# ever lands in Git or in a workspace file.

# CELL ********************

shutil.rmtree(LOCAL_DIR, ignore_errors=True)
notebookutils.fs.cp(PROJECT_SRC, f"file:{LOCAL_DIR}", True)
print("project staged at", LOCAL_DIR)
print("files:", sorted(os.listdir(LOCAL_DIR)))

os.makedirs(PROFILES_DIR, exist_ok=True)
with open(os.path.join(PROFILES_DIR, "profiles.yml"), "w") as f:
    f.write(
        "meridian_bank:\n"
        "  target: fabric\n"
        "  outputs:\n"
        "    fabric:\n"
        "      type: fabric\n"
        f"      server: \"{os.environ['FABRIC_SQL_SERVER']}\"\n"
        "      port: 1433\n"
        f"      database: \"{os.environ['FABRIC_WAREHOUSE']}\"\n"
        "      schema: gold\n"
        "      authentication: ActiveDirectoryServicePrincipal\n"
        f"      tenant_id: \"{os.environ['AZURE_TENANT_ID']}\"\n"
        f"      client_id: \"{os.environ['AZURE_CLIENT_ID']}\"\n"
        f"      client_secret: \"{os.environ['AZURE_CLIENT_SECRET']}\"\n"
        "      threads: 4\n"
    )
print("profile written")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Run
#
# Each step is fail-fast: a broken staging model stops before the marts are rebuilt, and
# a failed test stops the run. Same contract as the quality gate in the Spark path.

# CELL ********************

def dbt(*args):
    cmd = f"dbt {' '.join(args)} --profiles-dir {PROFILES_DIR}"
    print(f"$ {cmd}")
    result = subprocess.run(cmd, shell=True, cwd=LOCAL_DIR, capture_output=True, text=True)
    print(result.stdout[-4000:])
    if result.returncode != 0:
        print(result.stderr[-4000:])
        raise RuntimeError(f"failed: {cmd}")


dbt("debug")
dbt("run", "--select", "staging")
dbt("test", "--select", "staging")
dbt("run", "--select", "marts")
dbt("test")
print("dbt run and tests passed.")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# Source this before running airflow commands:  source scripts/airflow_env.sh
# Airflow has its own virtual environment, so its pinned packages never clash with dbt's.
export AIRFLOW_HOME="$HOME/airflow"                                      # Airflow's database, logs and settings
export AIRFLOW__CORE__DAGS_FOLDER="/workspaces/shelftruth/airflow/dags"  # the DAGs live in the repo, in Git
export AIRFLOW__CORE__LOAD_EXAMPLES="False"                              # hide Airflow's ~80 example DAGs
source "$HOME/airflow-venv/bin/activate"

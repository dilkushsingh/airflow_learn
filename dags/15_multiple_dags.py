from airflow.sdk import dag, task

from dag_orchestration_1 import first_orchestrator_dag
from dag_orchestration_2 import second_orchestrator_dag

@dag(dag_id="orchestrator_dag")
def dag_orchestrate_parent():

    @task
    def first_orchestrator_task():
        first_orchestrator_dag()

    @task
    def second_orchestrator_task():
        second_orchestrator_dag()

    first_orchestrator_task() >> second_orchestrator_task()

dag_orchestrate_parent()
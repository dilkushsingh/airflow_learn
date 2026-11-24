from airflow.sdk import dag, task
from airflow.operators.bash import BashOperator


@dag
def dag_operators():

    @task.python
    def first_task():
        print("This is the first task")

    @task.python
    def second_task():
        print("This is the second task")

    @task.bash
    def third_task():
        return "echo 'this is the third task'"

    fourth = BashOperator(
        task_id = "fourth_task",
        bash_command = "echo 'this is the fourth task'"
    )
        
    first = first_task()
    second = second_task()
    third = third_task()

    first >> second >> third >> fourth


dag_operators()

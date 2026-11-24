from airflow.sdk import dag, task
from pendulum import datetime


@dag(
        dag_id="schedule_preset",
        start_date=datetime(year=2026, month=11, day=1, tz="Asia/Kolkata"),
        schedule="@daily",
        catchup=True,
        is_paused_upon_creation=False
)
def schedule_preset():

    @task.python
    def first_task():
        print("This is the first task")

    @task.python
    def second_task():
        print("This is the second task")

    @task.python
    def third_task():
        print("this is the third task")

    first = first_task()
    second = second_task()
    third = third_task()

    first >> second >> third


schedule_preset()

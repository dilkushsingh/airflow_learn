from airflow.sdk import dag, task
from pendulum import datetime
from airflow.timetables.events import EventsTimetable


special_dates = EventsTimetable([
    datetime(2025, 1, 1),
    datetime(2025, 10, 16),
    datetime(2025, 12, 27),
    datetime(2025, 2, 28)
])


@dag(
    dag_id="special_dates_dag",
    schedule=special_dates,
    start_date=datetime(year=2025, month=1, day=1, tz="Asia/Kolkata"),
    end_date=datetime(year=2025, month=12, day=31, tz="Asia/Kolkata"),
    catchup=True
)
def special_dates_dag():

    @task.python
    def special_event_task(**kwargs):
        execution_date = kwargs['logical_date']
        print(f"Running task for special event on {execution_date}")

    special_event_task()

special_dates_dag()

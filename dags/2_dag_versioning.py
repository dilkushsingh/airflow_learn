from airflow.sdk import dag, task


@dag
def versioned_dag():

    @task.python
    def first_task():
        print("This is the first task")

    @task.python
    def second_task():
        print("This is the second task")

    @task.python
    def third_task():
        print("this is the third task")

    @task.python
    def version_task():
        print("This is a versioned task")

    first = first_task()
    second = second_task()
    third = third_task()
    version = version_task()

    first >> second >> third >> version


versioned_dag()

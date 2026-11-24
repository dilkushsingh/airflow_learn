from airflow.sdk import dag, task


@dag
def xcoms_dag_auto():

    @task.python
    def first_task():
        print("Extracting data")
        fetched_data = {"data": [1, 2, 3, 4, 5]}
        return fetched_data

    @task.python
    def second_task(data: dict):
        print("Transforming data")
        fetched_data = data['data']
        transformed_data = fetched_data * 2
        transformed_data_dict = {'trans_data': transformed_data}
        return transformed_data_dict

    @task.python
    def third_task(data: dict):
        loaded_data = data
        return loaded_data

    first = first_task()
    second = second_task(first)
    third = third_task(second)

    first >> second >> third


xcoms_dag_auto()

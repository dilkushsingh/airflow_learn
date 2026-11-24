from airflow.sdk import dag, task


@dag
def xcoms_dag_kwargs():

    @task.python
    def first_task(**kwargs):
        # Extracting ti from kwargs to push data to XCom
        ti = kwargs['ti']
        fetched_data = {"data": [1, 2, 3, 4, 5]}
        ti.xcom_push(key="return_result", value=fetched_data)


    @task.python
    def second_task(**kwargs):
        ti = kwargs['ti']
        fetched_data = ti.xcom_pull(task_ids='first_task', key='return_result')['data']
        transformed_data = fetched_data * 2
        transformed_data_dict = {'trans_data': transformed_data}
        ti.xcom_push(key="trans_data", value=transformed_data_dict)

    @task.python
    def third_task(**kwargs):
        ti = kwargs['ti']
        loaded_data = ti.xcom_pull(task_ids='second_task', key='trans_data')
        return loaded_data

    first = first_task()
    second = second_task()
    third = third_task()

    first >> second >> third


xcoms_dag_kwargs()

from airflow.sdk import dag, task


@dag
def parallel_tasks_branching():

    @task.python
    def extract_data_task(**kwargs):
        print("Extracting data...")
        ti = kwargs['ti']
        extracted_data = {
            "api_extracted_data": [1, 2, 3],
            "db_extracted_data": [4, 5, 6],
            "s3_extracted_data": [7, 8, 9],
            "weekend_flag": False
        }
        ti.xcom_push(key="return_value", value=extracted_data)

    @task.python
    def transform_task_api(**kwargs):
        print("Transforming API data")
        ti = kwargs['ti']
        api_data = ti.xcom_pull(task_ids='extract_data_task', key='return_value')['api_extracted_data']
        transformed_api_data = api_data * 2
        ti.xcom_push(key="trans_api_data", value=transformed_api_data)

    @task.python
    def transform_task_db(**kwargs):
        print("Transforming DB data")
        ti = kwargs['ti']
        db_data = ti.xcom_pull(task_ids='extract_data_task', key='return_value')['db_extracted_data']
        transformed_db_data = db_data * 2
        ti.xcom_push(key="trans_db_data", value=transformed_db_data)

    @task.python
    def transform_task_s3(**kwargs):
        print("Transforming S3 data")
        ti = kwargs['ti']
        s3_data = ti.xcom_pull(task_ids='extract_data_task', key='return_value')['s3_extracted_data']
        transformed_s3_data = s3_data * 2
        ti.xcom_push(key="trans_s3_data", value=transformed_s3_data)

    @task.branch
    def decider_task(**kwargs):
        ti = kwargs['ti']
        weekend_flag = ti.xcom_pull(task_ids="extract_data_task", key='return_value')['weekend_flag']
        if weekend_flag == 'true':
            return 'no_load_data_task'
        else:
            return 'load_data_task'

    @task.python
    def load_data_task(**kwargs):
        print("Loading data...")
        ti = kwargs['ti']
        trans_api_data = ti.xcom_pull(task_ids='transform_task_api', key="trans_api_data")
        trans_db_data = ti.xcom_pull(task_ids='transform_task_db', key="trans_db_data")
        trans_s3_data = ti.xcom_pull(task_ids='transform_task_s3', key="trans_s3_data")
        data_to_load = {
            "trans_api_data": trans_api_data,
            "trans_db_data": trans_db_data,
            "trans_s3_data": trans_s3_data
        }
        ti.xcom_push(key="data_to_load", value=data_to_load)

    @task.python
    def no_load_data_task(**kwargs):
        print("No data to load")
        ti = kwargs['ti']
        ti.xcom_push(key="data_to_load", value={})


    extract_data = extract_data_task()
    trans_api_data = transform_task_api()
    trans_db_data = transform_task_db()
    trans_s3_data = transform_task_s3()
    load_data = load_data_task()
    no_load_data = no_load_data_task()

    extract_data >> [trans_api_data, trans_db_data, trans_s3_data] >> decider_task() >> [load_data, no_load_data]

parallel_tasks_branching()

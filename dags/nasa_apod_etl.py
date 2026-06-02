from airflow import DAG
from airflow.providers.http.operators.http import HttpOperator
from airflow.sdk import task
from airflow.providers.postgres.hooks.postgres import PostgresHook
from datetime import datetime
import json

@task
# step 1: Create the table if it doesn't exist
def create_table():
    # initalise the Postgreshook
    postgres_hook = PostgresHook(postgres_conn_id="my_postgres_connection_id")

    # SQL query to create the table
    create_table_query = """
    CREATE TABLE IF NOT EXISTS apod_data (
    id SERIAL PRIMARY KEY,
    title varchar(255),
    explanation TEXT,
    url TEXT,
    date DATE,
    media_type varchar(50) 
    );
    """

    # Execute the table creation query
    postgres_hook.run(create_table_query)



# step 2: Extract the NASA API Data(APOD) [Extract pipeline]

extract_apod=HttpOperator(
    task_id='extract_apod',
    http_conn_id='nasa_api', # Connection ID defined in airflow for NASA API
    endpoint="planetary/apod", ## NASA Endpoint for APOD
    method='GET',
    data={"api_key":"{{conn.nasa_api.extra_dejson.api_key}}"}, # Using the api key from the connection
    response_filter = lambda response:response.json(), # Convert the response to JSON
)

# step 3: Transform the data (Pick the information that needs to be saved)
@task
def transform_apod_data(response):
    apod_data = {
        'title': response.get('title',''),
        'explanation': response.get('explanation',''),
        'url': response.get('url',''),
        'date': response.get('date',''),
        'media_type': response.get('media_type',''),
    }

    return apod_data


# step 4: Load the data into postgres
@task
def load_data_to_postgres(apod_data):
    # Initialise the postgresHook
    postgres_hook = PostgresHook(postgres_conn_id="my_postgres_connection_id")

    # Define the sql query
    insert_query = """
    INSERT INTO apod_data (title,explanation,url,date,media_type)
    VALUES (%s,%s,%s,%s,%s);
    """

    # Execute the query
    postgres_hook.run(insert_query, parameters=(
        apod_data['title'],
        apod_data['explanation'],
        apod_data['url'],
        apod_data['date'],
        apod_data['media_type']
    ))


# step 5: Verify the data with DBViewwer


with DAG(
    dag_id='nasa_apod_postgres',
    start_date=datetime(2026, 6, 1),
    schedule='@daily',
    catchup=False
) as dag:
    # step 6: define the task dependencies
    create_table() >> extract_apod 
    # Extract
    api_response = extract_apod.output
    # Transform
    transformed_data = transform_apod_data(api_response) 
    # Load
    load_data_to_postgres(transformed_data)
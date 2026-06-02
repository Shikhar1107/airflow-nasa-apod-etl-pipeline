# Airflow ETL Pipeline with PostgreSQL and NASA API

This project is a hands-on ETL pipeline built using **Apache Airflow**, **PostgreSQL**, **Docker**, and the **NASA Astronomy Picture of the Day (APOD) API**.

The goal of this project is to understand how Airflow can be used to orchestrate a real-world data pipeline where data is extracted from an external API, transformed into a structured format, and loaded into a PostgreSQL database.

---

## Project Overview

The pipeline follows a standard ETL workflow:

1. **Extract** data from NASA's APOD API.
2. **Transform** the API response and keep only the required fields.
3. **Load** the cleaned data into a PostgreSQL table.

Apache Airflow is used to schedule, monitor, and manage the complete workflow. PostgreSQL is used as the target database, and Docker is used to run the required services in an isolated environment.

---

## Tech Stack

* Apache Airflow
* PostgreSQL
* Docker
* Python
* NASA APOD API
* Airflow Hooks and Operators

---

## Key Features

* Built an Airflow DAG to automate the ETL workflow.
* Integrated an external REST API using Airflow HTTP operators.
* Used Airflow TaskFlow API for transformation logic.
* Loaded transformed data into PostgreSQL using Airflow hooks.
* Created the target database table automatically if it does not exist.
* Used Docker to run Airflow and PostgreSQL services locally.

---

## Architecture

The project contains three main stages:

### 1. Extract

The pipeline sends a request to NASA's Astronomy Picture of the Day API and fetches the response in JSON format.

The API response includes information such as:

* Title
* Explanation
* Image URL
* Date
* Media type

### 2. Transform

The extracted JSON response is processed using Python inside an Airflow task.

In this step, only the required fields are selected and prepared in a format suitable for insertion into the database.

### 3. Load

The transformed data is inserted into a PostgreSQL table.

If the required table does not already exist, the DAG creates it before loading the data.

---

## Workflow

The Airflow DAG performs the following steps:

```text
Create Table → Extract Data from API → Transform Data → Load Data into PostgreSQL
```

Each task runs in sequence, and Airflow manages the task dependencies.

---

## DAG Description

The DAG is responsible for:

* Creating the PostgreSQL table.
* Calling the NASA APOD API.
* Processing the API response.
* Inserting the final data into PostgreSQL.
* Scheduling the pipeline for regular execution.

---

## Database

The PostgreSQL table stores the processed APOD data. A typical table structure includes:

```sql
CREATE TABLE IF NOT EXISTS apod_data (
    id SERIAL PRIMARY KEY,
    title TEXT,
    explanation TEXT,
    url TEXT,
    date DATE,
    media_type TEXT
);
```

---

## Learning Outcomes

Through this project, I learned:

* How to create and run Airflow DAGs.
* How task dependencies work in Airflow.
* How to use Airflow operators and hooks.
* How to connect Airflow with PostgreSQL.
* How to extract data from an external API.
* How to structure a simple ETL pipeline.
* How Docker helps in running local data engineering projects.

---

## How to Run the Project

### 1. Clone the repository

```bash
git clone <your-repository-url>
cd <your-project-folder>
```

### 2. Start the Airflow environment

If using Astronomer Astro CLI:

```bash
astro dev start
```

### 3. Open Airflow UI

Once the containers are running, open the Airflow UI in your browser:

```text
http://localhost:8080
```

### 4. Trigger the DAG

In the Airflow UI:

1. Search for the DAG.
2. Enable the DAG.
3. Trigger it manually or wait for the scheduled run.
4. Check task logs to verify the ETL execution.

---

## Deployment with Astronomer Cloud

This project can also be deployed to Astronomer Cloud using the Astro CLI.

### 1. Log in to Astronomer

```bash
astro login
```

This opens a browser window where you can authenticate with your Astronomer account.

### 2. Deploy the Project

From the project root directory, run:

```bash
astro deploy
```

During deployment:

1. Create or select a Deployment.
2. Choose a cloud region.
3. Wait for Astro to build the Docker image.
4. Astro validates the DAGs and runs integrity tests.
5. The image is pushed to the Astronomer registry.
6. The deployment is updated automatically.

### 3. Access the Deployment

After a successful deployment, Astro provides:

* Deployment Dashboard URL
* Airflow Dashboard URL

Use the Airflow Dashboard URL to:

* View DAGs
* Trigger DAG runs
* Monitor task execution
* Check logs and task status

### 4. Configure Connections

Before running the DAG in Astronomer Cloud:

1. Create an HTTP connection for the NASA API.
2. Create a PostgreSQL connection for the target database.
3. Store any required API keys or credentials securely using Airflow Connections or Environment Variables.

### 5. Trigger the DAG

Once deployment is complete:

1. Open the Airflow Dashboard.
2. Enable the DAG.
3. Trigger a DAG run manually or wait for the scheduled execution.
4. Verify that the ETL pipeline completes successfully.


## Project Structure

```text
.
├── dags/
│   └── nasa_apod_etl.py
├── include/
├── plugins/
├── Dockerfile
├── requirements.txt
├── airflow_settings.yaml
└── README.md
```

---

## Future Improvements

Some possible improvements for this project:

* Add error handling for failed API requests.
* Store multiple days of APOD data.
* Add data validation before loading into PostgreSQL.
* Build a dashboard on top of the stored data.
* Add logging and alerting for failed DAG runs.
* Deploy the pipeline on a cloud environment.

---

## Acknowledgement

This project was built as part of my hands-on learning of Apache Airflow and ETL pipeline development. It is inspired by a tutorial and extended as a practical data engineering exercise.

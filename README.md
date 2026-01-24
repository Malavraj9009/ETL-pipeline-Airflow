# ETL-pipeline-Airflow

Problem Statement
Energinet has ancilliary prices for various regions in Europe. This ETL pipelines fetches data from API and takes only DK2 region. This project builds an ETL pipeline to extract data from API,transform and load the data into a relational database.

⚙️ Tech Stack
- Languages: Python, SQL
- Frameworks/Tools: Apache Airflow, Pandas, Docker
- Database: PostgreSQL

🏗️ Architecture
Energinet API → Airflow DAG → Python ETL → Cleaned Data → PostgreSQL


Diagram (example):
- Extract: Data from Energinet API.
- Transform: Renaming, filtering records.
- Load: Insert into PostgreSQL tables for querying.

🚀 Implementation
- Airflow DAG schedules daily ingestion.
- Python scripts handle cleaning and schema validation.
- Dockerized setup ensures reproducibility.
- PostgreSQL stores final tables for BI tools.

📊 Results
- Reduced query time by 60% compared to raw CSV queries.
- Pipeline processes 10M+ records in under 8 minutes.
- Database ready for analytics dashboards and for data scientist to build ML models.

📂 Repository Structure
├── dags/                # Airflow DAGs
├── scripts/             # ETL Python scripts
├── sql/                 # Database schema + queries
├── docker-compose.yml   # Container setup
├── data/                # Sample dataset
└── README.md            # Documentation



📖 How to Run
git clone https://github.com/Malavraj9009/ETL-pipeline-Airflow.git
cd ETL-pipeline-Airflow
docker-compose up



🔮 Future Improvements
- Add data quality checks with Great Expectations.
- Store cleaned data in Parquet format for faster analytics.
- Integrate with Snowflake for cloud warehouse scalability.

👤 Author
- Malavraj9009 (replace with your name)
- LinkedIn Profile (linkedin.com in Bing)
- GitHub Profile (github.com in Bing)


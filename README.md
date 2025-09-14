E-commerce  Data Pipeline with Medallion Architecture
This project implements an end-to-end ETL (Extract, Transform, Load) data pipeline for an e-commerce data using a Medallion Architecture on Azure and Databricks. The pipeline processes data through three distinct layers: Bronze, Silver, and Gold, each designed to progressively improve data quality and usability.

![alt text](Azure_Data_Architecture_Diagram.png)

Architecture
Bronze Layer: The raw data zone. It ingests data directly from the source system with minimal transformations.

Silver Layer: The validated data zone. It cleanses, validates, and enriches the Bronze data, creating a clean, enterprise-ready view.

Gold Layer: The curated data zone. It creates aggregated and business-specific tables optimized for analytics and reporting.

Project Flow
Source Data Setup
The pipeline starts with an 

Azure Database for MySQL flexible server containing orders and customers tables. To enable connectivity, the database is configured with public access, and firewall rules are set to allow access from the Databricks workspace.




Data Lake and State Management


Azure Blob Storage containers serve as the data lake, with dedicated directories for the Bronze, Silver, and Gold layers. A 

timestamp_state folder is used to store the latest last_updated_at timestamp for each table, enabling an efficient incremental data loading process in the Bronze layer.


Secret Management
To securely handle database credentials, the project uses a 

Databricks-backed secret scope, which is considered an efficient alternative to Azure Key Vault for this use case. The 


databricks CLI is used to create the scope and add the MySQL credentials as key-value pairs.


ETL Pipeline (Bronze to Gold)


Bronze Layer: Raw data is extracted from MySQL based on the last_updated_at timestamp and appended to Delta tables. The 

delta.enableChangeDataFeed option is enabled to track changes for downstream layers.


Silver Layer: This layer validates, cleanses, and enriches the data. It uses 

Delta Lake's Change Data Feed (CDF) for incremental updates. Data quality checks are performed, and bad records are quarantined. The 


orders table is handled using a Slowly Changing Dimension Type 1 (SCD1) approach (upserting data), while the customers table uses a SCD Type 2 (SCD2) approach to maintain a history of changes.


Gold Layer: This layer creates a curated, business-friendly table by aggregating orders data and joining it with the latest customer information from the Silver layer. The final output is written to the Gold layer using the 

overwrite mode to ensure the data is always a fresh and complete snapshot.

Orchestration
The entire end-to-end pipeline is automated using an Azure Data Factory (ADF) pipeline. ADF is configured with a linked service to the Databricks workspace , and three Databricks Notebook activities are linked sequentially (Bronze -> Silver -> Gold) to ensure the proper execution order. This approach automates the workflow and provides centralized monitoring
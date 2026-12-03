# ShopSmart-Ecommerce-Data-Engineering

End-to-End E-Commerce Data Engineering Pipeline using PySpark and AWS Glue



\# ShopSmart - E-Commerce Data Engineering Project



\## Project Overview

ShopSmart is an end-to-end E-Commerce Data Engineering project designed to process and analyze e-commerce data using PySpark and AWS services.



The project focuses on building an ETL pipeline, transforming raw data into analytics-ready datasets, and presenting business insights through an interactive Streamlit dashboard.



\## Technology Stack



\- Python

\- PySpark

\- AWS S3

\- AWS Glue

\- Streamlit

\- Pandas

\- Plotly

\- Parquet



\## Project Architecture



1\. Raw e-commerce data is stored in Amazon S3.

2\. AWS Glue is used to execute PySpark ETL processing.

3\. Data is cleaned and transformed into structured datasets.

4\. Processed data is stored in an analytics-ready format.

5\. Streamlit is used to visualize business insights.



\## Dashboard Features



\- Executive Overview

\- Sales Analysis

\- Product Performance

\- Customer Analysis

\- Data Explorer



\## Key Business Metrics



\- Total Sales / Revenue

\- Order Analysis

\- Monthly Revenue Trends

\- Product Performance

\- Customer Insights



\## Project Structure



```text

hcl\_project/

│

├── app.py

├── shopsmart\_etl.py

├── requirements.txt

├── README.md

└── .gitignore

```



\## Installation



Clone the repository:



```bash

git clone https://github.com/Raghavendra1854/ShopSmart-Ecommerce-Data-Engineering.git

```



Install dependencies:



```bash

pip install -r requirements.txt

```



\## Run Dashboard



```bash

streamlit run app.py

```



Note: Configure the processed Parquet data paths in app.py according to your local environment before running the dashboard.



\## AWS Services Used



\- Amazon S3: Cloud storage for data.

\- AWS Glue: Serverless ETL processing using PySpark.



\## Project Objective



To develop a reliable and scalable data engineering pipeline that transforms raw e-commerce data into meaningful business insights.

## Dashboard Preview

![ShopSmart Dashboard](dashboard-preview.png)



\## Author



Raghavendra Kumar




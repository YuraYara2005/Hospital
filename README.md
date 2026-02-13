Real-Time Hospital Operations & Bed Analytics Pipeline

This project implements a complete Big Data streaming pipeline designed to monitor hospital operational efficiency in real-time. The system tracks patient admissions and discharges, calculates live bed occupancy across departments, monitors Emergency Room (ER) wait times using rolling averages, and provides staffing insights based on patient flow trends.

🏗️ Architecture & Data Flow

The pipeline follows a robust Producer-Broker-Orchestrator-Analyst-Database architecture:

Data Generation (Python Producer): A custom Python script simulates high-velocity hospital event data (HL7-like JSON) including patient IDs, event types (ADMISSION/DISCHARGE), departments, and wait times.

Message Broker (Apache Kafka): Serves as the ingestion layer, handling raw event streams.

Data Orchestration & Cleaning (Apache NiFi): Consumes raw Kafka messages, performs schema validation, cleans "dirty" data (handling null identifiers), and publishes the refined stream back to a "clean" Kafka topic.

Streaming Analytics (PySpark Structured Streaming):

Stateful Processing: Tracks "Current Bed Occupancy" by department using stateful aggregations (+1 for admissions, -1 for discharges).

Time-Windowed Aggregation: Calculates 30-minute rolling average wait times for the ER.

Staffing Insights: Aggregates patient flow by the hour to identify peak operational periods.

Storage (MySQL): The processed analytical results are persisted into a relational database for dashboarding and historical reporting.

🛠️ Tech Stack

Language: Python 3.x (PySpark)

Streaming Engine: Apache Spark 4.0.1 (Structured Streaming)

Message Broker: Apache Kafka 3.9.1 / Zookeeper

Orchestration: Apache NiFi 1.28.0

Database: MySQL 8.0.44

Environment: Anaconda / Windows 11 / Java 17

📊 Analytics Implemented

Bed Occupancy: A stateful query that maintains a running total of patients currently assigned to departments (ICU, ER, Radiology, Surgery, etc.).

ER Wait Time Metrics: A windowed aggregation that computes the average wait time for incoming ER patients over a 30-minute sliding window, updated every 5 minutes.

Staffing Trends: An hourly count of admissions and discharges to help hospital management optimize nurse-to-patient ratios during peak hours.

🚀 Key Learning Outcomes

Successfully resolved dependency conflicts between Spark 4.0.1 (Scala 2.13) and Kafka connectors.

Implemented robust error handling within NiFi to manage data quality issues (Null PID handling).

Configured JDBC Sinks in a streaming environment to write micro-batches directly to MySQL.

Managed an end-to-end distributed system on a local environment using environment variables and custom drivers.

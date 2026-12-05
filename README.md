# FC Barcelona 2026/27 Data Platform

An end-to-end data engineering and full-stack data platform designed to collect, process, manage, discover, and distribute FC Barcelona football data for the 2026/27 season.

The project is developed in two phases, combining a Databricks-based data engineering architecture with a web-based data product marketplace.

## Phase 1 – Data Engineering Platform

Built an automated data engineering pipeline using Databricks and PySpark to ingest and transform football data from SofaScore APIs.

### Data Ingestion
- Integrated SofaScore football APIs through RapidAPI.
- Automated extraction of team, squad, player, competition, season, match, match statistics, and player performance data.
- Implemented API-based ingestion using Python and REST requests.
- Stored raw JSON responses in Databricks Unity Catalog Volumes.
- Captured ingestion timestamps, record counts, execution status, and error information.
- Implemented pagination and handling for unavailable API responses.

### Data Processing Architecture

Implemented the Medallion Architecture using Delta Lake:

- **Bronze Layer:** Raw data ingestion using Spark Declarative Pipelines and Auto Loader.
- **Silver Layer:** Data cleaning, transformation, filtering, nested JSON flattening, and structured data preparation.
- **Gold Layer:** Analytics-ready datasets designed for downstream consumption.

### Technologies and Engineering Concepts
- Databricks
- Apache Spark and PySpark
- Delta Lake
- Unity Catalog
- Spark Declarative Pipelines (SDP)
- Auto Loader
- Schema Evolution
- Auto CDC
- Slowly Changing Dimension Type 1 (SCD Type 1)
- Incremental data processing
- REST API integration
- Python

The resulting Gold datasets provide structured football data for analytics and downstream applications.

## Phase 2 – Data Product Discovery and Distribution Platform

Developed a full-stack web application called **FC Barcelona 2026/27 Data Hub**, built on top of the Databricks data engineering platform.

The application provides a centralized interface where consumers can discover available data products, inspect their metadata, request access, and receive data in their own environments.

### Consumer Features
- Consumer registration, authentication, and profile management.
- Browse and search published data products.
- Explore data categories.
- View dynamically synchronized product metadata and schemas.
- Preview up to five rows of data in read-only mode.
- Submit data subscription requests.
- Track subscription request status and administrator responses.
- View active subscriptions.
- Manage and revoke subscriptions.
- Receive data through supported destination environments.

### Administrator Features
- Centralized administrator dashboard.
- Manage data products and publication status.
- Synchronize product metadata and schemas from Databricks.
- Review, approve, or reject subscription requests.
- Manage consumer accounts.
- Configure and manage Databricks connections.
- Monitor data synchronization and execution history.
- Manage data access and distribution workflows.

### Data Distribution Architecture
- Databricks acts as the source of truth for published Gold datasets.
- Provider and Consumer Databricks workspaces are handled separately.
- Consumers can receive approved datasets in their own Databricks environment.
- PostgreSQL is supported as another data delivery destination.
- Subscription activation and revocation are managed through the application.
- Server-side access controls and credential handling protect the distribution process.

### Application Technologies
- Next.js
- React
- TypeScript
- Tailwind CSS
- Neon PostgreSQL
- Databricks SQL Statement Execution API
- Resend
- GitHub
- Render

## Overall Architecture

**SofaScore APIs → Databricks Data Engineering → Bronze → Silver → Gold → FC

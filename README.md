Distributed Game Market Intelligence Platform

Project Overview

The Distributed Game Market Intelligence Platform is a distributed data engineering project built using Hadoop HDFS, Apache Spark, PostgreSQL, Python, Docker, and Tailscale.

The platform collects live PC game market data from three major storefronts: Steam, GOG, and itch.io. It stores raw metadata and cover images in HDFS, processes and transforms the data using Apache Spark, and maintains a normalized PostgreSQL data warehouse for business intelligence and market analysis.

The project demonstrates a complete six-stage distributed data pipeline running across four separate Ubuntu laptops connected through a private Tailscale mesh network.

Key Project Highlights

- 4-node distributed cluster across four Ubuntu laptops.
- 3 PC game storefronts: Steam, GOG, and itch.io.
- 1,109 collected game listings.
- 1,110 files stored in HDFS.
- 26.9 MB optimized storage footprint.
- HDFS replication factor of 3.
- 1,092 unique games after deduplication.
- 8 Spark processing partitions.
- 6 normalized PostgreSQL tables.
- 7 SQL business intelligence queries.
- 4 automated market analytics charts.
- Live HDFS worker failure and recovery testing.
- Individual technical examinations to assess every team member's understanding of the complete project.

---

Technologies Used

| Technology | Purpose |
|---|---|
| Python | Data collection and pipeline orchestration |
| BeautifulSoup | HTML parsing and web scraping |
| Requests | HTTP requests and data collection |
| Hadoop HDFS | Distributed file storage |
| Apache Spark 3.5.3 | Distributed data processing and ETL |
| PostgreSQL | Relational data warehouse |
| Psycopg2 | PostgreSQL database connectivity |
| Docker & Docker Compose | Containerized cluster deployment |
| Tailscale | Secure networking between laptops |
| Pillow | Image resizing and optimization |
| Matplotlib | Data visualization |
| SQL | Business intelligence and analytical queries |

---

Why Tailscale Is Required

This project uses a distributed Hadoop HDFS and Apache Spark architecture across four separate student laptops.

Since the laptops operate on different home networks and behind different routers, direct communication between the machines is not automatically available.

Therefore, we use Tailscale, which creates a private encrypted WireGuard-based mesh network.

Each laptop receives its own stable private Tailscale IP address. These addresses allow the Hadoop NameNode, DataNodes, Spark Master, Spark Workers, and PostgreSQL services to communicate across the distributed cluster.

Tailscale is an essential part of our networking architecture because HDFS and Spark require communication between different physical machines, not just communication within one local computer.

All four laptops must have Tailscale connected while running the distributed pipeline and performing HDFS replication, Spark processing, and database synchronization.

---

System Architecture

The project follows a six-stage automated pipeline.

End-to-End Data Flow

1. Web scraping from Steam, GOG, and itch.io.
2. Image optimization and HDFS data ingestion.
3. Distributed Spark ETL and data cleaning.
4. PostgreSQL warehouse synchronization.
5. Automated market analytics visualization.
6. SQL business intelligence and data audits.

Four-Node Cluster Architecture

| Node | Services | Main Responsibility |
|---|---|---|
| Master + Worker 1 | NameNode, DataNode, Spark Master, Spark Worker, PostgreSQL | Cluster orchestration and Spark ETL |
| Worker 2 | DataNode, Spark Worker, PostgreSQL | Distributed processing and database synchronization |
| Worker 3 | DataNode, Spark Worker, PostgreSQL | HDFS storage and failover testing |
| Worker 4 | DataNode, Spark Worker, PostgreSQL | Distributed processing and SQL analytics |

Each machine contributes resources to the shared distributed environment.

The master coordinates the cluster, while the worker machines provide additional storage, processing, and database resources.

---

Six-Stage Pipeline Implementation

Stage 1: Multi-Storefront Web Scraping

Main File:`scraper.py`

The first stage collects game market information from three different PC gaming storefronts:

- Steam
- GOG
- itch.io

The scraper uses different extraction methods depending on the structure of each website.

- Steam: Steam search endpoint and HTML attributes.
- GOG: GOG catalog API and product identifiers.
- itch.io: HTML search pages and game identifiers.

BeautifulSoup and Requests are used to extract relevant information, including:

- Game titles
- Prices
- Original prices
- Discounts
- Ratings
- Genres
- Release dates
- Storefront identifiers
- Cover image URLs

The extracted information is standardized into a unified JSON structure.

Output:
- `data/raw/games_raw.json`
- `data/media/` containing downloaded cover images.

The documented project run collected 1,109 listings: 370 from Steam, 370 from GOG, and 369 from itch.io.

Stage 2: HDFS Lakehouse and Media Optimization

Main File: `storage/hdfs_client.py`

The second stage uploads raw metadata and cover images into Hadoop Distributed File System.

Before uploading, Pillow is used to optimize large images.

Images larger than 50 KB are resized to a maximum dimension of 480 × 480 pixels to reduce network traffic and storage requirements.

The project uses a two-stage upload strategy:

1. Upload files with replication factor 1.
2. Increase the target replication factor to 3 so HDFS can distribute replicas across available DataNodes.

Parallel WebHDFS upload threads improve ingestion performance.

The resulting HDFS dataset contains:

- 1 JSON metadata file.
- 1,109 cover images.
- 1,110 total files.
- Approximately 26.9 MB of optimized data.

Stage 3: Distributed Spark ETL

Main File: `etl/spark_etl.py`

Apache Spark processes the raw JSON data directly from HDFS.

The ETL pipeline performs:

- Data extraction from HDFS.
- Schema standardization.
- Game title normalization.
- Duplicate title identification.
- Price and discount conversion.
- Release date parsing.
- Genre normalization.
- Missing-value handling.
- PostgreSQL loading.

The project uses eight Spark partitions to distribute processing across available workers.

The pipeline also monitors available Spark workers and waits for executors to become ready before processing.

After transformation, 1,109 storefront listings are consolidated into 1,092 unique game titles.

Missing release dates are preserved as NULL rather than creating inaccurate values.

### Stage 4: PostgreSQL Warehouse Synchronization

Main File: `storage/pg_sync.py`

The fourth stage synchronizes the PostgreSQL database from the master machine to the available worker databases.

The warehouse uses a normalized Third Normal Form (3NF) relational structure consisting of six tables:

| Table | Description |
|---|---|
| `sources` | Storefront information |
| `games` | Deduplicated game records |
| `genres` | Normalized genre information |
| `game_listings` | Store-specific game listings and prices |
| `game_genres` | Game-to-genre relationships |
| `media_assets` | HDFS image path references |

The synchronization process includes:

- Parent-to-child foreign-key loading order.
- Batch insertion using Psycopg2.
- Transactions for reliable synchronization.
- Database sequence resets.
- Worker availability checks.
- Skipping unavailable worker databases.

The worker databases receive synchronized copies of the six warehouse tables.

This allows each connected laptop to perform local SQL queries against its own PostgreSQL database.

### Stage 5: Automated Market Visualization

Main File:`analytics/visualize.py`

The fifth stage generates four market analytics charts using Matplotlib.

The visualizations include:

1. **Storefront Comparison:** Compares pricing, free listings, and discounts across Steam, GOG, and itch.io.
2. **Top Discounts:** Identifies the largest promotional discounts and potential savings.
3. **Genre Pricing:** Analyzes average game prices across different genres.
4. **Release Year Trends:** Shows catalog volume and pricing trends based on available release dates.

The charts are exported as PNG files under `analytics/output/`.

### Stage 6: SQL Business Intelligence

Main File:`analytics/query_tables.py`

The final stage executes seven SQL business intelligence queries and two technical audits.

The analytical queries cover:

1. Storefront pricing and free-to-play comparison.
2. Cross-store game matching and price comparison.
3. Top promotional discounts.
4. Genre pricing and catalog volume.
5. Release-year catalog breakdown.
6. Top genres by storefront.
7. Price-tier market segmentation.

The technical audits verify database row counts and confirm that media assets are stored as HDFS paths rather than binary image files inside PostgreSQL.

These queries help identify pricing differences, discount opportunities, storefront business models, and market trends.

---

HDFS Replication and Fault Tolerance

One of the main objectives of this project is to demonstrate distributed storage reliability.

Hadoop HDFS maintains multiple copies of file blocks across available DataNodes according to the configured replication factor.

Our target replication factor is 3.

During the live failover experiment, Worker 3 was deliberately stopped while HDFS replication was in progress.

The NameNode detected the unavailable worker and continued managing replication using the remaining available nodes.

After the failure test, HDFS filesystem verification reported:

- HEALTHY filesystem status.
- Zero missing blocks.
- Zero corrupt blocks.

This experiment demonstrates how HDFS redundancy helps protect stored data when a worker becomes unavailable.

---

Engineering Challenges and Solutions

| Challenge | Solution |
|---|---|
| Large image uploads over Tailscale | Pillow image resizing and optimized parallel uploads |
| Unstable network connections | Tailscale mesh networking and heartbeat monitoring |
| Worker failures during replication | HDFS replication and automatic block recovery |
| Different storefront data structures | Unified PySpark transformation pipeline |
| Duplicate game titles | Canonical title normalization |
| Missing release dates | Preserving missing values as NULL |
| PostgreSQL foreign-key errors | Parent-to-child synchronization |
| Database sequence inconsistencies | Automatic sequence resets |

---

How to Run the Project

1. Clone the Repository

```bash
git clone https://github.com/bhagavath12/distributed-game-data-pipeline.git

cd distributed-game-data-pipeline
```

2. Create a Python Virtual Environment

```bash
python3 -m venv .venv

source .venv/bin/activate
```

3. Install Dependencies

```bash
pip install -r requirements.txt
```

4. Configure Environment Variables

Copy the example environment file:

```bash
cp .env.example .env
```

Configure the following according to the actual cluster environment:

- TAILSCALE_IP
- HDFS_HOST
- SPARK_MASTER
- DB_HOST
- Database credentials

Each laptop must use its own Tailscale IP address.

Keep the `.env` file private and never commit credentials to GitHub.

5. Connect All Four Laptops

Make sure Tailscale is installed and connected on all four machines.

Verify the Tailscale IP:

```bash
tailscale ip -4
```

6. Start the Master Services

On the master laptop:

```bash
docker compose up -d
```

Check the containers:

```bash
docker compose ps
```

7. Start Worker Services

On each worker laptop:

```bash
docker compose -f docker-compose.worker.yml up -d
```

Check worker containers:

```bash
docker compose -f docker-compose.worker.yml ps
```

Make sure all available DataNodes and Spark Workers are connected to the master before running the complete pipeline.

8. Run the Complete Pipeline

From the project directory on the orchestration machine:

```bash
python3 run_pipeline.py --limit 370
```

This command executes the six pipeline stages sequentially.

Additional Commands

Run scraping separately:

```bash
python3 scraper.py --limit 370
```

Run the remaining pipeline stages using existing scraped data:

```bash
python3 run_pipeline.py --skip-scrape
```

Run the pipeline with the interactive SQL interface:

```bash
python3 run_pipeline.py --limit 370 --interactive
```

---

Repository Structure

```text
distributed-game-data-pipeline/
│
├── analytics/
│   ├── query_tables.py
│   ├── visualize.py
│   └── output/
│
├── data/
│   ├── raw/
│   └── media/
│
├── etl/
│   └── spark_etl.py
│
├── storage/
│   ├── cluster_health.py
│   ├── hdfs_client.py
│   └── pg_sync.py
│
├── scraper.py
├── run_pipeline.py
│
├── docker-compose.yml
├── docker-compose.worker.yml
├── requirements.txt
├── .env.example
├── .gitignore
│
└── README.md
```



---

Team Collaboration and Project Understanding

This project was developed collaboratively as a distributed data engineering system.

Since the project required a real HDFS and Spark cluster across four separate laptops, every team member's machine participated in the shared infrastructure.

The implementation was organized into different responsibilities to make development and coordination easier. However, the six pipeline stages are interconnected, and understanding the complete workflow is important.

The overall project workflow includes:

- Web scraping and data ingestion.
- HDFS storage and replication.
- Distributed Spark processing.
- PostgreSQL warehouse management.
- Database synchronization.
- SQL analytics and visualization.
- Cluster monitoring and fault tolerance.

The division of implementation responsibilities supported parallel development, while the complete architecture, execution flow, and integration were understood across the team.

This approach helped us build and operate a distributed system rather than simply developing separate independent scripts.

Individual Examination and Technical Assessment

In addition to collaborative development, **individual examinations were conducted for every team member** to evaluate their personal technical knowledge and understanding of the project.

Each team member was individually assessed on their understanding of the complete project architecture, implementation, execution flow, technical decisions, challenges, and solutions.

The assessment covered all major components, including:

- Python web scraping and multi-storefront data ingestion.
- Hadoop HDFS architecture, storage, and replication.
- Tailscale networking and distributed cluster communication.
- Apache Spark architecture, partitions, executors, and ETL.
- PostgreSQL database design and 3NF normalization.
- Database synchronization and foreign-key relationships.
- SQL business intelligence queries.
- Data visualization and analytical results.
- Worker failure detection and HDFS fault tolerance.
- Complete end-to-end pipeline execution.

Every team member was expected to explain how the different components work together, rather than focusing only on their initially assigned responsibilities.

The individual examinations demonstrated that all team members understood the entire project, from initial data collection to distributed storage, processing, database management, and final analytics.

Therefore, the project involved both collaborative implementation and individual technical accountability, ensuring that every member developed comprehensive knowledge of the complete distributed data engineering system.

---

Limitations and Future Improvements

Although the project successfully demonstrates a distributed Hybrid Lakehouse, several improvements are possible.

1. High Availability: Introduce NameNode high availability to reduce the master node's single point of failure.
2. Genre Standardization: Improve genre synonym mapping across different storefronts.
3. Automated Scheduling: Use Apache Airflow for scheduled incremental scraping.
4. Real-Time Processing: Introduce Apache Kafka for real-time price updates.
5. Machine Learning: Develop discount prediction models using historical price information.
6. Interactive Dashboard: Integrate Apache Superset or Grafana for live market analytics.
7. Scalability: Improve large-scale database loading using partitioned Parquet and Spark JDBC.
8. Security: Implement stronger secrets management and production-level monitoring.

---

Conclusion

The Distributed Game Market Intelligence Platform demonstrates how a distributed data engineering architecture can collect, store, process, synchronize, and analyze real-world market information across multiple physical machines.

By combining Hadoop HDFS, Apache Spark, PostgreSQL, Python, Docker, and Tailscale, we developed an automated six-stage Hybrid Lakehouse pipeline.

The project demonstrates distributed storage, fault tolerance, parallel processing, relational database normalization, multi-node synchronization, and business intelligence using real storefront data.

The project also involved individual technical examinations to ensure that every team member understood the complete system and could independently explain its architecture and implementation.

The result is a practical demonstration of an end-to-end distributed data engineering system built across four student laptops, combining collaborative development with individual technical understanding.

---

Project Information

Project Title: Distributed Game Market Intelligence Platform

Institution: SRH University Heidelberg, Germany

Program: M.Sc. Applied Data Science and Artificial Intelligence (ADSAI)

Semester: 1st Semester

Course: Data Engineering

Year: 2026

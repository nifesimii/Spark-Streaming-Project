# Unstructured Spark Streaming Project

A scalable Apache Spark Streaming application designed to process and transform unstructured job bulletin data into structured, queryable formats. This project leverages PySpark to extract meaningful information from text files and JSON documents using custom User-Defined Functions (UDFs) and pattern matching, then streams the processed data to AWS S3 in Parquet format.

## 📋 Table of Contents

- [Overview](#overview)
- [Features](#features)
- [Architecture](#architecture)
- [Prerequisites](#prerequisites)
- [Installation & Setup](#installation--setup)
- [Configuration](#configuration)
- [Usage](#usage)
- [Project Structure](#project-structure)
- [Data Processing](#data-processing)
- [Technologies Used](#technologies-used)
- [Docker Deployment](#docker-deployment)
- [AWS Glue Setup & Data Cataloging](#-aws-glue-setup--data-cataloging)
- [Querying Data with Redshift or DBeaver](#-querying-data-with-redshift-or-dbeaver)
- [Troubleshooting](#troubleshooting)
- [Contributing](#contributing)

## 🎯 Overview

This project processes job bulletin documents (currently supporting text files and JSON) and extracts structured information including:
- Job position titles and class codes
- Salary ranges (start and end)
- Application dates (open and close dates)
- Job requirements and qualifications
- Job duties and responsibilities
- Selection process information
- Experience and education requirements
- Application submission methods

The processed data is streamed in real-time to AWS S3, then cataloged using AWS Glue Crawler into the AWS Glue Data Catalog, making it queryable via AWS Redshift Spectrum or SQL clients like DBeaver for downstream analytics, reporting, and data science workflows.

## ✨ Features

- **Multi-format Input Support**: Processes text files (.txt) and JSON documents with extensibility for CSV, PDF, video, and image formats
- **Real-time Streaming**: Uses Apache Spark Structured Streaming for continuous data processing
- **Intelligent Data Extraction**: Custom UDF functions with regex patterns to extract structured fields from unstructured text
- **Cloud Integration**: Direct integration with AWS S3 for scalable data storage
- **AWS Glue Integration**: Automatic schema discovery and cataloging using AWS Glue Crawler
- **Queryable Data**: Data cataloged in AWS Glue Data Catalog for easy querying with Redshift or DBeaver
- **Dockerized Deployment**: Easy deployment using Docker Compose with a Spark cluster (1 master, 4 workers)
- **Fault Tolerance**: Checkpointing support for reliable stream processing with recovery capabilities
- **Performance Optimized**: Configured with memory optimization and S3 connection pooling

## 🏗️ Architecture

```
┌─────────────────┐
│  Input Sources  │
│  (Text/JSON)    │
└────────┬────────┘
         │
         ▼
┌─────────────────┐
│  Spark Session  │
│  (PySpark)      │
└────────┬────────┘
         │
         ▼
┌─────────────────┐
│  UDF Processing │
│  (Data Extract) │
└────────┬────────┘
         │
         ▼
┌─────────────────┐
│  Data Union     │
│  (Merge Streams)│
└────────┬────────┘
         │
         ▼
┌─────────────────┐
│  S3 Output      │
│  (Parquet)      │
└────────┬────────┘
         │
         ▼
┌─────────────────┐
│  AWS Glue       │
│  Crawler        │
└────────┬────────┘
         │
         ▼
┌─────────────────┐
│  AWS Glue       │
│  Data Catalog   │
└────────┬────────┘
         │
         ▼
┌─────────────────┐
│  Query Tools    │
│  (Redshift/     │
│   DBeaver)      │
└─────────────────┘
```

### Complete Data Pipeline Flow

1. **Read Streams**: Reads from multiple input directories (text and JSON files)
2. **Extract Fields**: Applies UDF functions to extract structured data using regex patterns
3. **Union Data**: Combines data from multiple streams into a single unified DataFrame
4. **Write Stream**: Continuously writes processed data to S3 in Parquet format with checkpointing
5. **Glue Crawler**: AWS Glue Crawler scans the S3 data and discovers schema
6. **Data Catalog**: Crawler creates/updates table metadata in AWS Glue Data Catalog
7. **Query & Analysis**: Query the cataloged data using AWS Redshift Spectrum or DBeaver

## 📦 Prerequisites

Before you begin, ensure you have the following installed:

- **Docker** (version 20.10 or higher)
- **Docker Compose** (version 1.29 or higher)
- **Python 3.9+** (if running locally)
- **AWS Account** with S3 bucket access
- **AWS Credentials** (Access Key and Secret Key) with appropriate S3, Glue, and Redshift permissions
- **AWS Glue** service enabled in your AWS account
- **AWS Redshift** cluster (optional, for querying) OR **DBeaver** (or any SQL client that supports AWS Glue Data Catalog)

## 🚀 Installation & Setup

### 1. Clone the Repository

```bash
git clone <repository-url>
cd Unstructured-Spark-Streaming-Project
```

### 2. Configure AWS Credentials

Edit `jobs/config/config.py` and add your AWS credentials:

```python
configuration = {
    'AWS_ACCESS_KEY': 'YOUR_AWS_ACCESS_KEY',
    'AWS_SECRET_KEY': 'YOUR_AWS_SECRET_KEY'
}
```

**⚠️ Security Note**: For production deployments, use environment variables or AWS IAM roles instead of hardcoding credentials.

### 3. Prepare Input Data

Organize your input files in the following directories:

```
jobs/input/
├── input_text/     # Place .txt files here
├── input_json/     # Place .json files here
├── input_csv/      # Place .csv files here (future support)
├── input_pdf/      # Place .pdf files here (future support)
├── input_video/    # Place video files here (future support)
└── input_img/      # Place image files here (future support)
```

### 4. Update S3 Configuration

In `jobs/main.py`, update the S3 bucket paths for checkpoint and output:

```python
query = streamWriter(
    union_dataframe, 
    's3a://your-bucket-name/checkpoints/',
    's3a://your-bucket-name/data/spark_unstructed'
)
```

### 5. Start Spark Cluster with Docker

```bash
docker-compose up -d
```

This will start:
- 1 Spark Master (accessible at `http://localhost:9090`)
- 4 Spark Workers

Verify the cluster is running:

```bash
docker-compose ps
```

## ⚙️ Configuration

### Spark Configuration

The application is configured with the following Spark settings in `jobs/main.py`:

- **Memory Settings**: 512MB for driver and executor (adjust based on data volume)
- **Partitions**: 4 shuffle partitions (optimize for your cluster size)
- **S3 Connection Pool**: Maximum 100 connections
- **Streaming Trigger**: 60-second intervals
- **Batch Size**: Maximum 2 files per trigger

### Input Paths

The application uses different paths for local development vs. Docker deployment:

**Local Development** (commented in code):
```python
text_input_dir = 'file:///absolute/path/to/input_text'
```

**Docker Deployment** (current):
```python
text_input_dir = 'file:///opt/bitnami/spark/jobs/input/input_text'
```

## 💻 Usage

### Running with Docker

1. **Start the Spark cluster**:
   ```bash
   docker-compose up -d
   ```

2. **Submit the Spark job**:
   ```bash
   docker exec -it spark-master bash
   cd /opt/bitnami/spark/jobs
   /opt/bitnami/spark/bin/spark-submit \
     --master spark://spark-master:7077 \
     --packages org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.262 \
     main.py
   ```

3. **Monitor the Spark UI**:
   Open `http://localhost:9090` in your browser to view:
   - Running applications
   - Executor status
   - Job progress
   - Streaming query statistics

4. **Stop the cluster**:
   ```bash
   docker-compose down
   ```

### Running Locally (Development)

If you have PySpark installed locally:

```bash
cd jobs
python main.py
```

**Note**: Ensure you have all required dependencies installed and update the input paths in `main.py` for local development.

## 📁 Project Structure

```
Unstructured-Spark-Streaming-Project/
├── docker-compose.yml          # Docker Compose configuration for Spark cluster
├── README.md                   # Project documentation
├── jobs/
│   ├── __init__.py
│   ├── main.py                 # Main Spark application entry point
│   ├── udf_utils.py            # Custom UDF functions for data extraction
│   ├── config/
│   │   ├── __init__.py
│   │   └── config.py           # Configuration file (AWS credentials)
│   ├── input/                  # Input data directories
│   │   ├── input_text/         # Text files (.txt)
│   │   ├── input_json/         # JSON files (.json)
│   │   ├── input_csv/          # CSV files (future)
│   │   ├── input_pdf/          # PDF files (future)
│   │   └── input_video/        # Video files (future)
│   └── output/                 # Output directory (if writing locally)
└── .gitignore                  # Git ignore rules
```

## 🔄 Data Processing

### Extracted Fields

The application extracts the following fields from job bulletins:

| Field | Type | Description |
|-------|------|-------------|
| `file_name` | String | Name of the source file |
| `position` | String | Job position title |
| `classcode` | String | Job classification code |
| `salary_start` | Double | Starting salary amount |
| `salary_end` | Double | Ending salary amount |
| `start_date` | Date | Application opening date |
| `end_date` | Date | Application closing date |
| `req` | String | Job requirements and qualifications |
| `notes` | String | Additional notes or information |
| `duties` | String | Job duties and responsibilities |
| `selection` | String | Selection process information |
| `experience_length` | String | Required years of experience |
| `education_length` | String | Required years of education |
| `application_location` | String | Application submission method |

### UDF Functions

The project includes custom UDF functions in `udf_utils.py`:

- `extract_file_name()` - Extracts filename from content
- `extract_position()` - Extracts job position title
- `extract_class_code()` - Extracts classification code
- `extract_salary()` - Extracts salary range (start and end)
- `extract_start_date()` - Extracts application opening date
- `extract_end_date()` - Extracts application closing date
- `extract_requirements()` - Extracts job requirements section
- `extract_notes()` - Extracts notes section
- `extract_duties()` - Extracts duties section
- `extract_selection()` - Extracts selection process information
- `extract_experience_length()` - Extracts experience requirements
- `extract_education_length()` - Extracts education requirements
- `extract_application_location()` - Determines if application is online or in-person

## 🛠️ Technologies Used

- **Apache Spark 3.3.2** - Distributed processing engine
- **PySpark** - Python API for Spark
- **Hadoop AWS 3.3.4** - S3 integration
- **AWS Java SDK 1.12.262** - AWS service integration
- **AWS Glue** - Schema discovery and data cataloging service
- **AWS Glue Data Catalog** - Central metadata repository
- **AWS S3** - Object storage for processed data
- **AWS Redshift Spectrum** (Optional) - Query engine for S3 data via Glue Catalog
- **DBeaver** (Optional) - SQL client for querying Glue Catalog tables
- **Docker** - Containerization
- **Docker Compose** - Multi-container orchestration
- **Parquet** - Columnar storage format
- **Python 3.9+** - Programming language
- **Bitnami Spark Image** - Pre-configured Spark Docker image

## 🐳 Docker Deployment

### Docker Compose Services

- **spark-master**: Spark master node (ports: 8080, 7077)
- **spark-worker-1/2/3/4**: Four Spark worker nodes

### Environment Variables

The Docker Compose configuration sets:
- `SPARK_MODE`: master/worker
- `SPARK_WORKER_CORES`: 2 cores per worker
- `SPARK_WORKER_MEMORY`: 1GB per worker
- `SPARK_MASTER_URL`: Connection URL for workers

### Volume Mounts

The `jobs` directory is mounted to `/opt/bitnami/spark/jobs` in all containers, enabling:
- Code sharing across containers
- Easy updates without rebuilding images
- Access to input data from containers

## 🔧 Troubleshooting

### Issue: Spark job fails to connect to S3

**Solution**: 
- Verify AWS credentials in `jobs/config/config.py`
- Ensure AWS credentials have S3 read/write permissions
- Check S3 bucket names and paths are correct

### Issue: No data is being processed

**Solution**:
- Verify input files exist in the correct directories
- Check file permissions are readable
- Review Spark logs: `docker logs spark-master`
- Ensure input paths match Docker volume mounts

### Issue: Out of memory errors

**Solution**:
- Increase memory in `docker-compose.yml`:
  ```yaml
  SPARK_WORKER_MEMORY: 2g  # Increase from 1g
  ```
- Increase driver/executor memory in `main.py`:
  ```python
  .config('spark.driver.memory', '1g')
  .config('spark.executor.memory', '1g')
  ```

### Issue: Streaming query not writing to S3

**Solution**:
- Verify S3 bucket exists and is accessible
- Check checkpoint location permissions
- Review checkpoint logs for errors
- Ensure output path doesn't already exist (Spark won't overwrite)

### Issue: Glue Crawler not discovering schema

**Solution**:
- Verify crawler has IAM permissions to read from S3
- Check that data exists in the specified S3 path
- Ensure Parquet files are not corrupted
- Review crawler logs in CloudWatch Logs
- Verify database exists before running crawler

### Issue: Can't query data in Redshift/DBeaver

**Solution**:
- Verify Glue table exists in the correct database
- Check table schema matches your Spark output
- Ensure IAM roles have proper permissions (Redshift Spectrum role or Athena access)
- For DBeaver: Verify S3 staging directory exists and is accessible
- Check region settings match between Glue, S3, and query tool

### Viewing Logs

```bash
# View master logs
docker logs spark-master

# View worker logs
docker logs spark-worker-1

# Follow logs in real-time
docker logs -f spark-master
```

## 📊 Monitoring

### Spark UI

Access the Spark Web UI at:
- **URL**: `http://localhost:9090`
- **Features**:
  - Application status
  - Job execution timeline
  - Executor metrics
  - Streaming query progress
  - Stage details

### Checkpoint Monitoring

Monitor checkpoint progress in S3:
```bash
aws s3 ls s3://your-bucket/checkpoints/ --recursive
```

## 🔍 AWS Glue Setup & Data Cataloging

After data is written to S3 by Spark, AWS Glue Crawler is used to automatically discover the schema and create table metadata in the AWS Glue Data Catalog. This enables you to query the data using SQL tools like AWS Redshift Spectrum or DBeaver.

### Setting Up AWS Glue Crawler

#### 1. Prerequisites

- Ensure your AWS credentials have permissions for:
  - `glue:CreateDatabase`
  - `glue:CreateCrawler`
  - `glue:StartCrawler`
  - `glue:GetCrawler`
  - `glue:GetTable`
  - `s3:GetObject` on your data bucket
  - `s3:ListBucket` on your data bucket

#### 2. Create Glue Database

1. Navigate to **AWS Glue Console** → **Databases**
2. Click **Add database**
3. Enter database name (e.g., `job_bulletins_db`)
4. Add description (optional)
5. Click **Create**

#### 3. Create IAM Role for Crawler

Create an IAM role with the following trust relationship and policies:

**Trust Relationship:**
```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Principal": {
        "Service": "glue.amazonaws.com"
      },
      "Action": "sts:AssumeRole"
    }
  ]
}
```

**Attach Policies:**
- `AWSGlueServiceRole`
- Custom policy allowing S3 read access to your bucket

**Example S3 Policy:**
```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": [
        "s3:GetObject",
        "s3:PutObject"
      ],
      "Resource": "arn:aws:s3:::your-bucket-name/data/spark_unstructed/*"
    },
    {
      "Effect": "Allow",
      "Action": [
        "s3:ListBucket"
      ],
      "Resource": "arn:aws:s3:::your-bucket-name"
    }
  ]
}
```

#### 4. Create Glue Crawler

**Using AWS Console:**

1. Navigate to **AWS Glue Console** → **Crawlers**
2. Click **Add crawler**
3. **Name**: Enter `job-bulletins-crawler`
4. **Data source**: Choose **S3**
   - Include path: `s3://your-bucket-name/data/spark_unstructed/`
   - Exclude patterns (optional): Add `_SUCCESS`, `checkpoint` if needed
5. **IAM Role**: Select the role created in step 3
6. **Database**: Select the database created in step 2
7. **Prefix**: (Optional) Add prefix for table names, e.g., `job_bulletins_`
8. **Frequency**: Choose **On demand** (run manually) or schedule as needed
9. Click **Finish**

**Using AWS CLI:**

```bash
aws glue create-crawler \
  --name job-bulletins-crawler \
  --role arn:aws:iam::ACCOUNT_ID:role/GlueServiceRole \
  --database-name job_bulletins_db \
  --targets '{"S3Targets": [{"Path": "s3://your-bucket-name/data/spark_unstructed/"}]}'
```

#### 5. Run the Crawler

**Using AWS Console:**

1. Select your crawler in the **Crawlers** list
2. Click **Run crawler**
3. Monitor the run status (usually takes 1-5 minutes depending on data volume)

**Using AWS CLI:**

```bash
aws glue start-crawler --name job-bulletins-crawler
```

Check crawler status:
```bash
aws glue get-crawler --name job-bulletins-crawler --query 'Crawler.State'
```

#### 6. Verify Table Creation

1. Navigate to **AWS Glue Console** → **Tables**
2. Select your database
3. You should see a table (e.g., `spark_unstructed` or `job_bulletins_xxx`)
4. Click on the table to view schema, which should match your extracted fields:
   - `file_name` (string)
   - `position` (string)
   - `classcode` (string)
   - `salary_start` (double)
   - `salary_end` (double)
   - `start_date` (date)
   - `end_date` (date)
   - `req` (string)
   - `notes` (string)
   - `duties` (string)
   - `selection` (string)
   - `experience_length` (string)
   - `education_length` (string)
   - `application_location` (string)

### Automated Crawler Execution

You can set up the crawler to run automatically when new data arrives:

**Option 1: Scheduled Crawler**
- Set crawler schedule (e.g., hourly, daily)
- Configure in crawler settings → **Schedule**

**Option 2: Event-Driven (S3 Event)**
- Use AWS Lambda to trigger crawler when new files arrive in S3
- Example Lambda function:
  ```python
  import boto3
  glue = boto3.client('glue')
  
  def lambda_handler(event, context):
      glue.start_crawler(Name='job-bulletins-crawler')
      return {'statusCode': 200}
  ```

## 📊 Querying Data with Redshift or DBeaver

Once your data is cataloged in AWS Glue Data Catalog, you can query it using various SQL tools.

### Querying with AWS Redshift Spectrum

AWS Redshift Spectrum allows you to query data directly from S3 using the Glue Data Catalog without loading data into Redshift.

#### Setup Redshift Spectrum

1. **Create Redshift Cluster** (if you don't have one):
   - Use AWS Console or CLI to create a Redshift cluster
   - Note the cluster endpoint

2. **Create External Schema in Redshift**:
   ```sql
   CREATE EXTERNAL SCHEMA job_bulletins_schema
   FROM DATA CATALOG
   DATABASE 'job_bulletins_db'
   IAM_ROLE 'arn:aws:iam::ACCOUNT_ID:role/RedshiftSpectrumRole'
   CREATE EXTERNAL DATABASE IF NOT EXISTS;
   ```

3. **Grant Permissions**:
   ```sql
   GRANT ALL ON SCHEMA job_bulletins_schema TO PUBLIC;
   ```

4. **Query the Data**:
   ```sql
   -- Count total records
   SELECT COUNT(*) 
   FROM job_bulletins_schema.spark_unstructed;
   
   -- Find jobs with salary range
   SELECT file_name, position, salary_start, salary_end
   FROM job_bulletins_schema.spark_unstructed
   WHERE salary_start IS NOT NULL
   ORDER BY salary_start DESC
   LIMIT 10;
   
   -- Analyze by application location
   SELECT application_location, COUNT(*) as job_count
   FROM job_bulletins_schema.spark_unstructed
   GROUP BY application_location;
   
   -- Find jobs by experience requirement
   SELECT position, experience_length, salary_start, salary_end
   FROM job_bulletins_schema.spark_unstructed
   WHERE experience_length IS NOT NULL
   ORDER BY salary_start DESC;
   ```

### Querying with DBeaver

DBeaver can connect to AWS Glue Data Catalog using AWS Athena as the query engine.

#### Setup DBeaver Connection

1. **Install DBeaver**: Download from [dbeaver.io](https://dbeaver.io/)

2. **Create New Connection**:
   - Click **New Database Connection**
   - Select **AWS Athena**
   - Click **Next**

3. **Configure Connection**:
   - **Athena S3 Staging Directory**: `s3://your-bucket-name/athena-results/`
     - Create this directory in S3 if it doesn't exist
   - **Region**: Your AWS region (e.g., `us-east-1`)
   - **Database**: `job_bulletins_db` (your Glue database name)
   - **Access Key ID**: Your AWS Access Key
   - **Secret Access Key**: Your AWS Secret Key
   - **Driver Properties** (optional):
     - `WorkGroup`: `primary` (default)

4. **Test Connection** and click **Finish**

5. **Query the Data**:
   ```sql
   -- View all tables in the database
   SHOW TABLES;
   
   -- Query the job bulletins table
   SELECT * 
   FROM spark_unstructed 
   LIMIT 100;
   
   -- Complex queries
   SELECT 
       position,
       classcode,
       salary_start,
       salary_end,
       start_date,
       end_date
   FROM spark_unstructed
   WHERE salary_start > 50000
   ORDER BY salary_start DESC;
   
   -- Aggregation queries
   SELECT 
       EXTRACT(YEAR FROM start_date) as year,
       COUNT(*) as job_count,
       AVG(salary_start) as avg_starting_salary
   FROM spark_unstructed
   WHERE start_date IS NOT NULL
   GROUP BY EXTRACT(YEAR FROM start_date)
   ORDER BY year;
   ```

#### DBeaver Connection Tips

- **Workgroup**: Use a workgroup with cost controls for large queries
- **Query Results Location**: Ensure the S3 staging directory exists and is accessible
- **Timeouts**: Increase query timeout for large datasets (Settings → Connections → Athena → Query timeout)
- **Partitioning**: If your data is partitioned, Glue Crawler will detect partitions automatically

### Query Optimization Tips

1. **Partitioning**: Consider partitioning your S3 data by date or other columns for faster queries:
   ```python
   # In Spark, write partitioned data
   union_dataframe.writeStream
     .partitionBy("start_date")  # Partition by date
     .format('parquet')
     ...
   ```

2. **Column Pruning**: Only select columns you need to reduce data scanned

3. **Predicate Pushdown**: Use WHERE clauses to filter data before scanning

4. **Use Parquet**: The project already uses Parquet format, which is optimized for columnar queries

5. **Statistics**: Update table statistics in Glue for better query planning:
   ```bash
   aws glue update-table \
     --database-name job_bulletins_db \
     --table-input file://table-definition.json
   ```

## 🔐 Security Considerations

1. **Credentials Management**:
   - Never commit AWS credentials to version control
   - Use environment variables or AWS IAM roles for production
   - Consider using AWS Secrets Manager

2. **Network Security**:
   - Enable Spark security in production
   - Use VPN or VPC for AWS connectivity
   - Restrict S3 bucket access with IAM policies

3. **Data Privacy**:
   - Ensure compliance with data protection regulations
   - Encrypt data at rest in S3
   - Use SSL/TLS for data in transit

4. **Glue Catalog Security**:
   - Use Lake Formation to manage fine-grained access control
   - Apply IAM policies to restrict access to Glue databases and tables
   - Enable AWS CloudTrail for auditing Glue operations

## 🤝 Contributing

Contributions are welcome! Please follow these steps:

1. Fork the repository
2. Create a feature branch (`git checkout -b feature/amazing-feature`)
3. Commit your changes (`git commit -m 'Add some amazing feature'`)
4. Push to the branch (`git push origin feature/amazing-feature`)
5. Open a Pull Request

### Development Guidelines

- Follow PEP 8 Python style guide
- Add comments for complex logic
- Update documentation for new features
- Test changes locally before submitting

## 📝 License

This project is licensed under the MIT License - see the LICENSE file for details.

## 👤 Author

Created by [Your Name]

## 🙏 Acknowledgments

- Apache Spark community
- Bitnami for Spark Docker images
- AWS for cloud infrastructure services

---

**Note**: This project is designed for processing job bulletin data. For production use, ensure proper security measures, error handling, and monitoring are in place.

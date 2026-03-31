ES|QL has always been powerful for querying indexed data. But until now, "indexed" was the key word: your data had to be inside Elasticsearch before you could query it. ES|QL datasources remove that requirement. You can now point ES|QL at files in S3, GCS, or Azure Blob Storage, query CSV or Parquet files over HTTP, and even reach remote services through Arrow Flight. No index, no ingestion pipeline, no mapping. In this article, you will learn how datasources work, see practical examples across storage backends and file formats, and understand when to query externally vs. when to ingest.

## Prerequisites

- Elasticsearch cluster \[version TBD\] with the datasources feature enabled  
- Cloud storage credentials configured in [Elasticsearch secure settings](https://www.elastic.co/guide/en/elasticsearch/reference/current/secure-settings.html) (S3 access keys, GCS service account, or Azure credentials)  
- Data files in a supported format (Parquet, CSV, NDJSON, or ORC) stored in your cloud storage  
- Kibana or API access to run ES|QL queries  
- Basic familiarity with [ES|QL syntax](https://www.elastic.co/guide/en/elasticsearch/reference/current/esql.html) (`FROM`, `WHERE`, `STATS`, `EVAL`)

## The ingest-first world (and its limits)

If you have used Elasticsearch, you know the pattern: collect data, define mappings, run an ingestion pipeline, index it, then query. This model works well when you query the same data frequently, need real-time search, or run alerts and detection rules against it.

But not all data fits that model. Consider these scenarios:

- **Archived logs in S3**: Terabytes of historical logs sitting in object storage. Ingesting them just to run one investigation is expensive and slow.  
- **Reference data in CSV files**: A spreadsheet of product metadata or employee records that changes weekly. Setting up a pipeline for it feels heavy.  
- **VPC flow logs**: High-volume, rarely-queried network data. Storing it in Elasticsearch for the few times you need it is hard to justify.  
- **Data lake exploration**: You have data in Parquet files and want to evaluate whether it is worth ingesting before committing to a pipeline.

In all these cases, the ingest-first model adds friction. You pay for storage, pipeline maintenance, and index management for data you might query once.

## What are ES|QL datasources?

Datasources let ES|QL reach outside Elasticsearch and query data where it already lives. The syntax is straightforward: use the `EXTERNAL` command with a URI, then pipe the results through the same ES|QL operators you already know.

```
EXTERNAL "s3://my-bucket/logs/data.parquet"
| WHERE status_code >= 400
| STATS error_count = COUNT(*) BY service_name
| SORT error_count DESC
| LIMIT 20
```

That query reads a Parquet file directly from S3, filters for errors, aggregates by service, and returns the top 20\. No index creation, no mapping definition, no ingestion pipeline.

The `EXTERNAL` command supports three categories of sources:

| Category | Backends | When to use |
| :---- | :---- | :---- |
| **Cloud storage** | S3, GCS, Azure Blob, HTTP/HTTPS | Files in object storage or accessible via URL |
| **Local filesystem** | Local paths | Development, testing, or on-prem file shares |
| **Remote services** | Arrow Flight (gRPC) | Querying Spark, Dremio, or Flight-compatible endpoints |

And multiple file formats:

| Format | Compression | Best for |
| :---- | :---- | :---- |
| **Parquet** | Native | Analytics, columnar data (best performance) |
| **ORC** | Native | Hadoop ecosystem data |
| **CSV** | gzip, zstd, bzip2 | Spreadsheets, exports, simple tabular data |
| **NDJSON** | gzip, zstd, bzip2 | Log files, event streams |

The same ES|QL compute engine that runs your indexed queries handles external datasource queries. This means you get the same operators (`WHERE`, `EVAL`, `STATS`, `GROK`, `DISSECT`), the same functions, and the same pipeline model.

## Querying files in cloud storage

Let's walk through practical examples for each backend and format.

### S3 with Parquet

Parquet is a columnar format, which means Elasticsearch only reads the columns your query uses. Combined with filter pushdown, this keeps data transfer to a minimum:

```
EXTERNAL "s3://company-data/server-logs/2026-03/*.parquet"
| WHERE status_code >= 400 AND service != "healthcheck"
| STATS
    error_count = COUNT(*) BY service, status_code
| SORT error_count DESC
| LIMIT 25
```

Notice the glob pattern (`2026-03/*.parquet`). Datasources support wildcards, so you can query across multiple files in a single statement. Elasticsearch distributes the work across data nodes, with each node processing a subset of the matching files.

If you are choosing a format for new data, Parquet is the best option. Its columnar layout and built-in statistics allow the query engine to skip irrelevant row groups entirely.

### GCS with compressed NDJSON

NDJSON (newline-delimited JSON) is common for log exports and event streams. Datasources handle compressed variants transparently:

```
EXTERNAL "gs://my-bucket/events/user-activity.ndjson.bz2"
| WHERE still_employed == true AND salary > 55000
| EVAL salary_band = CASE(
    salary < 60000, "standard",
    salary < 70000, "senior",
    "principal"
  )
| STATS count = COUNT(*), avg_salary = AVG(salary) BY salary_band
| SORT salary_band
```

The `.bz2` extension tells the engine to decompress on the fly. Supported compression formats include gzip, zstd, and bzip2. This is useful when your data is already stored compressed to save on storage costs.

### A note on CSV schema

Unlike Parquet and ORC (which carry their schema internally), CSV files need typed headers for ES|QL to know how to interpret each column. The first non-comment line must use `name:type` format:

```
id:long,name:keyword,score:double,active:boolean
1,Alice,95.5,true
2,Bob,87.3,false
```

Supported types include: `integer` (or `int`), `long`, `double`, `keyword` (or `string`), `text`, `boolean`, `datetime` (or `date`). Lines starting with `//` are treated as comments and skipped.

This means you cannot point `EXTERNAL` at a regular CSV from the internet, as those have plain column names without type annotations. Your CSVs need to follow this format.

### HTTP/HTTPS

You can query files accessible over HTTP without downloading them first. This works for any URL that returns a supported file format with the correct schema:

```
EXTERNAL "https://raw.githubusercontent.com/elastic/elasticsearch/main/x-pack/plugin/esql-datasource-csv/qa/src/javaRestTest/resources/iceberg-fixtures/standalone/employees.csv"
| WHERE salary > 50000 AND still_hired == true
| STATS avg_salary = AVG(salary), count = COUNT(*) BY gender
| SORT avg_salary DESC
```

This is handy for querying datasets accessible via URL, internal APIs that serve CSV exports, or files behind authenticated endpoints (with credentials configured in secure settings).

### Multi-file queries with glob patterns

When your data is partitioned across multiple files (a common pattern in data lakes), glob patterns let you query them all at once:

```
EXTERNAL "s3://data-lake/warehouse/events-*.parquet"
| WHERE event_type == "purchase" AND timestamp > "2026-01-01"
| STATS daily_revenue = SUM(amount) BY DATE_TRUNC(1 day, timestamp)
| SORT daily_revenue DESC
```

Elasticsearch distributes file processing across available data nodes using adaptive split distribution. If you have 100 Parquet files and 10 data nodes, each node processes roughly 10 files in parallel.

## Querying remote services with Arrow Flight

[Arrow Flight](https://arrow.apache.org/docs/format/Flight.html) is a gRPC-based protocol designed for high-performance data transfer. Several analytics platforms support it, including Apache Spark, Dremio, and custom services built on Apache Arrow.

Datasources can connect to any Flight-compatible endpoint:

```
EXTERNAL "flight://spark.example.com:47470/employee_data"
| KEEP emp_no, first_name, last_name, department, salary
| WHERE department == "engineering"
| SORT salary DESC
| LIMIT 10
```

This query hits a Spark cluster, retrieves employee data, and applies ES|QL filtering and sorting on the Elasticsearch side. The Arrow columnar format makes the transfer efficient because both sides speak the same data representation.

When does Arrow Flight make sense over direct file access?

- When your data lives in a database or compute engine, not as files  
- When you need the remote system to do heavy pre-processing before sending results  
- When you want to query live data from services like Spark, Dremio, or a custom analytics backend

## Joining indexed data with external sources

This is where datasources get really interesting. You can combine data already indexed in Elasticsearch with external datasets in a single query. Imagine you have application logs indexed in Elasticsearch but your service metadata (team ownership, SLA tier, escalation contacts) lives as a Parquet file in S3 that another team maintains.

Without datasources, you would need to ingest that metadata file, keep it in sync, and manage yet another pipeline. With datasources, you query it directly:

```
FROM application-logs
| WHERE status_code >= 500 AND @timestamp > NOW() - 24 hours
| LOOKUP JOIN (
    EXTERNAL "s3://company-data/service-metadata.parquet"
  ) ON service_id
| STATS
    error_count = COUNT(*),
    latest_error = MAX(@timestamp)
  BY service_name, team, sla_tier
| WHERE sla_tier == "critical"
| SORT error_count DESC
```

This query pulls the last 24 hours of server errors from your Elasticsearch index, joins them with the service metadata file in S3 to get team ownership and SLA information, and then filters for critical services. The metadata file stays where it is, managed by whoever owns it, and your query always reads the latest version.

A few scenarios where this pattern shines:

- **Enriching security alerts with threat intelligence feeds** stored as CSV files that update daily  
- **Correlating application metrics with cost data** exported from your cloud provider  
- **Adding business context to operational data**, like mapping server IDs to customer accounts using a reference file maintained by the finance team

The key insight is that not all data needs to live in the same system. Datasources let each dataset stay where it belongs while ES|QL handles the query logic across both.

## How it works under the hood

Understanding the execution model helps you write better queries.

When you run an `EXTERNAL` query, this is what happens:

1. **Query planning**: The ES|QL engine parses your query and identifies the datasource URI, required columns, and filter predicates.  
     
2. **Pushdown optimization**: Before reading any data, the engine pushes down column projections and filter predicates to the datasource layer. For Parquet files, this means only the columns referenced in your query are read. For formats that support it, row groups that cannot match your filters are skipped entirely.  
     
3. **Distributed execution**: The query fans out across Elasticsearch data nodes. Each node reads a portion of the external data in parallel. For multi-file queries, files are distributed across nodes using adaptive split distribution.  
     
4. **Streaming and aggregation**: Data streams through the ES|QL pipeline operators (`WHERE`, `EVAL`, `STATS`, etc.) on each node. Partial results are merged and returned.

This architecture means that:

- **More data nodes \= faster queries**, since file processing is parallelized  
- **Parquet outperforms CSV/NDJSON** because columnar layout enables pushdown  
- **Selective queries are fast** even on large datasets, since pushdown eliminates irrelevant data early  
- **Compression helps with transfer** but adds CPU cost for decompression

A query like this:

```
EXTERNAL "s3://logs/2026/*.parquet"
| WHERE severity == "ERROR"
| KEEP timestamp, service, message
| STATS error_count = COUNT(*) BY service
```

Only reads the `severity`, `timestamp`, `service`, and `message` columns from each Parquet file, skips row groups where `severity` cannot be "ERROR", and distributes the work across all available data nodes.

## When to ingest vs. when to query externally

Not every dataset should be queried externally, and not every dataset needs to be ingested. Here is a decision framework:

| Criteria | Ingest into Elasticsearch | Query with datasources |
| :---- | :---- | :---- |
| **Query frequency** | Frequent (dashboards, alerts) | Occasional (investigations, ad-hoc) |
| **Latency requirements** | Sub-second search | Seconds to minutes acceptable |
| **Data freshness** | Real-time or near-real-time | Batch files, archives |
| **Full-text search needed** | Yes (inverted index required) | No (structured/columnar data) |
| **Vector search needed** | Yes | No |
| **Data size vs. query rate** | Query often relative to size | Large dataset, rare queries |
| **Data lifecycle** | Active, frequently updated | Archived, reference, or exploratory |

A practical pattern that combines both: **explore, then ingest**. Use datasources to query a new dataset, evaluate its value, and decide whether it deserves a pipeline. If it does, set up ingestion. If not, keep querying it externally when needed.

For example, a security team investigating an incident might:

1. Query archived VPC flow logs from S3 to identify suspicious patterns  
2. Discover that certain IP ranges need ongoing monitoring  
3. Set up ingestion for just those IP ranges into Elasticsearch for real-time alerting

This way, datasources serve as a discovery tool that helps you make informed decisions about what to ingest.

## What's next

ES|QL datasources represent a fundamental shift in how Elasticsearch relates to data. Instead of requiring all data to flow through ingestion pipelines, Elasticsearch can now reach out and query data wherever it lives.

This opens the door to scenarios that were previously impractical:

- Joining Elasticsearch index data with reference datasets in cloud storage  
- Running analytics across data lakes without duplicating data  
- Using Elasticsearch's compute engine on data managed by other systems

As the feature evolves, expect broader connector support, deeper pushdown optimizations, and tighter integration with catalog systems like Apache Iceberg.

## Conclusion

What we covered:

- **The problem**: the ingest-first model adds friction for archived, reference, and rarely-queried data  
- **The solution**: `EXTERNAL` queries let ES|QL reach S3, GCS, Azure Blob, HTTP endpoints, and Arrow Flight services directly  
- **Joining worlds**: combine indexed Elasticsearch data with external datasets in a single query  
- **Formats**: Parquet (best performance), ORC, CSV, and NDJSON with compression support  
- **Architecture**: distributed execution with column and filter pushdown across data nodes  
- **Decision framework**: ingest for frequent queries and real-time needs; query externally for ad-hoc analysis, archives, and exploration

## Next steps

- [ES|QL reference documentation](https://www.elastic.co/guide/en/elasticsearch/reference/current/esql.html)  
- [ES|QL LOOKUP JOIN](https://www.elastic.co/search-labs/blog/elasticsearch-esql-lookup-join) for enriching queries with reference data  
- [Elasticsearch data ingestion tools](https://www.elastic.co/search-labs/blog/elasticsearch-data-ingestion-tools) for when you decide to ingest
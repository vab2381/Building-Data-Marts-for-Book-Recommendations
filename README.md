# Book Recommendation Data Marts

[Русская версия](README_RU.md) · [Russian notebook](notebooks/book_recommendation_data_marts_RU.ipynb) · [English notebook](notebooks/book_recommendation_data_marts_EN.ipynb)

## Business objective

The project builds data marts from interaction history and catalog metadata for book recommendations and product analysis. It defines the level of detail required by each output, including user, work, and genre. The Spark physical plan for the user mart is examined separately.

## Mart specification

Five marts share a filtered interaction log. Each has a defined key and aggregation grain. The Spark physical plan is analyzed separately from the business measures.

## Data and evaluation design

The sources are content interactions and catalog metadata. The analyzed slice covers **Moscow from September 1 to December 11, 2024**. Audiobooks account for 112,228 events. The reported counts reflect geographic and date filters, so they describe this selected slice of the service.

## Pipeline design

1. **Profile the sources.** Check types, missing fields, keys, time coverage, and catalog membership. Filter events by period and geography before combining them with content attributes.
2. **Aggregate at five grains.** Build user profiles, user–content and user–genre statistics, work popularity, and daily activity. The grain determines the result key and how each table can be joined safely.
3. **Read the physical plan.** The extended Spark plan for user_mart shows shuffles around grouping, distinct counts, and sort-merge joins on the user key. These are candidates for investigating reuse and data movement as input grows.
4. **Write the marts.** Output tables are stored in Parquet. Source logs and access settings are excluded.

## Deliverable

The filtered join produces **125,476 events**, **16,388 users**, and **14,364 works**. Five marts represent different levels of detail.

| Mart | Grain |
| --- | --- |
| user_content_mart | User and work |
| user_genre_mart | User and genre |
| user_mart | User |
| content_mart | Work |
| daily_user_mart | User and day |

The outputs provide common aggregates that can be reused across subsequent analyses.

The notebooks include saved aggregate results from the original runs. Source records and private environment details are omitted.

## Interpretation

These marts provide structured features and activity measures. Recommendation effectiveness is a separate modeling question, and Spark performance claims need load measurements. Applying the design service-wide would require checking geography, platform and content mix, and historical volumes.

**Tools.** PySpark, Spark SQL, Parquet, pandas, and S3.

## Running on Spark

Submit `main.py` with `spark-submit`. Supply `--start-date`, `--end-date`, the geographic scope `--geo-id`, the required fields `--columns`, and the `--audition-path`, `--content-path`, and `--output-path` locations. For YARN, pass `--master yarn` to `spark-submit`. Configure Spark and Hadoop to access the Parquet data over `s3a://`. To inspect distributions without writing marts, use `eda/main.py --eda-only`.

## Project materials

- [Analysis notebook](notebooks/book_recommendation_data_marts_EN.ipynb)
- [Spark mart builder](main.py). Command-line arguments specify the date range, geographic scope, fields, and input and output paths.
- [Spark exploration script](eda/main.py) supports `--eda-only`. Reading and writing `s3a://` paths requires object storage access from the cluster.

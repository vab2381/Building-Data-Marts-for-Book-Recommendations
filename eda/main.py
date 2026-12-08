"""ETL-пайплайн проекта «Книжные рекомендации».

Пример запуска:

spark-submit --master yarn main.py \
  --start-date 2024-09-01 \
  --end-date 2024-12-11 \
  --geo-id "Москва, Россия" \
  --columns usage_platform_ru main_content_type genre \
  --audition-path s3a://s3-ds-source/audition.parquet \
  --content-path s3a://s3-ds-source/content.parquet \
  --output-path s3a://<bucket>/results/S24_project_data

Для доступа к S3 используется встроенная аутентификация учебной
инфраструктуры. Ключи и другие секреты в файле не хранятся.
"""

from __future__ import annotations

import argparse
import logging
from datetime import date

from pyspark import StorageLevel
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
)
LOGGER = logging.getLogger(__name__)


MART_NAMES = (
    "user_content_mart",
    "user_genre_mart",
    "user_mart",
    "content_mart",
    "daily_user_mart",
)

SUPPORTED_DISTRIBUTION_COLUMNS = {
    "usage_platform_ru",
    "genre",
    "main_content_type",
    "day_of_week",
    "usage_geo_id",
}


def parse_args() -> argparse.Namespace:
    """Получить и проверить параметры запуска."""
    parser = argparse.ArgumentParser(
        description="Формирование пяти аналитических витрин Яндекс Книг."
    )
    parser.add_argument(
        "--start-date", "--start_date", dest="start_date", required=True,
        help="Начальная дата YYYY-MM-DD",
    )
    parser.add_argument(
        "--end-date", "--end_date", dest="end_date", required=True,
        help="Конечная дата YYYY-MM-DD",
    )
    parser.add_argument(
        "--geo-id", "--geo_id", dest="geo_id", required=True,
        help="Геолокация пользователя",
    )
    parser.add_argument(
        "--columns",
        nargs="+",
        required=True,
        help=(
            "Колонки для расчёта распределений. Поддерживаются: "
            + ", ".join(sorted(SUPPORTED_DISTRIBUTION_COLUMNS))
        ),
    )
    parser.add_argument(
        "--audition-path", "--audition_path", dest="audition_path",
        required=True, help="Путь к audition.parquet",
    )
    parser.add_argument(
        "--content-path", "--content_path", dest="content_path",
        required=True, help="Путь к content.parquet",
    )
    parser.add_argument(
        "--output-path", "--output_path", dest="output_path",
        required=False,
        help="Каталог results/S24_project_data для сохранения витрин",
    )
    parser.add_argument(
        "--eda-only",
        action="store_true",
        help="Только вывести распределения, не строить и не сохранять витрины",
    )
    args = parser.parse_args()

    try:
        start_date = date.fromisoformat(args.start_date)
        end_date = date.fromisoformat(args.end_date)
    except ValueError as exc:
        parser.error(f"Даты должны иметь формат YYYY-MM-DD: {exc}")

    if start_date > end_date:
        parser.error("start-date не может быть позднее end-date")

    unsupported = set(args.columns) - SUPPORTED_DISTRIBUTION_COLUMNS
    if unsupported:
        parser.error(
            "Неподдерживаемые значения columns: " + ", ".join(sorted(unsupported))
        )

    if not args.eda_only and not args.output_path:
        parser.error("Для полного ETL необходимо указать --output-path")

    return args


def create_spark_session() -> SparkSession:
    """Создать Spark-сессию с ограниченными ресурсами и настройками S3."""
    return (
        SparkSession.builder
        .appName("S24_Book_Recommendations")

        # Ресурсы executor
        .config("spark.executor.memory", "2g")
        .config("spark.executor.cores", "2")
        .config("spark.executor.instances", "1")
        .config("spark.dynamicAllocation.enabled", "false")

        # Ресурсы driver
        .config("spark.driver.cores", "4")
        .config("spark.driver.memory", "8g")

        # Spark SQL
        .config("spark.sql.shuffle.partitions", "32")
        # Автоматический broadcast отключён для стабильной работы
        # на ограниченной учебной инфраструктуре. Небольшой
        # справочник content передаётся явно через F.broadcast().
        .config("spark.sql.autoBroadcastJoinThreshold", "-1")

        # Сеть и стабильность
        .config("spark.network.timeout", "300s")

        # S3: аутентификация предоставляется инфраструктурой
        .config("spark.hadoop.fs.s3a.endpoint", "https://storage.yandexcloud.net")
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .getOrCreate()
    )


def prepare_data(
    audition_df: DataFrame,
    content_df: DataFrame,
    start_date: str,
    end_date: str,
    geo_id: str,
) -> DataFrame:
    """Очистить, отфильтровать и объединить исходные таблицы."""
    audition_clean_df = (
        audition_df
        .filter(F.col("hours").isNotNull() & (F.col("hours") <= 24))
        .withColumn(
            "msk_business_dt",
            F.to_timestamp("msk_business_dt_str", "yyyy-MM-dd"),
        )
        .withColumn("session_date", F.to_date("msk_business_dt"))
        .filter(
            F.col("session_date").between(start_date, end_date)
            & (F.col("usage_geo_id") == geo_id)
        )
        .select(
            "audition_id",
            "puid",
            "main_content_id",
            "usage_platform_ru",
            "usage_geo_id",
            "adult_content_flg",
            "kids_content_flg",
            "hours",
            "msk_business_dt",
            "session_date",
        )
    )

    content_clean_df = (
        content_df
        .filter(
            F.col("main_content_duration_hours").isNotNull()
            & (F.col("main_content_duration_hours") > 0)
        )
        .select(
            "main_content_id",
            "main_content_type",
            "main_content_duration_hours",
            "published_topic_title_list",
        )
    )

    return (
        audition_clean_df
        .join(F.broadcast(content_clean_df), on="main_content_id", how="inner")
        .withColumn(
            "published_topic_title_list",
            F.split(
                F.regexp_replace("published_topic_title_list", "'", ""),
                r",\s*",
            ),
        )
        .select(
            "audition_id",
            "puid",
            "main_content_id",
            "usage_platform_ru",
            "usage_geo_id",
            "adult_content_flg",
            "kids_content_flg",
            "hours",
            "msk_business_dt",
            "session_date",
            "main_content_type",
            "main_content_duration_hours",
            "published_topic_title_list",
        )
        .persist(StorageLevel.MEMORY_AND_DISK)
    )


def show_distributions(filtered_df: DataFrame, columns: list[str]) -> None:
    """Вывести распределения уникальных пользователей по признакам."""
    for column_name in columns:
        distribution_df = filtered_df

        if column_name == "genre":
            distribution_df = distribution_df.withColumn(
                "genre", F.explode("published_topic_title_list")
            )
        elif column_name == "day_of_week":
            distribution_df = distribution_df.withColumn(
                "day_of_week", F.date_format("session_date", "EEEE")
            )

        LOGGER.info(
            "Распределение уникальных пользователей по %s",
            column_name,
        )
        (
            distribution_df
            .groupBy(column_name)
            .agg(
                F.countDistinct("puid").alias("users_count"),
            )
            .orderBy(F.desc("users_count"))
            .show(20, truncate=False)
        )


def build_marts(filtered_df: DataFrame) -> tuple[dict[str, DataFrame], list[DataFrame]]:
    """Построить пять витрин и вернуть кешируемые промежуточные DataFrame."""
    user_content_features = (
        filtered_df
        .groupBy("puid", "main_content_id")
        .agg(
            F.sum("hours").alias("total_hours"),
            F.count("*").alias("sessions_count"),
            F.max("msk_business_dt").alias("last_listening_date"),
            (
                F.datediff(
                    F.max("session_date"),
                    F.min("session_date"),
                )
                + F.lit(1)
            ).alias("days_spent"),
            F.avg("hours").alias("avg_session_hours"),
            F.max("main_content_duration_hours").alias(
                "main_content_duration_hours"
            ),
            F.max(F.col("adult_content_flg").cast("int")).alias(
                "adult_content_flg"
            ),
            F.max(F.col("kids_content_flg").cast("int")).alias(
                "kids_content_flg"
            ),
            F.first("main_content_type", ignorenulls=True).alias(
                "main_content_type"
            ),
            F.first("published_topic_title_list", ignorenulls=True).alias(
                "published_topic_title_list"
            ),
        )
        .withColumn(
            "finished_percent",
            F.col("total_hours") / F.col("main_content_duration_hours"),
        )
        .withColumn(
            "is_completed",
            F.when(F.col("finished_percent") >= 1, 1).otherwise(0),
        )
        .persist(StorageLevel.MEMORY_AND_DISK)
    )

    user_content_mart = user_content_features.select(
        "puid",
        "main_content_id",
        "total_hours",
        "sessions_count",
        "finished_percent",
        "is_completed",
        "last_listening_date",
        "days_spent",
        "avg_session_hours",
    )

    genre_rank_window = Window.partitionBy("puid").orderBy(
        F.desc("total_hours")
    )

    user_genre_mart = (
        user_content_features
        .withColumn("genre", F.explode("published_topic_title_list"))
        .groupBy("puid", "genre")
        .agg(
            F.sum("total_hours").alias("total_hours"),
            F.sum("sessions_count").alias("sessions_count"),
            F.sum("is_completed").alias("completed_count"),
            F.sum("adult_content_flg").alias("adult_count"),
            F.sum("kids_content_flg").alias("kids_count"),
        )
        .withColumn("genre_rank", F.dense_rank().over(genre_rank_window))
        .select(
            "puid",
            "genre",
            "total_hours",
            "sessions_count",
            "completed_count",
            "genre_rank",
            "adult_count",
            "kids_count",
        )
        .persist(StorageLevel.MEMORY_AND_DISK)
    )

    user_base = filtered_df.groupBy("puid").agg(
        F.sum("hours").alias("total_hours"),
        F.countDistinct("session_date").alias("active_days"),
        F.countDistinct("main_content_id").alias("unique_content_count"),
        F.max("msk_business_dt").alias("last_date"),
        F.countDistinct(
            F.when(F.col("adult_content_flg"), F.col("main_content_id"))
        ).alias("adult_content_count"),
        F.countDistinct(
            F.when(F.col("kids_content_flg"), F.col("main_content_id"))
        ).alias("kids_content_count"),
    )

    user_completion = user_content_features.groupBy("puid").agg(
        F.avg(F.col("is_completed").cast("double")).alias(
            "completion_rate"
        )
    )

    user_genre_features = (
        user_genre_mart
        .groupBy("puid")
        .agg(
            F.count("*").alias("unique_genres_count"),
            F.max_by(
                F.col("genre"),
                F.struct(
                    F.col("total_hours"),
                    F.col("genre"),
                ),
            ).alias("favorite_genre"),
        )
    )

    favorite_content_type = (
        user_content_features
        .groupBy("puid", "main_content_type")
        .agg(F.sum("total_hours").alias("content_type_hours"))
        .groupBy("puid")
        .agg(
            F.max_by(
                F.col("main_content_type"),
                F.struct(
                    F.col("content_type_hours"),
                    F.col("main_content_type"),
                ),
            ).alias("favorite_content_type")
        )
    )

    favorite_platform = (
        filtered_df
        .groupBy("puid", "usage_platform_ru")
        .agg(F.sum("hours").alias("platform_hours"))
        .groupBy("puid")
        .agg(
            F.max_by(
                F.col("usage_platform_ru"),
                F.struct(
                    F.col("platform_hours"),
                    F.col("usage_platform_ru"),
                ),
            ).alias("favourite_platform")
        )
    )

    user_mart = (
        user_base
        .join(user_completion, on="puid", how="left")
        .join(user_genre_features, on="puid", how="left")
        .join(favorite_content_type, on="puid", how="left")
        .join(favorite_platform, on="puid", how="left")
        .select(
            "puid",
            "total_hours",
            "active_days",
            "unique_content_count",
            "unique_genres_count",
            "completion_rate",
            "favorite_genre",
            "favorite_content_type",
            "favourite_platform",
            "last_date",
            "adult_content_count",
            "kids_content_count",
        )
    )

    content_base = user_content_features.groupBy("main_content_id").agg(
        F.countDistinct("puid").alias("unique_users"),
        F.sum("total_hours").alias("total_hours"),
        (F.avg("finished_percent") * 100).alias("avg_finished_percent"),
    )
    content_platforms = filtered_df.groupBy("main_content_id").agg(
        F.countDistinct("usage_platform_ru").alias("platforms_count")
    )
    total_users_df = filtered_df.agg(
        F.countDistinct("puid").alias("total_users")
    )
    content_mart = (
        content_base
        .join(content_platforms, on="main_content_id", how="left")
        .crossJoin(F.broadcast(total_users_df))
        .withColumn(
            "popularity", F.col("unique_users") / F.col("total_users")
        )
        .select(
            "main_content_id",
            "unique_users",
            "total_hours",
            "avg_finished_percent",
            "platforms_count",
            "popularity",
        )
    )

    daily_user_mart = (
        filtered_df
        .withColumn("day_of_week", F.date_format("session_date", "EEEE"))
        .groupBy("puid", "session_date", "day_of_week")
        .agg(
            F.countDistinct("main_content_id").alias("content_count"),
            F.sum("hours").alias("hours_spent"),
            F.count("*").alias("sessions_count"),
        )
        .select(
            "puid",
            "session_date",
            "day_of_week",
            "content_count",
            "hours_spent",
            "sessions_count",
        )
    )

    marts = {
        "user_content_mart": user_content_mart,
        "user_genre_mart": user_genre_mart,
        "user_mart": user_mart,
        "content_mart": content_mart,
        "daily_user_mart": daily_user_mart,
    }
    cached_dfs = [user_content_features, user_genre_mart]
    return marts, cached_dfs


def save_marts(marts: dict[str, DataFrame], output_path: str) -> None:
    """Последовательно сохранить каждую витрину в отдельный каталог Parquet."""
    base_path = output_path.rstrip("/")

    for mart_name in MART_NAMES:
        mart_path = f"{base_path}/{mart_name}.parquet"
        LOGGER.info("Сохранение %s: %s", mart_name, mart_path)
        marts[mart_name].write.mode("overwrite").parquet(mart_path)
        LOGGER.info("%s сохранена", mart_name)


def main() -> None:
    args = parse_args()
    spark: SparkSession | None = None
    filtered_df: DataFrame | None = None
    cached_dfs: list[DataFrame] = []

    try:
        spark = create_spark_session()
        spark.sparkContext.setLogLevel("WARN")
        LOGGER.info(
            "Spark Application ID: %s",
            spark.sparkContext.applicationId,
        )

        audition_df = spark.read.parquet(args.audition_path)
        content_df = spark.read.parquet(args.content_path)

        filtered_df = prepare_data(
            audition_df=audition_df,
            content_df=content_df,
            start_date=args.start_date,
            end_date=args.end_date,
            geo_id=args.geo_id,
        )

        filtered_rows = filtered_df.count()
        LOGGER.info(
            "Строк после очистки, фильтрации и объединения: %s",
            filtered_rows,
        )

        show_distributions(filtered_df, args.columns)
        if args.eda_only:
            LOGGER.info("EDA завершён; построение и сохранение витрин пропущено")
            return

        marts, cached_dfs = build_marts(filtered_df)

        LOGGER.info("Полный план выполнения user_mart")
        marts["user_mart"].explain(mode="extended")

        save_marts(marts, args.output_path)
        LOGGER.info("Все витрины успешно сохранены")
    finally:
        for cached_df in reversed(cached_dfs):
            cached_df.unpersist(blocking=False)
        if filtered_df is not None:
            filtered_df.unpersist(blocking=False)
        if spark is not None:
            spark.stop()


if __name__ == "__main__":
    main()

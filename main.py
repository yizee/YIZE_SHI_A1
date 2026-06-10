import os
from pyspark.sql import SparkSession, Window
from pyspark.sql.functions import (
    col, current_timestamp, lit, to_date, regexp_replace, regexp_extract,
    when, row_number, max as spark_max, first, year, month
)


DATA_DIR = "data"
DATAMART_DIR = "datamart"

RAW_FILES = {
    "feature_clickstream": "feature_clickstream.csv",
    "features_attributes": "features_attributes.csv",
    "features_financials": "features_financials.csv",
    "lms_loan_daily": "lms_loan_daily.csv",
}


def create_spark_session():
    return (
        SparkSession.builder
        .appName("CS611 Assignment 1 - Data Pipeline")
        .master("local[*]")
        .getOrCreate()
    )


def clean_column_names(df):
    for old_col in df.columns:
        new_col = old_col.strip().lower().replace(" ", "_")
        df = df.withColumnRenamed(old_col, new_col)
    return df


def clean_numeric_column(df, column_name):
    return df.withColumn(
        column_name,
        when(
            regexp_replace(col(column_name).cast("string"), r"[^0-9.\-]", "") == "",
            None
        ).otherwise(
            regexp_replace(col(column_name).cast("string"), r"[^0-9.\-]", "").cast("double")
        )
    )


def ensure_dirs():
    os.makedirs(os.path.join(DATAMART_DIR, "bronze"), exist_ok=True)
    os.makedirs(os.path.join(DATAMART_DIR, "silver"), exist_ok=True)
    os.makedirs(os.path.join(DATAMART_DIR, "gold"), exist_ok=True)


def check_input_files():
    print("Checking input files...")

    for _, file_name in RAW_FILES.items():
        path = os.path.join(DATA_DIR, file_name)

        if not os.path.exists(path):
            raise FileNotFoundError(f"Missing input file: {path}")

        print(f"Found: {path}")


def build_bronze(spark):
    print("\n=== Building Bronze Layer ===")

    for table_name, file_name in RAW_FILES.items():
        input_path = os.path.join(DATA_DIR, file_name)
        output_path = os.path.join(DATAMART_DIR, "bronze", table_name)

        print(f"[Bronze] Reading {input_path}")

        df = (
            spark.read
            .option("header", True)
            .option("inferSchema", True)
            .csv(input_path)
        )

        df = (
            df.withColumn("ingestion_timestamp", current_timestamp())
              .withColumn("source_file", lit(file_name))
        )

        df.write.mode("overwrite").parquet(output_path)

        print(f"[Bronze] Written to {output_path}")


def build_silver_clickstream(spark):
    input_path = os.path.join(DATAMART_DIR, "bronze", "feature_clickstream")
    output_path = os.path.join(DATAMART_DIR, "silver", "feature_clickstream_clean")

    print("[Silver] Cleaning clickstream table")

    df = spark.read.parquet(input_path)
    df = clean_column_names(df)

    df = df.withColumn("snapshot_date", to_date(col("snapshot_date")))

    for i in range(1, 21):
        df = df.withColumn(f"fe_{i}", col(f"fe_{i}").cast("double"))

    df = (
        df
        .filter(col("customer_id").isNotNull())
        .filter(col("snapshot_date").isNotNull())
        .dropDuplicates(["customer_id", "snapshot_date"])
    )

    df.write.mode("overwrite").parquet(output_path)
    print(f"[Silver] Written to {output_path}")


def build_silver_attributes(spark):
    input_path = os.path.join(DATAMART_DIR, "bronze", "features_attributes")
    output_path = os.path.join(DATAMART_DIR, "silver", "features_attributes_clean")

    print("[Silver] Cleaning attributes table")

    df = spark.read.parquet(input_path)
    df = clean_column_names(df)

    df = (
        df
        .withColumn("snapshot_date", to_date(col("snapshot_date")))
        .withColumn("age", col("age").cast("int"))
        .select("customer_id", "age", "occupation", "snapshot_date")
        .filter(col("customer_id").isNotNull())
        .filter(col("snapshot_date").isNotNull())
        .dropDuplicates(["customer_id", "snapshot_date"])
    )

    df.write.mode("overwrite").parquet(output_path)
    print(f"[Silver] Written to {output_path}")


def build_silver_financials(spark):
    input_path = os.path.join(DATAMART_DIR, "bronze", "features_financials")
    output_path = os.path.join(DATAMART_DIR, "silver", "features_financials_clean")

    print("[Silver] Cleaning financials table")

    df = spark.read.parquet(input_path)
    df = clean_column_names(df)

    df = df.withColumn("snapshot_date", to_date(col("snapshot_date")))

    numeric_cols = [
        "annual_income",
        "monthly_inhand_salary",
        "num_bank_accounts",
        "num_credit_card",
        "interest_rate",
        "num_of_loan",
        "delay_from_due_date",
        "num_of_delayed_payment",
        "changed_credit_limit",
        "num_credit_inquiries",
        "outstanding_debt",
        "credit_utilization_ratio",
        "total_emi_per_month",
        "amount_invested_monthly",
        "monthly_balance",
    ]

    for c in numeric_cols:
        df = clean_numeric_column(df, c)

    years = regexp_extract(col("credit_history_age").cast("string"), r"(\d+)\s+Years", 1).cast("int")
    months = regexp_extract(col("credit_history_age").cast("string"), r"(\d+)\s+Months", 1).cast("int")

    df = df.withColumn(
        "credit_history_age_months",
        when(years.isNull() & months.isNull(), None)
        .otherwise(
            when(years.isNull(), lit(0)).otherwise(years) * 12 +
            when(months.isNull(), lit(0)).otherwise(months)
        )
    )

    df = (
        df
        .select(
            "customer_id",
            "annual_income",
            "monthly_inhand_salary",
            "num_bank_accounts",
            "num_credit_card",
            "interest_rate",
            "num_of_loan",
            "type_of_loan",
            "delay_from_due_date",
            "num_of_delayed_payment",
            "changed_credit_limit",
            "num_credit_inquiries",
            "credit_mix",
            "outstanding_debt",
            "credit_utilization_ratio",
            "credit_history_age_months",
            "payment_of_min_amount",
            "total_emi_per_month",
            "amount_invested_monthly",
            "payment_behaviour",
            "monthly_balance",
            "snapshot_date"
        )
        .filter(col("customer_id").isNotNull())
        .filter(col("snapshot_date").isNotNull())
        .dropDuplicates(["customer_id", "snapshot_date"])
    )

    df.write.mode("overwrite").parquet(output_path)
    print(f"[Silver] Written to {output_path}")


def build_silver_loan_daily(spark):
    input_path = os.path.join(DATAMART_DIR, "bronze", "lms_loan_daily")
    output_path = os.path.join(DATAMART_DIR, "silver", "lms_loan_daily_clean")

    print("[Silver] Cleaning loan daily table")

    df = spark.read.parquet(input_path)
    df = clean_column_names(df)

    df = (
        df
        .withColumn("loan_start_date", to_date(col("loan_start_date")))
        .withColumn("snapshot_date", to_date(col("snapshot_date")))
        .withColumn("tenure", col("tenure").cast("int"))
        .withColumn("installment_num", col("installment_num").cast("int"))
        .withColumn("loan_amt", col("loan_amt").cast("double"))
        .withColumn("due_amt", col("due_amt").cast("double"))
        .withColumn("paid_amt", col("paid_amt").cast("double"))
        .withColumn("overdue_amt", col("overdue_amt").cast("double"))
        .withColumn("balance", col("balance").cast("double"))
        .filter(col("customer_id").isNotNull())
        .filter(col("loan_id").isNotNull())
        .filter(col("loan_start_date").isNotNull())
        .dropDuplicates()
    )

    df.write.mode("overwrite").parquet(output_path)
    print(f"[Silver] Written to {output_path}")


def build_silver(spark):
    print("\n=== Building Silver Layer ===")

    build_silver_clickstream(spark)
    build_silver_attributes(spark)
    build_silver_financials(spark)
    build_silver_loan_daily(spark)


def latest_as_of_join(base_df, feature_df, prefix):
    """
    For each loan application, select the latest customer-level feature snapshot
    on or before loan_start_date.
    """

    feature_cols = [
        c for c in feature_df.columns
        if c not in ["customer_id", "snapshot_date", "ingestion_timestamp", "source_file"]
    ]

    f = feature_df.select(
        col("customer_id").alias("feature_customer_id"),
        col("snapshot_date").alias(f"{prefix}_snapshot_date"),
        *[col(c).alias(f"{prefix}_{c}") for c in feature_cols]
    )

    joined = (
        base_df.select("loan_id", "customer_id", "loan_start_date")
        .join(
            f,
            (col("customer_id") == col("feature_customer_id")) &
            (col(f"{prefix}_snapshot_date") <= col("loan_start_date")),
            "left"
        )
    )

    window = Window.partitionBy("loan_id").orderBy(col(f"{prefix}_snapshot_date").desc_nulls_last())

    latest = (
        joined
        .withColumn("rn", row_number().over(window))
        .filter(col("rn") == 1)
        .drop("rn", "feature_customer_id", "customer_id", "loan_start_date")
    )

    return latest


def build_gold_feature_store(spark):
    print("\n=== Building Gold Layer ===")

    loan_path = os.path.join(DATAMART_DIR, "silver", "lms_loan_daily_clean")
    attributes_path = os.path.join(DATAMART_DIR, "silver", "features_attributes_clean")
    financials_path = os.path.join(DATAMART_DIR, "silver", "features_financials_clean")
    clickstream_path = os.path.join(DATAMART_DIR, "silver", "feature_clickstream_clean")

    output_path = os.path.join(DATAMART_DIR, "gold", "loan_application_feature_store")

    loan_daily = spark.read.parquet(loan_path)
    attributes = spark.read.parquet(attributes_path)
    financials = spark.read.parquet(financials_path)
    clickstream = spark.read.parquet(clickstream_path)

    loan_base = (
        loan_daily
        .groupBy("loan_id", "customer_id", "loan_start_date")
        .agg(
            first("tenure", ignorenulls=True).alias("loan_tenure"),
            first("loan_amt", ignorenulls=True).alias("loan_amt")
        )
        .withColumn("loan_start_year", year(col("loan_start_date")))
        .withColumn("loan_start_month", month(col("loan_start_date")))
    )

    attr_features = latest_as_of_join(loan_base, attributes, "attr")
    fin_features = latest_as_of_join(loan_base, financials, "fin")
    click_features = latest_as_of_join(loan_base, clickstream, "click")

    gold = (
        loan_base
        .join(attr_features, on="loan_id", how="left")
        .join(fin_features, on="loan_id", how="left")
        .join(click_features, on="loan_id", how="left")
        .dropDuplicates(["loan_id"])
    )

    gold.write.mode("overwrite").parquet(output_path)

    print(f"[Gold] Written to {output_path}")
    print(f"[Gold] Feature store row count: {gold.count()}")
    print(f"[Gold] Feature store column count: {len(gold.columns)}")


def main():
    print("Starting CS611 Assignment 1 pipeline...")

    check_input_files()
    ensure_dirs()

    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    build_bronze(spark)
    build_silver(spark)
    build_gold_feature_store(spark)

    spark.stop()

    print("\nPipeline completed successfully.")
    print(f"Datamart created at: {DATAMART_DIR}/")


if __name__ == "__main__":
    main()
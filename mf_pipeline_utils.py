"""
    mf_pipeline_utils.py

    Shared functions used by all four category-specific mutual fund analysis
    notebooks (Large Cap, Mid Cap, Small Cap, Flexi Cap). 
    Each notebook only
    supplies its own TARGET_CATEGORY and BENCHMARK_PATH - everything else
    (tagging, rolling returns, Sharpe, Beta, ranking, AUM/TER) lives here once.
"""

import pandas as pd
from pyspark.sql import DataFrame
from pyspark.sql.window import Window
from pyspark.sql.functions import (
    col, lit, first, last, avg, stddev, lag, row_number,
    covar_samp, var_samp, regexp_extract, to_date,
    year as year_fn, round as spark_round,
)


# ============================================================
# Stage 1 - Tagging
# ============================================================
def read_and_tag_nav(spark, nav_path: str, start_date: str, target_category: str) -> DataFrame:
    """
        Read raw NAV parquet, tag category/fund_name from the file path, and
        filter down to a single category (start_date filter applied too).
    """
    raw_df = spark.read.format("parquet").load(nav_path)

    tagged_df = (
        raw_df
        .withColumn("category", regexp_extract(col("_metadata.file_path"), r"/([^/]+)/nav/", 1))
        .withColumn("fund_name", regexp_extract(col("_metadata.file_path"), r"/nav/([^/]+)/", 1))
        .withColumn("date", to_date(col("date")))
        .withColumn("nav", col("nav").cast("double"))
        .filter(col("date") >= start_date)
        .filter(col("category") == target_category)
    )
    return tagged_df


# ============================================================
# Stage 3 - Rolling N-Year Returns
# ============================================================
def compute_rolling_returns(tagged_df: DataFrame, windows: list) -> pd.DataFrame:
    """
        Returns a pandas DataFrame with one row per fund, and both
        {window}_year_rolling_avg_cagr and {window}_year_rolling_avg_absolute_return
        columns per window.
    """
    year_window = (
        Window.partitionBy("fund_name", year_fn("date"))
        .orderBy("date")
        .rowsBetween(Window.unboundedPreceding, Window.unboundedFollowing)
    )

    yearly_nav_df = (
        tagged_df
        .withColumn("year", year_fn("date"))
        .withColumn("first_nav_of_year", first("nav").over(year_window))
        .withColumn("last_nav_of_year", last("nav").over(year_window))
        .select("fund_name", "year", "first_nav_of_year", "last_nav_of_year")
        .dropDuplicates(["fund_name", "year"])
        .orderBy("fund_name", "year")
    )

    yearly_nav_pd = yearly_nav_df.toPandas()

    rolling_records = []
    for fund_name, group in yearly_nav_pd.groupby("fund_name"):
        group     = group.sort_values("year")
        years     = group["year"].tolist()
        first_nav = dict(zip(group["year"], group["first_nav_of_year"]))
        last_nav  = dict(zip(group["year"], group["last_nav_of_year"]))

        row = {"fund_name": fund_name}

        for window in windows:
            cagr_returns     = []
            absolute_returns = []

            for start_year in years:
                end_year = start_year + window
                if end_year not in years:
                    continue
                start_val = first_nav[start_year]
                end_val   = last_nav[end_year]

                cagr_returns.append(((end_val / start_val) ** (1 / window) - 1) * 100)
                absolute_returns.append(((end_val - start_val) / start_val) * 100)

            row[f"{window}_year_rolling_avg_cagr"] = (
                round(sum(cagr_returns) / len(cagr_returns), 2) if cagr_returns else None
            )
            row[f"{window}_year_rolling_avg_absolute_return"] = (
                round(sum(absolute_returns) / len(absolute_returns), 2) if absolute_returns else None
            )

        rolling_records.append(row)

    return pd.DataFrame(rolling_records)


def print_ranked_rolling_returns(rolling_year_df: pd.DataFrame, windows: list, category_label: str, print_rows: int) -> None:
    """Prints one ranked table per rolling window, best fund first."""
    for window in windows:
        cagr_col = f"{window}_year_rolling_avg_cagr"
        abs_col  = f"{window}_year_rolling_avg_absolute_return"

        ranked = (
            rolling_year_df
            .dropna(subset=[cagr_col])
            .sort_values(abs_col, ascending=False)
            .reset_index(drop=True)
        )
        ranked.insert(0, "rank", ranked.index + 1)

        print(f"\n=== {category_label} funds ranked by {window}-Year Rolling Return ===")
        display(ranked[["rank", "fund_name", cagr_col, abs_col]].head(print_rows))


# ============================================================
# Stage 4 - Daily Returns
# ============================================================
def compute_daily_returns(tagged_df: DataFrame) -> DataFrame:
    fund_window = Window.partitionBy("fund_name").orderBy("date")

    return (
        tagged_df
        .withColumn("prev_nav", lag("nav", 1).over(fund_window))
        .withColumn("daily_return", (col("nav") - col("prev_nav")) / col("prev_nav"))
    )


# ============================================================
# Stage 5 - Sharpe Ratio
# ============================================================
def compute_sharpe(returns_df: DataFrame, risk_free_rate: float, trading_days_per_year: int) -> DataFrame:
    daily_risk_free_rate = risk_free_rate / trading_days_per_year

    return (
        returns_df
        .groupBy("fund_name")
        .agg(
            avg("daily_return").alias("mean_daily_return"),
            stddev("daily_return").alias("std_daily_return"),
        )
        .withColumn("daily_sharpe", (col("mean_daily_return") - lit(daily_risk_free_rate)) / col("std_daily_return"))
        .withColumn("annual_sharpe", col("daily_sharpe") * (trading_days_per_year ** 0.5))
        .select("fund_name", "annual_sharpe")
        .orderBy(col("annual_sharpe").desc())
    )


# ============================================================
# Stage 6 - Benchmark returns (generic - works for any index)
# ============================================================
def compute_benchmark_returns(spark, benchmark_path: str) -> DataFrame:
    benchmark_raw_df = (
        spark.read
        .format("delta")
        .load(benchmark_path)
        .withColumnRenamed("close", "benchmark_close")
    )

    date_window = Window.orderBy("date")

    return (
        benchmark_raw_df
        .withColumn("prev_benchmark_close", lag("benchmark_close", 1).over(date_window))
        .withColumn(
            "benchmark_return_pct",
            spark_round(((col("benchmark_close") - col("prev_benchmark_close")) / col("prev_benchmark_close")) * 100, 2),
        )
        .select("date", "benchmark_return_pct")
    )


# ============================================================
# Stage 7 - Beta (generic - works against any benchmark)
# ============================================================
def compute_beta(returns_df: DataFrame, benchmark_returns_df: DataFrame) -> DataFrame:
    fund_benchmark_df = (
        returns_df
        .join(benchmark_returns_df, on="date", how="inner")
        .withColumn("benchmark_return_frac", col("benchmark_return_pct") / 100)
        .select("date", "fund_name", "daily_return", "benchmark_return_frac")
    )

    beta_df = (
        fund_benchmark_df
        .groupBy("fund_name")
        .agg(
            covar_samp("daily_return", "benchmark_return_frac").alias("covariance"),
            var_samp("benchmark_return_frac").alias("benchmark_variance"),
        )
        .withColumn("beta", spark_round(col("covariance") / col("benchmark_variance"), 2))
        .withColumn("rank", row_number().over(Window.orderBy(col("beta").desc())))
        .select("rank", "fund_name", "beta")
    )

    return beta_df


# ============================================================
# Stage 8 - AUM & TER
# ============================================================
def read_and_tag_aum(spark, aum_path: str, target_category: str) -> DataFrame:
    aum_raw_df = spark.read.format("parquet").load(aum_path)

    return (
        aum_raw_df
        .withColumn("category", regexp_extract(col("_metadata.file_path"), r"/([^/]+)/aum/", 1))
        .filter(col("category") == target_category)
        .select(
            col("scheme_name").alias("fund_name"),
            "aum_cr",
            "expense_ratio",
        )
        .orderBy(col("aum_cr").desc())
    )


# ============================================================
# Stage 9 - Benchmark Rolling Returns (generic - works for any index)
# ============================================================
def compute_benchmark_rolling_returns(spark, benchmark_path: str, windows: list, trading_days_per_year: int, benchmark_label: str) -> pd.DataFrame:
    benchmark_pd = (
        spark.read.format("delta").load(benchmark_path)
        .select("date", "close")
        .orderBy("date")
        .toPandas()
    )

    results = {"benchmark_name": benchmark_label}

    for window in windows:
        shift_days = window * trading_days_per_year
        shifted_close = benchmark_pd["close"].shift(shift_days)

        abs_return = (benchmark_pd["close"] - shifted_close) / shifted_close * 100
        cagr = ((benchmark_pd["close"] / shifted_close) ** (1 / window) - 1) * 100

        results[f"{window}_year_rolling_avg_cagr"] = round(cagr.mean(), 2)
        results[f"{window}_year_rolling_avg_absolute_return"] = round(abs_return.mean(), 2)

    return pd.DataFrame([results])
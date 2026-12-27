# 3. Master Dataset Building (Gold)


# This file aims to:

#   - Read the close price of each asset from the local silver layer
#   - Join all the assets, months and years in one master dataset (one row per minute)
#   - Calculate three technical indicators per asset: moving z-score, realized volatility and RSI
#   - Save the result (gold) as a single Parquet file


# Libraries

import os
import time
import json
import polars as pl
from dotenv import load_dotenv
from pathlib import Path
from datetime import datetime



# Class: Master Dataset Builder

class MasterDatasetBuilder():

    # Class Constructor - Attributes initialization

    def __init__(self, assets, zscore_window, volatility_window, rsi_window, silver_root, gold_root, logs_path):

        self.assets = assets
        self.zscore_window = zscore_window
        self.volatility_window = volatility_window
        self.rsi_window = rsi_window
        self.silver_root = silver_root
        self.gold_root = gold_root
        self.logs_path = logs_path

    # Method 1: load_close

    def load_close(self, symbol):

        # All the months and years of one asset, only with its close price

        files = sorted((Path(self.silver_root) / f"symbol={symbol}").rglob("*.parquet"))

        # Concat the parquet files of each asset by time columns

        df = pl.concat([pl.read_parquet(file, columns = ["ts", "date", "close"]) for file in files])

        return df.rename({"close": f"{symbol}_close"})


    # Method 2: join_assets

    def join_assets(self):

        # Silver has the same minutes for every asset, so the join does not lose rows

        master = self.load_close(self.assets[0])

        for symbol in self.assets[1:]:

            master = master.join(self.load_close(symbol).drop("date"), on = "ts", how = "inner")

        return master.sort("ts")


    # Method 3: zscore

    def zscore(self, close):

        # Distance to the moving average, measured in moving standard deviations

        n = self.zscore_window

        flat = close.rolling_max(n) == close.rolling_min(n)

        z = (close - close.rolling_mean(n)) / close.rolling_std(n)

        # If the price did not move in the whole window the deviation is 0, so the z-score is set to 0

        return pl.when(flat).then(0.0).otherwise(z)


    # Method 4: realized_volatility

    def realized_volatility(self, close):

        # Square root of the sum of the squared 1-minute log returns (not annualized)

        returns = (close / close.shift(1)).log()

        return (returns ** 2).rolling_sum(self.volatility_window).clip(lower_bound = 0).sqrt()


    # Method 5: rsi

    def rsi(self, close):

        # RSI with Wilder's smoothing, from 0 to 100

        n = self.rsi_window

        change = close.diff()

        gain = change.clip(lower_bound = 0).ewm_mean(alpha = 1 / n, adjust = False, min_samples = n)
        loss = (-change).clip(lower_bound = 0).ewm_mean(alpha = 1 / n, adjust = False, min_samples = n)

        # Without any movement the RSI is 0 / 0, so it is set to the neutral value

        return (100 * gain / (gain + loss)).fill_nan(50.0)


    # Method 6: add_indicators

    def add_indicators(self, master):


        for symbol in self.assets:

            close = pl.col(f"{symbol}_close")

            master = master.with_columns(
                self.zscore(close).alias(f"{symbol}_zscore_{self.zscore_window}"),
                self.realized_volatility(close).alias(f"{symbol}_volatility_{self.volatility_window}"),
                self.rsi(close).alias(f"{symbol}_rsi_{self.rsi_window}")
            )

        return master


    # Method 7: save_gold

    def save_gold(self, master):

        path = Path(self.gold_root) / "master" / "data.parquet"

        path.parent.mkdir(parents = True, exist_ok = True)

        master.write_parquet(path)

        return path


    # Method 8: summary_lines

    def summary_lines(self, master):

        # Range of each column per asset, to check at a glance that the values make sense

        lines = []

        for symbol in self.assets:

            ranges = []

            for column in [c for c in master.columns if c.startswith(f"{symbol}_")]:

                name = column.removeprefix(f"{symbol}_")

                ranges.append(f"{name}: {master[column].min():.4f} to {master[column].max():.4f}")

            lines.append(f"{symbol:<6} | " + " | ".join(ranges))

        return lines


    # Method 9: run (main orchestrator)

    def run(self):

        print("Starting: Master Dataset Building")

        # Start timer
        start_time = time.perf_counter()

        # 1. Join the close prices

        master = self.join_assets()

        # 2. Indicators

        master = self.add_indicators(master)

        # 3. Save

        path = self.save_gold(master)

        # 4. Summary

        incomplete_rows = master.height - master.drop_nulls().height

        lines = [
            f"Range: {master['ts'].min():%Y-%m-%d %H:%M} to {master['ts'].max():%Y-%m-%d %H:%M} (New York)",
            f"Rows: {master.height:,} | columns: {master.width} | trading days: {master['date'].n_unique():,}",
            f"Rows with nulls (start of the history): {incomplete_rows}",
            f"File: {path} ({path.stat().st_size / 1e6:.1f} MB)"
        ]

        lines += self.summary_lines(master)

        for line in lines:

            print(line)

        # End timer

        end_time = time.perf_counter()
        total_time = end_time - start_time

        print(f"Execution time: {total_time:.3f} s")
        print("Finished: Master Dataset Building")

        # Logs handling

        if self.logs_path:

            Path(self.logs_path).parent.mkdir(parents = True, exist_ok = True)

            with open(self.logs_path, "a", encoding = "utf-8") as file:

                file.write("------------------  GOLD METADATA ------------------ " + "\n")
                file.write("\n")
                file.write(f"Execution date: {datetime.now():%Y-%m-%d %H:%M}" + "\n")
                file.write(f"Execution time: {total_time:.3f} s" + "\n")
                file.write("\n")

                for line in lines:

                    file.write(line + "\n")

                file.write("--" * 50 + "\n")

        else:

            print("LOGS_PATH is not set in .env")



# Execution


if __name__ == "__main__":

    # Load the environment variable

    load_dotenv()

    # Assets come from the download config

    with open(file = os.getenv("DOWNLOAD_CONFIGS_PATH"), mode = "r", encoding = "utf-8") as configs_download:

        params = json.load(configs_download)

    # Class instance (windows in minutes)

    MDB = MasterDatasetBuilder(
        assets = params["assets"],
        zscore_window = 60,
        volatility_window = 60,
        rsi_window = 14,
        silver_root = os.getenv("SILVER_ROOT"),
        gold_root = os.getenv("GOLD_ROOT"),
        logs_path = os.getenv("LOGS_PATH")
    )

    # Run the pipeline

    MDB.run()
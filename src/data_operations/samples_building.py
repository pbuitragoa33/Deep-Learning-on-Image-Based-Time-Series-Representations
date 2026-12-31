# 4. Samples Building (Platinum)


# This file aims to:

#   - Define the samples that every model will use (baselines and convolutional networks)
#   - Label each sample with the volatility regime of the target asset over the next minutes
#   - Assign each sample to train, validation or test accoridnf to teh date
#   - Save the samples table and the reference values used to label it

# Each sample is a prediction made at the time ts:

#   - Input: the bars from window_start to window_end (both included), all closed before ts
#   - Label (volatility): 0 = low, 1 = medium, 2 = high  in the minutes that start at ts

# Gold bars are stamped at their start, so the bar stamped at ts closes one minute later and
# already belongs to the future. Models must only use gold rows up to window_end.


# Libraries

import os
import time
import json
import polars as pl
from dotenv import load_dotenv
from pathlib import Path
from datetime import datetime, date



# Class: Samples Builder

class SamplesBuilder():

    # Class Constructor - Attributes initialization

    def __init__(self, target, window, horizon, step, train_end, validation_end, gold_root, platinum_root, logs_path):

        self.target = target
        self.window = window
        self.horizon = horizon
        self.step = step
        self.train_end = date.fromisoformat(train_end)
        self.validation_end = date.fromisoformat(validation_end)
        self.gold_root = gold_root
        self.platinum_root = platinum_root
        self.logs_path = logs_path

    # Method 1: load_gold

    def load_gold(self):

        path = Path(self.gold_root) / "master" / "data.parquet"

        gold = pl.read_parquet(path, columns = ["ts", "date", f"{self.target}_close"])

        return gold.rename({f"{self.target}_close": "close"}).sort("ts")


    # Method 2: build_samples

    def build_samples(self, gold):

        squared_return = (pl.col("close") / pl.col("close").shift(1)).log() ** 2

        # Realized volatility of the next minutes
        # The rolling sum looks back, so it is shifted to cover from ts to ts + horizon

        future_volatility = (
            squared_return
            .rolling_sum(self.horizon)
            .shift(-(self.horizon - 1))
            .clip(lower_bound = 0)
            .sqrt()
        )

        df = gold.with_columns(
            future_volatility.alias("future_volatility"),
            pl.col("ts").shift(self.window).alias("window_start"),
            pl.col("ts").shift(1).alias("window_end"),
            pl.int_range(pl.len()).over("date").alias("minute"),
            pl.len().over("date").alias("session_minutes")
        )

        # One sample every step minutes. The window can come from the previous day, but the
        # horizon always ends within the same session. The open itself is not a sample because
        # its first return would be the overnight gap

        samples = df.filter(
            pl.col("minute") % self.step == 0,
            pl.col("minute") > 0,
            pl.col("minute") + self.horizon <= pl.col("session_minutes"),
            pl.col("window_start").is_not_null()
        )

        return samples.select("ts", "date", "window_start", "window_end", "future_volatility")


    # Method 3: assign_splits

    def assign_splits(self, samples):

        split = (
            pl.when(pl.col("date") <= self.train_end).then(pl.lit("train"))
            .when(pl.col("date") <= self.validation_end).then(pl.lit("validation"))
            .otherwise(pl.lit("test"))
        )

        return samples.with_columns(split.alias("split"))


    # Method 4: add_labels

    def add_labels(self, samples):

        samples = samples.with_columns(pl.col("ts").dt.time().alias("time"))

        # Normal volatility of each time of the day, only with train

        reference = (
            samples.filter(pl.col("split") == "train")
            .group_by("time")
            .agg(pl.col("future_volatility").median().alias("normal_volatility"))
            .sort("time")
        )

        samples = samples.join(reference, on = "time", how = "left").sort("ts")

        samples = samples.with_columns((pl.col("future_volatility") / pl.col("normal_volatility")).alias("ratio"))

        # Cuts of the three classes (terciles), only with train

        train_ratio = samples.filter(pl.col("split") == "train")["ratio"]

        low_cut = train_ratio.quantile(1 / 3, interpolation = "linear")
        high_cut = train_ratio.quantile(2 / 3, interpolation = "linear")

        label = (
            pl.when(pl.col("ratio") <= low_cut).then(0)
            .when(pl.col("ratio") <= high_cut).then(1)
            .otherwise(2)
        )

        samples = samples.with_columns(label.cast(pl.Int8).alias("label"))

        samples = samples.select("ts", "date", "window_start", "window_end", "split",
                                 "future_volatility", "ratio", "label")

        reference = reference.with_columns(pl.lit(low_cut).alias("low_cut"),
                                           pl.lit(high_cut).alias("high_cut"))

        return samples, reference


    # Method 5: save_platinum

    def save_platinum(self, samples, reference):

        folder = Path(self.platinum_root) / "samples"

        folder.mkdir(parents = True, exist_ok = True)

        samples.write_parquet(folder / "data.parquet")
        reference.write_parquet(folder / "label_reference.parquet")

        return folder


    # Method 6: summary_lines

    def summary_lines(self, samples, reference):

        # Samples with zero volatility mean a flat price during the whole horizon: a few are
        # possible, but many of them in a row reveal filled days in silver

        flat = samples.filter(pl.col("future_volatility") == 0).height

        lines = [
            f"Target: {self.target} | window: {self.window} | horizon: {self.horizon} | step: {self.step} (minutes)",
            f"Samples: {samples.height:,} | with zero volatility: {flat}"
        ]

        for split in ["train", "validation", "test"]:

            part = samples.filter(pl.col("split") == split)

            low, medium, high = [(part["label"] == label).mean() for label in [0, 1, 2]]

            lines.append(f"{split:<10} | {part['date'].min()} to {part['date'].max()} | samples: {part.height:>6,} | "
                         f"low: {low:.1%} | medium: {medium:.1%} | high: {high:.1%}")

        lines.append(f"Cuts of the ratio: {reference['low_cut'][0]:.3f} and {reference['high_cut'][0]:.3f}")

        normal = [f"{t:%H:%M} {v:.3%}" for t, v in zip(reference["time"], reference["normal_volatility"])]

        lines.append("Normal volatility by time: " + " | ".join(normal))

        return lines


    # Method 7: run (main orchestrator)

    def run(self):

        print("Starting: Samples Building")

        # Start timer
        start_time = time.perf_counter()

        # 1. Samples with their future volatility

        gold = self.load_gold()

        samples = self.build_samples(gold)

        # 2. Splits and labels

        samples = self.assign_splits(samples)

        samples, reference = self.add_labels(samples)

        # 3. Save

        folder = self.save_platinum(samples, reference)

        # 4. Summary

        lines = self.summary_lines(samples, reference)

        for line in lines:

            print(line)

        # End timer

        end_time = time.perf_counter()
        total_time = end_time - start_time

        print(f"Saved in: {folder}")
        print(f"Execution time: {total_time:.3f} s")
        print("Finished: Samples Building")

        # Logs handling

        if self.logs_path:

            Path(self.logs_path).parent.mkdir(parents = True, exist_ok = True)

            with open(self.logs_path, "a", encoding = "utf-8") as file:

                file.write("------------------  SAMPLES METADATA ------------------ " + "\n")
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

    # Open the configs file

    with open(file = os.getenv("PLATINUM_CONFIGS_PATH"), mode = "r", encoding = "utf-8") as configs_platinum:

        params = json.load(configs_platinum)

    # Class instance

    SB = SamplesBuilder(
        target = params["target"],
        window = params["window"],
        horizon = params["horizon"],
        step = params["step"],
        train_end = params["train_end"],
        validation_end = params["validation_end"],
        gold_root = os.getenv("GOLD_ROOT"),
        platinum_root = os.getenv("PLATINUM_ROOT"),
        logs_path = os.getenv("LOGS_PATH")
    )

    # Run the pipeline

    SB.run()
import pandas as pd
import ast

events = []

with open("producer_logs.txt", "r") as f:

    for line in f:

        if "Produced:" in line:

            raw_event = line.split("Produced:")[1].strip()

            event = ast.literal_eval(raw_event)

            events.append(event)

df = pd.DataFrame(events)

print("\n===== BATCH FEATURE ANALYSIS =====\n")

user_features = df.groupby("user_id").agg({
    "dwell_time_ms": "mean"
}).rename(columns={
    "dwell_time_ms": "avg_dwell_time"
})

print(user_features)

print("\n==================================\n")
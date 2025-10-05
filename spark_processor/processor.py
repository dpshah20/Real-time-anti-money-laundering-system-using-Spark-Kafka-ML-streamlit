# This is the final, architecturally correct version of our Spark Processor.
# As the project lead, this version includes the FINAL bug fix to ensure the
# real-time feature engineering perfectly matches the logic used for training.

import os
import json
import pandas as pd
import numpy as np
from scipy.stats import linregress
import joblib
from kafka import KafkaProducer
from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col
from pyspark.sql.types import StructType, StructField, StringType, DoubleType

print("--- Starting Spark Streaming AML Processor (v4 - Final) ---")

# --- 1. CONFIGURATION ---
KAFKA_INPUT_TOPIC = "raw_transactions"
KAFKA_OUTPUT_TOPIC = "aml_alerts"
KAFKA_BROKER = "kafka:9092"
MODEL_PATH = "/home/jovyan/app/data/xgboost_final_model.joblib"
DATA_BASE_PATH = "/home/jovyan/app/data/"

# --- 2. INITIALIZE SPARK SESSION ---
spark = SparkSession.builder \
    .appName("AMLRealTimeProcessor") \
    .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0") \
    .getOrCreate()
spark.sparkContext.setLogLevel("WARN")
print("Spark Session created successfully.")

# --- 3. LOAD & BROADCAST ASSETS ---
try:
    model = joblib.load(MODEL_PATH)
    broadcasted_model = spark.sparkContext.broadcast(model)
    print("XGBoost model loaded and broadcasted.")

    df_companies = pd.read_csv(os.path.join(DATA_BASE_PATH, 'companies_test.csv'), index_col=0)
    df_ids = pd.read_csv(os.path.join(DATA_BASE_PATH, 'time_series_ids_test.csv'))
    df_event_order = pd.read_csv(os.path.join(DATA_BASE_PATH, 'event_order_test.csv'))

    df_companies.reset_index(inplace=True); df_companies.rename(columns={'index': 'companyId'}, inplace=True)

    # --- THIS IS THE CRITICAL FIX for the 'company_feature' KeyError ---
    comp_feature_cols_map = {str(i): f'company_feature_{i}' for i in range(6)}
    df_companies.rename(columns=comp_feature_cols_map, inplace=True)
    # --- END OF FIX ---

    df_context = pd.merge(df_ids, df_event_order, on='transactionId')
    df_context = pd.merge(df_context, df_companies, left_on='time_series_ids', right_on='companyId')
    broadcasted_context = spark.sparkContext.broadcast(df_context)
    print("Contextual data loaded and broadcasted.")
except Exception as e:
    print(f"FATAL ERROR: Could not load assets. Error: {e}")
    exit()

# --- 4. DEFINE FEATURE ENGINEERING LOGIC (V2 - COMPLETE) ---
def calculate_slope(series):
    if len(series) < 2: return 0
    return linregress(x=np.arange(len(series)), y=series).slope

def engineer_features_for_window(df_window):
    aggregates, temporals, company_features = {}, {}, {}

    # --- THIS IS THE CRITICAL FIX for the feature mismatch KeyError ---
    # We now calculate mean, std, max, sum, and min to match the training script.
    for i in range(43):
        col_name = f'tx_feature_{i}'
        aggregates[f'{col_name}_mean'] = df_window[col_name].mean()
        aggregates[f'{col_name}_std'] = df_window[col_name].std(ddof=0)
        aggregates[f'{col_name}_max'] = df_window[col_name].max()
        aggregates[f'{col_name}_sum'] = df_window[col_name].sum()
        aggregates[f'{col_name}_min'] = df_window[col_name].min()
    # --- END OF FIX ---

    duration = df_window['eventAt'].max() - df_window['eventAt'].min()
    aggregates['tx_count'] = len(df_window)
    aggregates['tx_velocity'] = len(df_window) / (duration + 1)
    aggregates['window_duration'] = duration # Added missing duration feature

    df_window_sorted = df_window.sort_values('eventAt')
    time_deltas = df_window_sorted['eventAt'].diff().dropna()
    diff_tx_8 = df_window_sorted['tx_feature_8'].diff().dropna()

    temporals = {
        'time_delta_mean': time_deltas.mean(), 'time_delta_std': time_deltas.std(ddof=0),
        'diff_tx_feature_8_mean': diff_tx_8.mean(), 'diff_tx_feature_8_std': diff_tx_8.std(ddof=0),
        'slope_tx_feature_8': calculate_slope(df_window_sorted['tx_feature_8']),
        'slope_tx_feature_11': calculate_slope(df_window_sorted['tx_feature_11'])
    }

    for i in range(6):
        company_features[f'company_feature_{i}'] = df_window[f'company_feature_{i}'].iloc[0]

    return {**aggregates, **temporals, **company_features}

window_state = {}

# --- 5. DEFINE THE BATCH PROCESSING FUNCTION ---
def process_batch(batch_df, epoch_id):
    if batch_df.count() == 0: return
    def send_alert_to_kafka(alerts):
        producer = KafkaProducer(bootstrap_servers=[KAFKA_BROKER], value_serializer=lambda v: json.dumps(v).encode('utf-8'))
        for alert in alerts:
            producer.send(KAFKA_OUTPUT_TOPIC, value=alert)
        producer.close()
    alerts_to_send = []
    batch_pd = batch_df.toPandas()
    for index, row in batch_pd.iterrows():
        tx_id = row['transactionId']
        context_df = broadcasted_context.value
        context_info = context_df[context_df['transactionId'] == tx_id]
        if context_info.empty: continue
        window_id = context_info['time_series_ids'].iloc[0]
        if window_id not in window_state:
            window_state[window_id] = []
        tx_dict = row.to_dict(); tx_dict.update(context_info.iloc[0].to_dict())
        window_state[window_id].append(tx_dict)
        expected_tx_count = len(context_df[context_df['time_series_ids'] == window_id])
        if len(window_state[window_id]) == expected_tx_count:
            df_window = pd.DataFrame(window_state[window_id])
            tx_cols_map = {str(i): f'tx_feature_{i}' for i in range(43)}
            df_window.rename(columns=tx_cols_map, inplace=True)
            final_features = engineer_features_for_window(df_window)
            final_features_df = pd.DataFrame([final_features]).fillna(0)
            model = broadcasted_model.value
            final_features_df = final_features_df[model.get_booster().feature_names]
            score = model.predict_proba(final_features_df)[0][1]
            decision = "Safe"
            if 0.3 <= score < 0.7: decision = "Manual Review"
            elif score >= 0.7: decision = "Block"
            if decision != "Safe":
                alert = {"window_id": window_id, "score": float(score), "decision": decision}
                alerts_to_send.append(alert)
                print(f"ALERT DETECTED: {alert}")
    if alerts_to_send:
        alert_rdd = spark.sparkContext.parallelize(alerts_to_send, 1)
        alert_rdd.foreachPartition(lambda p: send_alert_to_kafka(p))

# --- 6. DEFINE AND START THE STREAMING QUERY ---
schema = StructType([
    StructField("transactionId", StringType(), True),
    *[StructField(str(i), DoubleType(), True) for i in range(43)]
])

df_kafka = spark.readStream.format("kafka").option("kafka.bootstrap.servers", KAFKA_BROKER).option("subscribe", KAFKA_INPUT_TOPIC).load()
df_json = df_kafka.select(from_json(col("value").cast("string"), schema).alias("data")).select("data.*")
query = df_json.writeStream.foreachBatch(process_batch).start()

print("Streaming query started. Listening for transactions...")
query.awaitTermination()


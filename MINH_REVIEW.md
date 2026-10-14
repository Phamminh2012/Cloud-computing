## Collector.py

Feed gbfs.api. Envelope will put the whole data in payload, compress and put to s3 bucket.

## Bridge.py
- The message is keyed by system_id:station_id (for partition)
- Read bronze files from s3 in time order

- bridge asks s3 to return files after one specific bookmark to push to kafka.
- Bridge chooses the topic that matches and sends
- Producer buffer (max 100,000 message compared to 466 station), maximum size for 1 message = 1mb
- Kafka will keep the message in 7 days.

## Scripts
- The command is used to gather required resources for aws deployment.

## Features
- Feature engineering for ML
- Compute docks availability 15m-30m before.
- docks 15 mins ago with 12 bikes and now with 0 bikes have higher risks.

## Flink (stream engine)

- submit.sh: run job_a ->job_c in the same folder
- job_a: validate and clean the raw event, receive data from kafka
- job_b: compute the feature
    - Load the pre-defined Avro schema
    - Convert Avro type to Flink type
    - Create table over Kafka topic
    - Partition by station id, create St## ML
- history.py:
    - Import bike-share history of Lyon from 09/2025-09/2056
- build_dataset.py:
    - Get the sorted history for each station.
    - 18 features 
- For an observation in time t => find target time t + 20, label (docks at target_time) == 0 
=> cant be stale data

## Training
- Split by row (80 train, 10 valid, 10 test, never shuffled)
- Use three models:
    - Persistence: if full now -> full
    - Logistic regression: balance class weight, scaler
    - XGBoost: Depth 6, learning rate 0.1, early stopping, LogLoss validation.
- Threshold: Best F1 on validationFeature() object for key station
- job_c: save the topic to iceberg table

## Infra
- For later AWS deployment


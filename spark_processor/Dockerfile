# This is the final, architecturally correct Dockerfile for our Spark Processor.
# It works with a build context set to the project root, allowing it to
# access all necessary files in a secure and reproducible way.

FROM jupyter/pyspark-notebook:latest

WORKDIR /home/jovyan/app

# Copy the requirements file from its location within the build context.
COPY ./spark_processor/requirements.txt .

USER jovyan
RUN pip install --no-cache-dir -r requirements.txt

# Copy the processor script and the data folder.
# These paths are now relative to the project root (the build context).
COPY ./spark_processor/processor.py .
COPY ./data /home/jovyan/app/data

USER root

CMD ["spark-submit", \
     "--packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0", \
     "processor.py"]


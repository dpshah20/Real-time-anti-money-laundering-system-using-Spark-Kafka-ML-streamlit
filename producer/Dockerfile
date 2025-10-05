# This Dockerfile is the instruction manual for building our Producer container.
# As the project lead, this file ensures that our producer script runs in a
# clean, consistent, and reproducible environment.

# Step 1: Start from a lightweight, official Python base image.
# 'slim' is a good choice as it's smaller than the full version.
FROM python:3.12-slim

# Step 2: Set a working directory inside the container.
# All subsequent commands will be run from this directory.
WORKDIR /app

# Step 3: Copy our 'requirements.txt' file into the container.
# This file lists all the Python libraries our script needs.
COPY requirements.txt .

# Step 4: Install the required Python libraries.
# pip reads the requirements.txt file and installs pandas and kafka-python.
RUN pip install --no-cache-dir -r requirements.txt

# Step 5: Copy our producer script into the container.
# The '.' means copy from the build context (the 'producer' folder)
# to the current working directory ('/app') inside the container.
COPY . .

# Step 6: Define the command that will run when the container starts.
# This tells the container to execute our Python script.
CMD ["python", "producer.py"]

# This Dockerfile builds our Streamlit Dashboard container.
# As the project lead, this is the blueprint for our user-facing "cockpit."

# Start from a lightweight Python base image that matches our dev environment
FROM python:3.12-slim

# Set the working directory inside the container
WORKDIR /app

# Copy this service's specific requirements file
COPY requirements.txt .

# Install the Python libraries from the requirements file
RUN pip install --no-cache-dir -r requirements.txt

# Copy the dashboard application code into the container
COPY app.py .

# Expose the port that Streamlit runs on (default is 8501)
EXPOSE 8501

# The command to run when the container starts.
# This tells Streamlit to run our app and listen on all network interfaces.
CMD ["streamlit", "run", "app.py", "--server.port=8501", "--server.address=0.0.0.0"]

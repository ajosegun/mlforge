# Start from latest Airflow release
FROM apache/airflow:3.0.6

# Switch to root only where absolutely needed
USER root
RUN mkdir -p /app/models && chown -R airflow:root /app/models

# Install OS packages if you need extra system libs (example: gcc, libpq)
# RUN apt-get update && apt-get install -y build-essential libpq-dev && rm -rf /var/lib/apt/lists/*

# Switch back to airflow user
USER airflow

# Copy requirements file
COPY --chown=airflow:root requirements.txt /tmp/requirements.txt

# Install Python dependencies in Airflow environment
RUN pip install --no-cache-dir -r /tmp/requirements.txt


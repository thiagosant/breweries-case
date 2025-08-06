# Use the official Apache Airflow image as the base.
FROM apache/airflow:2.11.0-python3.12

# Switch to the root user to perform operations requiring elevated privileges.
USER root

# Create directories for logs and the database, and set the correct ownership.
RUN mkdir -p /opt/airflow/logs /opt/airflow/db && \
    chown -R airflow:root /opt/airflow/logs /opt/airflow/db

# Update package list, install OpenJDK and procps, and clean up apt cache.
RUN apt-get update && \
    apt-get install -y openjdk-17-jdk procps && \
    apt-get clean && \
    rm -rf /var/lib/apt/lists/*

# Set the JAVA_HOME environment variable for Java-dependent applications.
ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
ENV PATH="$JAVA_HOME/bin:${PATH}"

# Switch back to the non-privileged 'airflow' user for security best practices.
USER airflow

COPY requirements.txt /
COPY . /opt/airflow/breweries-case

# Install Python dependencies, using --no-cache-dir to reduce image size.
RUN pip install --no-cache-dir -r /requirements.txt

# Expose port 8080 for the Airflow webserver.
EXPOSE 8080


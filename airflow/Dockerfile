# Airflow 2.11 + Java 17 + PySpark (pinned) + the S3 connector jars.
#
# Java comes from the official Eclipse Temurin image (multi-arch: works on Intel
# and Apple Silicon), so the build needs no apt mirrors.
FROM eclipse-temurin:17-jre AS java

FROM apache/airflow:2.11.0-python3.11

ARG PYSPARK_VERSION=3.5.5
# hadoop-aws 3.3.4 was built against this AWS SDK v1 bundle (see hadoop-project/pom.xml).
ARG AWS_SDK_BUNDLE_VERSION=1.12.262

COPY --from=java /opt/java/openjdk /opt/java/openjdk
ENV JAVA_HOME=/opt/java/openjdk \
    PATH="/opt/java/openjdk/bin:${PATH}"

USER airflow
RUN java -version
# Same PySpark version as pyproject.toml. Installed with Airflow's own pin so pip
# never upgrades or downgrades Airflow by accident.
RUN pip install --no-cache-dir \
      "apache-airflow==${AIRFLOW_VERSION}" \
      "pyspark==${PYSPARK_VERSION}" \
      "ijson>=3.2" "boto3>=1.34" "psutil>=5.9" "pyarrow>=14" "matplotlib>=3.8"

# The S3 jars must match the Hadoop version bundled with PySpark. Read it from
# hadoop-client-api-<version>.jar and download the same hadoop-aws version at
# build time (never at runtime with --packages).
RUN set -eux; \
    JARS="$(python -c 'import os, pyspark; print(os.path.join(os.path.dirname(pyspark.__file__), "jars"))')"; \
    HADOOP_VERSION="$(ls "$JARS" | sed -n 's/^hadoop-client-api-\(.*\)\.jar$/\1/p')"; \
    test -n "$HADOOP_VERSION"; \
    echo "PySpark ${PYSPARK_VERSION} bundles Hadoop ${HADOOP_VERSION}"; \
    curl -fsSL -o "$JARS/hadoop-aws-${HADOOP_VERSION}.jar" \
      "https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-aws/${HADOOP_VERSION}/hadoop-aws-${HADOOP_VERSION}.jar"; \
    curl -fsSL -o "$JARS/aws-java-sdk-bundle-${AWS_SDK_BUNDLE_VERSION}.jar" \
      "https://repo1.maven.org/maven2/com/amazonaws/aws-java-sdk-bundle/${AWS_SDK_BUNDLE_VERSION}/aws-java-sdk-bundle-${AWS_SDK_BUNDLE_VERSION}.jar"; \
    ls -la "$JARS" | grep -E "hadoop-aws|aws-java-sdk|hadoop-client-api"

ENV PYTHONPATH=/opt/airflow/src \
    DRUG_SAFETY_SRC=/opt/airflow/src \
    PYSPARK_PYTHON=python \
    SPARK_LOCAL_DIR=/tmp/spark-local

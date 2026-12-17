#!/usr/bin/env bash
# Laptop only: download the hadoop-aws + AWS SDK jars that match the Hadoop version
# bundled with the installed PySpark, into ./jars (session.py picks them up).
# The Docker image does the same at build time.
set -euo pipefail
AWS_SDK_BUNDLE_VERSION="${AWS_SDK_BUNDLE_VERSION:-1.12.262}"   # matches hadoop-aws 3.3.4
JARS_SRC="$(python -c 'import os, pyspark; print(os.path.join(os.path.dirname(pyspark.__file__), "jars"))')"
HADOOP_VERSION="$(ls "$JARS_SRC" | sed -n 's/^hadoop-client-api-\(.*\)\.jar$/\1/p')"
[[ -n "$HADOOP_VERSION" ]] || { echo "could not find hadoop-client-api in $JARS_SRC" >&2; exit 1; }
echo "PySpark bundles Hadoop $HADOOP_VERSION -> hadoop-aws $HADOOP_VERSION + aws-java-sdk-bundle $AWS_SDK_BUNDLE_VERSION"
mkdir -p jars
curl -fSL -o "jars/hadoop-aws-${HADOOP_VERSION}.jar" \
  "https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-aws/${HADOOP_VERSION}/hadoop-aws-${HADOOP_VERSION}.jar"
curl -fSL -o "jars/aws-java-sdk-bundle-${AWS_SDK_BUNDLE_VERSION}.jar" \
  "https://repo1.maven.org/maven2/com/amazonaws/aws-java-sdk-bundle/${AWS_SDK_BUNDLE_VERSION}/aws-java-sdk-bundle-${AWS_SDK_BUNDLE_VERSION}.jar"
ls -la jars

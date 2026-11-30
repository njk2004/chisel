FROM python:3.10-slim

# Java is required for PySpark; curl for a first-run connectivity sanity check.
RUN apt-get update && \
    apt-get install -y default-jre wget git curl procps && \
    apt-get clean

WORKDIR /workspace

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY src/ ./src/
COPY common/ ./common/
COPY data_gen/ ./data_gen/
COPY eval/ ./eval/
COPY main_legacy.py .

# Ivy resolves the S3A connector jars into $HOME/.ivy2; keep that inside
# /workspace so it survives the switch to the non-root "chisel" user below.
ENV HOME=/workspace

# Warm the Ivy cache for the Hadoop S3A connector so the first real job
# doesn't stall on a Maven Central download mid-experiment. This needs
# internet access at image build time; if you're building offline, remove
# this RUN step and let Spark resolve packages lazily on first run instead
# (it will just be slower the very first time a job starts).
RUN python -c "\
from pyspark.sql import SparkSession; \
SparkSession.builder.appName('warmup').master('local[1]') \
  .config('spark.jars.packages', 'org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.262') \
  .getOrCreate().stop()" || true

RUN useradd -m -u 1000 chisel && chown -R chisel:chisel /workspace
USER chisel

CMD ["tail", "-f", "/dev/null"]

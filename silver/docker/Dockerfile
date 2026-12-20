FROM python:3.12-slim

# Install pip-pinned dependencies matching the proven host .venv-local stack.
# pyspark==3.5.1 is needed because pipeline/__init__.py unconditionally imports
# data_quality_unified which imports pyspark at module load time (even for the
# DuckDB engine path). Spark is never actually started in DuckDB mode — only the
# pyspark Python package must be importable. The JVM / Spark JARs are not needed.
RUN pip install --no-cache-dir \
    duckdb==1.5.5 \
    deltalake==1.5.1 \
    pyarrow==24.0.0 \
    psycopg2-binary==2.9.12 \
    pyyaml==6.0.3 \
    pyspark==3.5.1 \
    delta-spark==3.2.0

# Pre-bake DuckDB delta+httpfs extensions into the default ~/.duckdb extension
# directory (v1.5.2/linux_amd64) so no runtime download is needed.  DuckDB
# locates extensions from that default path automatically at LOAD time.
RUN python -c "\
import duckdb; \
c = duckdb.connect(); \
c.execute(\"INSTALL httpfs\"); \
c.execute(\"INSTALL delta\"); \
c.close(); \
print('DuckDB extensions pre-baked OK')"

# Run containers may use a non-root user whose HOME links to these extensions.
RUN chmod 755 /root && chmod -R a+rX /root/.duckdb

# Copy entrypoint into the image
COPY docker/run_silver_window.sh /usr/local/bin/run_silver_window.sh
RUN chmod +x /usr/local/bin/run_silver_window.sh

# Pipeline code is bind-mounted at /opt/silver at runtime (do not COPY it here)
WORKDIR /opt/silver

ENTRYPOINT ["run_silver_window.sh"]

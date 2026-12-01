FROM openmetadata/ingestion:2.1.1@sha256:2aaf4e034268d3ba35fdc6996ee96b85c1ffc02c1ce9a1e6c94077148571212e
COPY src/data-pipeline/openmetadata/openmetadata /opt/data-pipeline/openmetadata
COPY contracts/data-products /contracts/data-products
ENV PYTHONPATH=/opt/data-pipeline \
    DATA_PRODUCTS_ROOT=/contracts/data-products \
    PYTHONDONTWRITEBYTECODE=1
RUN python -c 'import openmetadata.integrations'
USER 50000:0
ENTRYPOINT ["python"]

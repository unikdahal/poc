FROM python:3.12-slim-bookworm
ENV OPENBLAS_NUM_THREADS=1 OMP_NUM_THREADS=1 ARROW_NUM_THREADS=1 HOME=/tmp
RUN pip install --no-cache-dir --only-binary=:all: pyarrow==23.0.1 numpy==2.4.3
WORKDIR /opt/lc
COPY runtime/worker.py runtime/relay.py ./
USER 65532:65532
ENTRYPOINT ["/usr/local/bin/python", "-I", "-B", "-u", "/opt/lc/worker.py"]

FROM python:3.13.7-slim-bookworm@sha256:adafcc17694d715c905b4c7bebd96907a1fd5cf183395f0ebc4d3428bd22d92d
ENV OPENBLAS_NUM_THREADS=1 OMP_NUM_THREADS=1 PYTHONDONTWRITEBYTECODE=1
COPY requirements.lock /app/requirements.lock
RUN --mount=type=bind,source=wheels,target=/wheels,readonly pip install --no-index --find-links=/wheels --no-cache-dir --only-binary=:all: --require-hashes -r /app/requirements.lock
COPY --chmod=0444 probe.py /app/probe.py
USER 65532:65532
ENTRYPOINT ["python", "-I", "-B", "/app/probe.py"]

FROM python:3.13.7-slim-bookworm@sha256:adafcc17694d715c905b4c7bebd96907a1fd5cf183395f0ebc4d3428bd22d92d AS runtime
ENV OPENBLAS_NUM_THREADS=1 OMP_NUM_THREADS=1 PYTHONDONTWRITEBYTECODE=1
COPY requirements.lock /app/requirements.lock
RUN --mount=type=bind,source=wheels,target=/wheels,readonly pip install --no-index --find-links=/wheels --no-cache-dir --only-binary=:all: --require-hashes -r /app/requirements.lock
USER 65532:65532

FROM runtime AS fixed-indicators
COPY --chmod=0444 indicators.py /app/indicators.py
ENTRYPOINT ["/usr/bin/timeout", "--kill-after=1s", "30s", "python", "-I", "-B", "/app/indicators.py"]

FROM fixed-indicators AS contract-fixture
COPY --chmod=0444 contract_fixture.py /app/contract_fixture.py

FROM contract-fixture AS contract-isolation
ENTRYPOINT ["/usr/bin/timeout", "--kill-after=1s", "30s", "python", "-I", "-B", "/app/contract_fixture.py", "isolation"]

FROM contract-fixture AS contract-invalid
ENTRYPOINT ["/usr/bin/timeout", "--kill-after=1s", "30s", "python", "-I", "-B", "/app/contract_fixture.py", "invalid"]

FROM fixed-indicators AS lifecycle-fixture
COPY --chmod=0444 lifecycle_fixture.py /app/lifecycle_fixture.py
ENTRYPOINT ["/usr/bin/timeout", "--kill-after=1s", "30s", "python", "-I", "-B", "/app/lifecycle_fixture.py"]

FROM fixed-indicators AS resource-fixture
COPY --chmod=0444 resource_fixture.py /app/resource_fixture.py
ENTRYPOINT ["/usr/bin/timeout", "--kill-after=1s", "30s", "python", "-I", "-B", "/app/resource_fixture.py"]

FROM runtime AS capability-probe
COPY --chmod=0444 probe.py /app/probe.py
ENTRYPOINT ["python", "-I", "-B", "/app/probe.py"]

FROM python:3.11-slim-bookworm AS deps
WORKDIR /jars
COPY flink/fetch.py .
RUN python fetch.py

FROM flink:1.17.2-scala_2.12-java11 AS cluster
COPY --from=deps /jars/*.jar /opt/flink/lib/

FROM eclipse-temurin:17-jdk AS compile
WORKDIR /src
COPY --from=cluster /opt/flink/lib/ /libjars/
COPY flink/JournalWindows.java .
RUN javac --release 11 -cp '/libjars/*' -d classes JournalWindows.java && \
    jar cfe /job.jar sensor.JournalWindows -C classes .

FROM compile AS fleet-build
COPY flink/FleetWindows.java .
RUN javac --release 11 -cp 'classes:/libjars/*' -d classes FleetWindows.java && \
    jar cfe /fleet.jar sensor.FleetWindows -C classes .

FROM cluster AS fleet
COPY --from=fleet-build /fleet.jar /opt/fleet.jar

FROM python:3.11-slim-bookworm AS worker
WORKDIR /work
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 OPENBLAS_NUM_THREADS=1 OMP_NUM_THREADS=1 TF_NUM_INTRAOP_THREADS=1 TF_NUM_INTEROP_THREADS=1 TF_CPP_MIN_LOG_LEVEL=2 TF_ENABLE_ONEDNN_OPTS=0
COPY requirements.txt .
RUN pip install --no-cache-dir --retries 5 --timeout 180 -r requirements.txt
COPY --from=compile /job.jar .
COPY *.py .
COPY tests tests
CMD ["sleep", "infinity"]

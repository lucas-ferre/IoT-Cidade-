FROM python:3.11-slim AS proto
RUN python -m pip install --no-cache-dir "grpcio-tools>=1.70.0,<2.0" "protobuf>=6.30.0,<7.0"
WORKDIR /proto
COPY ./common/messages.proto ./messages.proto
RUN mkdir -p /out && python -m grpc_tools.protoc -I=. --python_out=/out ./messages.proto

FROM python:3.11-slim
WORKDIR /app

COPY ./sensor_intruder/requirements.txt /app/sensor_intruder/requirements.txt
RUN python -m pip install --no-cache-dir -r /app/sensor_intruder/requirements.txt \
    && python -m pip check \
    && useradd --system --uid 10002 --no-create-home intruder

COPY ./sensor_intruder /app/sensor_intruder
COPY --from=proto /out/messages_pb2.py /app/messages_pb2.py
RUN chown -R 10002:10002 /app

USER intruder
CMD ["python", "-m", "sensor_intruder.main"]

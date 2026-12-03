FROM python:3.11-slim AS proto
RUN python -m pip install --no-cache-dir "grpcio-tools>=1.70.0,<2.0" "protobuf>=6.30.0,<7.0"
WORKDIR /proto
COPY ./common/messages.proto ./messages.proto
RUN mkdir -p /out && python -m grpc_tools.protoc -I=. --python_out=/out ./messages.proto

FROM python:3.11-slim
WORKDIR /app

COPY ./sensor_python/requirements.txt ./sensor_python/requirements.txt
RUN python -m pip install --no-cache-dir --requirement ./sensor_python/requirements.txt \
    && python -m pip check \
    && useradd --system --uid 10006 --no-create-home sensor

COPY ./sensor_python ./sensor_python
COPY --from=proto /out/messages_pb2.py ./sensor_python/messages_pb2.py
RUN PYTHONPATH=/app/sensor_python python -m unittest discover -s /app/sensor_python -p 'test_*.py' \
    && chown -R 10006:10006 /app

WORKDIR /app/sensor_python
USER sensor
EXPOSE 5004
CMD ["python", "sensor.py"]

FROM python:3.11-slim AS proto
RUN python -m pip install --no-cache-dir "grpcio-tools>=1.70.0,<2.0" "protobuf>=6.30.0,<7.0"
WORKDIR /proto
COPY ./common/messages.proto ./messages.proto
RUN mkdir -p /out && python -m grpc_tools.protoc -I=. --python_out=/out ./messages.proto

FROM python:3.11-slim
WORKDIR /app

COPY ./gateway/requirements.txt ./gateway/requirements.txt
RUN python -m pip install --no-cache-dir --requirement ./gateway/requirements.txt \
    && python -m pip check \
    && useradd --system --uid 10000 --no-create-home gateway

COPY ./gateway ./gateway
COPY --from=proto /out/messages_pb2.py ./gateway/messages_pb2.py
RUN mkdir -p /app/gateway/db && chown -R 10000:10000 /app

WORKDIR /app/gateway
USER gateway
CMD ["python", "main.py"]

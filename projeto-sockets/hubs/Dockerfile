FROM python:3.11-slim AS proto
RUN python -m pip install --no-cache-dir "grpcio-tools>=1.70.0,<2.0" "protobuf>=6.30.0,<7.0"
WORKDIR /proto
COPY ./common/messages.proto ./messages.proto
RUN mkdir -p /out && python -m grpc_tools.protoc -I=. --python_out=/out ./messages.proto

FROM python:3.11-slim
WORKDIR /app

COPY ./hubs/requirements.txt /app/hubs/requirements.txt
RUN python -m pip install --no-cache-dir -r /app/hubs/requirements.txt \
    && python -m pip check \
    && useradd --system --uid 10001 --no-create-home hub

COPY ./hubs /app/hubs
COPY --from=proto /out/messages_pb2.py /app/messages_pb2.py
RUN chown -R 10001:10001 /app

USER hub
EXPOSE 5000/udp 5002/udp 5005/udp 5001/tcp 5010/tcp
CMD ["python", "-m", "hubs.main", "sensores"]

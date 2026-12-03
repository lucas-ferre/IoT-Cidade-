FROM python:3.11-slim AS proto
RUN python -m pip install --no-cache-dir "grpcio-tools>=1.70.0,<2.0" "protobuf>=6.30.0,<7.0"
WORKDIR /proto
COPY ./common/messages.proto ./messages.proto
RUN mkdir -p /out && python -m grpc_tools.protoc -I=. --python_out=/out ./messages.proto

FROM python:3.11-slim
WORKDIR /app

COPY ./client/requirements.txt ./client/requirements.txt
RUN python -m pip install --no-cache-dir --requirement ./client/requirements.txt \
    && python -m pip check \
    && useradd --system --uid 10007 --create-home dashboard

COPY ./client ./client
COPY --from=proto /out/messages_pb2.py ./client/messages_pb2.py
RUN chown -R 10007:10007 /app

WORKDIR /app/client
USER dashboard
EXPOSE 8501
CMD ["python", "entrypoint.py"]

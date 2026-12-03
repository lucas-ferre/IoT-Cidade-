FROM ubuntu:24.04

RUN apt-get update && apt-get install -y \
    lua5.4 \
    liblua5.4-dev \
    lua-posix \
    luarocks \
    build-essential \
    protobuf-compiler \
    && rm -rf /var/lib/apt/lists/*

RUN luarocks --lua-version=5.4 install lua-protobuf \
    && luarocks --lua-version=5.4 install luasocket \
    && useradd -m -u 10004 sensor

WORKDIR /app

COPY ./sensor_lua/sensor.lua .
COPY ./sensor_lua/lamp_metrics.lua ./sensor_lua/test_lamp_metrics.lua ./
RUN lua5.4 test_lamp_metrics.lua

COPY ./common/messages.proto .
RUN protoc --descriptor_set_out=messages.pb messages.proto \
    && chown -R 10004:10004 /app

USER sensor
RUN eval $(luarocks --lua-version=5.4 path) \
    && lua5.4 -e 'local socket = require("socket"); local pb = require("pb"); local sig = require("posix.signal"); assert(socket.udp and pb.loadfile("messages.pb") and sig.SIGTERM and sig.SIGINT)'
EXPOSE 5006
CMD ["sh", "-c", "eval $(luarocks --lua-version=5.4 path) && exec lua5.4 sensor.lua"]

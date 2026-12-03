FROM ubuntu:24.04

RUN apt-get update && apt-get install -y --no-install-recommends \
    lua5.4 \
    liblua5.4-dev \
    luarocks \
    build-essential \
    protobuf-compiler \
    && luarocks --lua-version=5.4 install lua-protobuf \
    && luarocks --lua-version=5.4 install luasocket \
    && luarocks --lua-version=5.4 install luaposix \
    && apt-get purge -y --auto-remove build-essential liblua5.4-dev \
    && rm -rf /var/lib/apt/lists/* \
    && useradd --system --uid 10004 --no-create-home sensor

WORKDIR /app

COPY ./sensor_lua/sensor.lua .
COPY ./sensor_lua/lamp_metrics.lua ./sensor_lua/test_lamp_metrics.lua ./
RUN lua5.4 test_lamp_metrics.lua

COPY ./common/messages.proto .
RUN protoc --descriptor_set_out=messages.pb messages.proto \
    && chown -R 10004:10004 /app

USER sensor
EXPOSE 5006
CMD ["sh", "-c", "eval $(luarocks --lua-version=5.4 path) && exec lua5.4 sensor.lua"]

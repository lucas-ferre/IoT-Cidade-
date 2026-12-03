FROM ubuntu:24.04 AS builder

RUN apt-get update && apt-get install -y --no-install-recommends \
    build-essential \
    libprotobuf-c-dev \
    protobuf-c-compiler \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /build

COPY ./sensor_c .
COPY ./common/messages.proto .

RUN protoc-c --c_out=. messages.proto
RUN gcc -std=c11 -Wall -Wextra -Werror test_aqi.c -lm -o test_aqi && ./test_aqi
RUN gcc -std=c11 -Wall -Wextra -Werror test_environment.c -lm -o test_environment && ./test_environment
RUN gcc -std=c11 -Wall -Wextra -Werror -O2 -o sensor_c sensor.c messages.pb-c.c -lprotobuf-c -lm -pthread

FROM ubuntu:24.04

RUN apt-get update && apt-get install -y --no-install-recommends \
    libprotobuf-c1 \
    && rm -rf /var/lib/apt/lists/* \
    && useradd --system --uid 10003 --no-create-home sensor

WORKDIR /app
COPY --from=builder --chown=10003:10003 /build/sensor_c /app/sensor_c

USER sensor
CMD ["/app/sensor_c"]

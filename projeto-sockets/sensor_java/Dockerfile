FROM eclipse-temurin:21-jdk AS builder

ARG PROTOBUF_JAVA_VERSION=3.25.5
ARG PROTOBUF_JAVA_SHA256=8540247fad9e06baefa8fb45eb313802d019f485f14300e0f9d6b556ed88e753

RUN apt-get update && apt-get install -y --no-install-recommends \
    ca-certificates \
    protobuf-compiler \
    wget \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /build

RUN wget -q "https://repo1.maven.org/maven2/com/google/protobuf/protobuf-java/${PROTOBUF_JAVA_VERSION}/protobuf-java-${PROTOBUF_JAVA_VERSION}.jar" -O protobuf.jar \
    && echo "${PROTOBUF_JAVA_SHA256}  protobuf.jar" | sha256sum -c -

COPY ./common ./common
COPY ./sensor_java/sensor.java .
COPY ./sensor_java/TrafficSample.java ./sensor_java/TrafficSampleTest.java ./
RUN javac TrafficSample.java TrafficSampleTest.java && java TrafficSampleTest

RUN protoc -I=./common --java_out=. ./common/messages.proto
RUN javac -cp protobuf.jar sensor.java TrafficSample.java smartcity/Messages.java

FROM eclipse-temurin:21-jre

RUN useradd --system --uid 10005 --no-create-home sensor

WORKDIR /app

COPY --from=builder --chown=10005:10005 /build/protobuf.jar .
COPY --from=builder --chown=10005:10005 /build/*.class .
COPY --from=builder --chown=10005:10005 /build/smartcity ./smartcity

USER sensor
EXPOSE 5003
CMD ["java", "-cp", ".:protobuf.jar", "sensor"]

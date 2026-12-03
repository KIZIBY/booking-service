# userver 3.3 из исходников, только нужные компоненты: core, postgresql, redis, rabbitmq.
# Готовые образы userver есть только под amd64, поэтому собираем сами: так образ
# нативный и на ARM, и бенчмарк не идёт через эмуляцию.
FROM ubuntu:24.04

ENV DEBIAN_FRONTEND=noninteractive

RUN apt-get update && apt-get install -y --no-install-recommends \
    ca-certificates curl git build-essential cmake ninja-build ccache pkg-config unzip \
    libabsl-dev libbenchmark-dev libboost-context1.83-dev libboost-coroutine1.83-dev \
    libboost-filesystem1.83-dev libboost-iostreams1.83-dev libboost-locale1.83-dev \
    libboost-program-options1.83-dev libboost-stacktrace1.83-dev libboost1.83-dev \
    libbz2-dev libc-ares-dev libcctz-dev libcrypto++-dev libcurl4-openssl-dev \
    libdouble-conversion-dev libev-dev liburing-dev libfmt-dev libgflags-dev libgmock-dev \
    libgtest-dev libhiredis-dev libidn11-dev libjemalloc-dev libkrb5-dev libldap2-dev \
    liblz4-dev liblzma-dev libnghttp2-dev libpq-dev libpugixml-dev libre2-dev \
    libsnappy-dev libssl-dev libxxhash-dev libyaml-cpp-dev libzstd-dev netbase \
    postgresql-server-dev-16 python3-dev python3-jinja2 python3-venv python3-yaml \
    python3-voluptuous ragel yasm zlib1g-dev

# Нужен кодогенератору userver.
RUN apt-get install -y --no-install-recommends clang-format

RUN git clone --depth 1 -b v4.3.18 https://github.com/CopernicaMarketingSoftware/AMQP-CPP.git /tmp/amqp \
 && cmake -S /tmp/amqp -B /tmp/amqp/build -G Ninja -DCMAKE_INSTALL_PREFIX=/usr \
      -DCMAKE_BUILD_TYPE=Release -DCMAKE_POLICY_VERSION_MINIMUM=3.5 \
 && cmake --build /tmp/amqp/build --target install \
 && rm -rf /tmp/amqp

RUN git clone --depth 1 -b v3.3 https://github.com/userver-framework/userver /tmp/userver \
 && cmake -S /tmp/userver -B /tmp/userver/build -G Ninja \
      -DCMAKE_BUILD_TYPE=Release \
      -DUSERVER_INSTALL=ON \
      -DUSERVER_BUILD_ALL_COMPONENTS=OFF \
      -DUSERVER_FEATURE_POSTGRESQL=ON \
      -DUSERVER_FEATURE_REDIS=ON \
      -DUSERVER_FEATURE_RABBITMQ=ON \
      -DUSERVER_FEATURE_MONGODB=OFF \
      -DUSERVER_FEATURE_GRPC=OFF \
      -DUSERVER_FEATURE_CLICKHOUSE=OFF \
      -DUSERVER_FEATURE_KAFKA=OFF \
      -DUSERVER_FEATURE_MYSQL=OFF \
      -DUSERVER_FEATURE_ROCKS=OFF \
      -DUSERVER_FEATURE_YDB=OFF \
      -DUSERVER_FEATURE_OTLP=OFF \
      -DUSERVER_FEATURE_SQLITE=OFF \
      -DUSERVER_FEATURE_ODBC=OFF \
      -DUSERVER_FEATURE_UTEST=OFF \
      -DUSERVER_FEATURE_TESTSUITE=OFF \
 && cmake --build /tmp/userver/build -j "$(nproc)" \
 && cmake --install /tmp/userver/build \
 && rm -rf /tmp/userver

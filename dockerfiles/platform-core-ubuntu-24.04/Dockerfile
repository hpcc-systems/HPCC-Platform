# syntax=docker/dockerfile:1.7

ARG BASE_IMAGE=ubuntu:24.04
FROM ${BASE_IMAGE} AS runtime
ARG TARGETARCH=amd64
ARG USE_CPPUNIT=1
ARG PKG_FILE

ENV DEBIAN_FRONTEND=noninteractive

RUN apt-get update \
    && apt-get install --no-install-recommends -y \
        clang \
        curl \
        default-jdk \
        dnsutils \
        elfutils \
        expect \
        g++ \
        gdb \
        git \
        git-lfs \
        jq \
        libjemalloc2 \
        locales \
        nano \
        openssh-client \
        openssh-server \
        psmisc \
        python3 \
        python3-dev \
        r-base-core \
        r-cran-inline \
        r-cran-rcpp \
        rsync \
        zip \
    && if [ "${USE_CPPUNIT}" = 1 ]; then apt-get install --no-install-recommends -y libcppunit-1.15-0; fi \
    && rm -rf /var/lib/apt/lists/*

RUN curl --fail --location \
        "https://storage.googleapis.com/kubernetes-release/release/v1.29.7/bin/linux/${TARGETARCH}/kubectl" \
        --output /usr/local/bin/kubectl \
    && chmod +x /usr/local/bin/kubectl \
    && locale-gen en_US.UTF-8

ENV LANG=en_US.UTF-8 \
    LANGUAGE=en_US:en \
    LC_ALL=en_US.UTF-8

RUN groupadd -g 10001 hpcc \
    && useradd -s /bin/bash -m -r -N -c "hpcc runtime User" -u 10000 -g hpcc hpcc \
    && passwd -l hpcc \
    && install -d -o hpcc -g hpcc \
        /var/lib/HPCCSystems \
        /var/log/HPCCSystems \
        /var/lock/HPCCSystems \
        /var/run/HPCCSystems

RUN test -n "${PKG_FILE}"
COPY ${PKG_FILE} /tmp/hpccsystems-platform.deb
RUN apt-get update \
    && apt-get install --no-install-recommends -y /tmp/hpccsystems-platform.deb \
    && rm -rf /var/lib/apt/lists/* /tmp/hpccsystems-platform.deb

FROM runtime AS runtime-python-audit
USER hpcc
RUN python_plugin="$(find /opt/HPCCSystems -type f -name 'libpy3embed.so' -print -quit)" \
    && test -n "${python_plugin}" \
    && result="$(printf '%s\n' \
        'IMPORT Python3;' \
        'STRING pythonVersion() := EMBED(Python3 : FOLD)' \
        '    import sys' \
        '    return "%d.%d" % sys.version_info[:2]' \
        'ENDEMBED;' \
        'pythonVersion();' \
        | LD_LIBRARY_PATH=/opt/HPCCSystems/lib /opt/HPCCSystems/bin/eclcc -Me -)" \
    && expected="$(python3 -c 'print(repr("3.12"))')" \
    && test "${result}" = "${expected}" \
    && touch /tmp/runtime-python-audit-passed

FROM runtime AS final
COPY --from=runtime-python-audit /tmp/runtime-python-audit-passed /tmp/runtime-python-audit-passed

USER hpcc
ENV PATH="/opt/HPCCSystems/bin:${PATH}" \
    HPCC_containerized=1
WORKDIR /var/lib/HPCCSystems

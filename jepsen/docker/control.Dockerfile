# Jepsen's control node: the JVM, Leiningen, the sidecar's runtime needs (libfaketime for
# clients with skewed clocks) and Jepsen's plotting tools. The suite and the sidecar binary are
# the checkout, mounted at /jepsen; ~/.m2 is a volume, so dependencies download once.
FROM debian:trixie-slim
RUN apt-get update && apt-get install -y --no-install-recommends \
      openjdk-21-jdk-headless leiningen openssh-client gnuplot-nox graphviz faketime \
      ca-certificates curl procps iputils-ping git \
    && rm -rf /var/lib/apt/lists/*
RUN ln -s "$(ls /usr/lib/*/faketime/libfaketime.so.1 | head -1)" /usr/local/lib/libfaketime.so.1
COPY id_rsa /root/.ssh/id_rsa
RUN chmod 700 /root/.ssh && chmod 600 /root/.ssh/id_rsa \
    && printf 'Host *\n  StrictHostKeyChecking no\n  UserKnownHostsFile /dev/null\n' > /root/.ssh/config
WORKDIR /jepsen
CMD ["sleep", "infinity"]

# A Leader0 node as Jepsen drives it: sshd for the control node, iptables for partitions,
# libfaketime for clock faults, LazyFS (built here from jepsen/docker/lazyfs, which run.sh
# clones at the commit jepsen.lazyfs pins, with the two libraries its CMake would fetch
# cloned beside it: the build needs no network) for losing un-fsynced writes, and both builds
# of leader0-node from this checkout (run.sh copies them in).
FROM debian:trixie-slim
RUN apt-get update && apt-get install -y --no-install-recommends \
      openssh-server iptables iproute2 iputils-ping procps psmisc sudo faketime \
      fuse3 libfuse3-4 libfuse3-dev g++ cmake make patch util-linux ca-certificates curl \
    && rm -rf /var/lib/apt/lists/*
COPY lazyfs /opt/jepsen/lazyfs
COPY lazyfs-deps /opt/jepsen/lazyfs-deps
# (statfs passed through to the backing directory: LazyFS 0.3.0 has none, and a volume of no
# size closes the node's write gate for good)
COPY lazyfs-statfs.patch /opt/jepsen/
RUN cd /opt/jepsen/lazyfs && patch -p1 < /opt/jepsen/lazyfs-statfs.patch
# (where LazyFS's own CMake looks for them: libpcache's build/_deps)
RUN cd /opt/jepsen/lazyfs/libs/libpcache && mkdir -p build/_deps && cd build \
    && cp -r /opt/jepsen/lazyfs-deps/toml _deps/toml-src \
    && cp -r /opt/jepsen/lazyfs-deps/spdlog _deps/spdlog-src \
    && cmake -DFETCHCONTENT_FULLY_DISCONNECTED=ON .. && cmake --build . \
    && cd /opt/jepsen/lazyfs/lazyfs && ./build.sh \
    && sed -i '/\s*user_allow_other/s/^#//g' /etc/fuse.conf
# (where jepsen.leader0.db starts the node under libfaketime, whatever the architecture)
RUN ln -s "$(ls /usr/lib/*/faketime/libfaketime.so.1 | head -1)" /usr/local/lib/libfaketime.so.1
RUN mkdir -p /run/sshd /root/.ssh && chmod 700 /root/.ssh \
    && sed -i 's/^#\?PermitRootLogin.*/PermitRootLogin prohibit-password/' /etc/ssh/sshd_config
COPY id_rsa.pub /root/.ssh/authorized_keys
COPY leader0-node-leader0 leader0-node-full /usr/local/bin/
EXPOSE 22 7000 9100
CMD ["/usr/sbin/sshd", "-D", "-e"]

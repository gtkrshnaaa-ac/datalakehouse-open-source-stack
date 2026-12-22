FROM chrislusf/seaweedfs:4.59

USER root
RUN mkdir -p /data /etc/seaweedfs \
    && chown -R seaweed:seaweed /data /etc/seaweedfs
USER seaweed

ARG BASE_IMAGE=redis:8.10
FROM ${BASE_IMAGE}

# Create config and data directories
RUN mkdir -p /etc/redis /data

# Startup scripts - configs generated at runtime based on PORT env vars
COPY entrypoint.sh /entrypoint.sh
COPY start-cluster.sh /start-cluster.sh
RUN chmod +x /entrypoint.sh /start-cluster.sh

# The container's first process is bash, which does not handle SIGTERM, and
# Linux drops a signal that a container's first process does not handle.  With
# SIGTERM, `docker stop` would wait out its whole timeout and then kill the
# container.  The nodes hold nothing worth saving, so kill it right away.
STOPSIGNAL SIGKILL

CMD ["/entrypoint.sh"]

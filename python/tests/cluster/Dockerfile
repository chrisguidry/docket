ARG BASE_IMAGE=redis:8.10
FROM ${BASE_IMAGE}

# Each node keeps its config and data here
RUN mkdir -p /data

# Startup scripts - configs generated at runtime based on PORT env vars
COPY entrypoint.sh /entrypoint.sh
COPY start-cluster.sh /start-cluster.sh
COPY own-cluster.sh /own-cluster.sh
RUN chmod +x /entrypoint.sh /start-cluster.sh /own-cluster.sh

# On the Redis images, the container's first process is bash, which does not
# handle SIGTERM, and Linux drops a SIGTERM that a container's first process
# does not handle.  `docker stop` would wait out its whole timeout and then
# send SIGKILL.  The nodes hold nothing worth saving, so send SIGKILL first.
STOPSIGNAL SIGKILL

CMD ["/entrypoint.sh"]

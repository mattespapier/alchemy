FROM alpine:3.20
RUN --mount=type=cache,id=apk,target=/var/cache/apk \
    --mount=type=cache,target=/root/.cache \
    echo "alchemy cache mount marker $((40 + 2))" | tee /root/.cache/marker
CMD ["sleep", "infinity"]

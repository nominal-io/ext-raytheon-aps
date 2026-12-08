FROM python:3.12-slim

LABEL org.opencontainers.image.title="nominal-bridge" \
      org.opencontainers.image.description="Config-driven bridge that streams mission-system and sensor data into Nominal"

ENV PYTHONUNBUFFERED=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1 \
    BRIDGE_CONFIG=/config/bridge.yaml

# GStreamer for live video into Nominal (video_stream source, udp_frames `video:`).
# Build with --build-arg WITH_VIDEO=0 for a smaller image without it.
ARG WITH_VIDEO=1
RUN if [ "$WITH_VIDEO" = "1" ]; then \
      apt-get update && apt-get install -y --no-install-recommends \
        gstreamer1.0-plugins-base gstreamer1.0-plugins-good gstreamer1.0-plugins-bad \
        gstreamer1.0-plugins-ugly gstreamer1.0-libav gstreamer1.0-nice \
      && rm -rf /var/lib/apt/lists/*; \
    fi

WORKDIR /src
COPY pyproject.toml ./
COPY nominal_bridge ./nominal_bridge
# install, then generate the Couloir gRPC stubs into the installed package
RUN if [ "$WITH_VIDEO" = "1" ]; then pip install --no-cache-dir ".[video]"; \
    else pip install --no-cache-dir .; fi \
 && cd / && python -c "from nominal_bridge.sources.squall import load_proto; load_proto()" \
 && rm -rf /src

# /config/bridge.yaml  the bridge config (mount yours here)
# /plugins             optional *.py plugins, imported at start-up
# /capture             raw recordings; mount a volume to keep them
RUN mkdir -p /config /plugins /capture
VOLUME ["/capture"]
WORKDIR /

ENTRYPOINT ["nominal-bridge"]
CMD ["run"]

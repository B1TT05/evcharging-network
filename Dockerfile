# syntax=docker/dockerfile:1
# Imagen única para todos los componentes: el comando elige cuál arrancar
#   docker run evcharging central | registry | engine | monitor | driver | weather

FROM python:3.13-slim AS build
WORKDIR /src
RUN pip install --no-cache-dir --upgrade pip build
COPY pyproject.toml README.md LICENSE ./
COPY src ./src
RUN python -m build --wheel --outdir /dist

FROM python:3.13-slim
LABEL org.opencontainers.image.title="EVCharging Network" \
      org.opencontainers.image.description="Plataforma distribuida de gestión de puntos de recarga" \
      org.opencontainers.image.licenses="MIT"
ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    EVC_STATE_DIR=/var/lib/evcharging \
    EVC_AUDIT_LOG_PATH=/var/lib/evcharging/audit.jsonl
COPY --from=build /dist/*.whl /tmp/
RUN pip install --no-cache-dir /tmp/*.whl && rm /tmp/*.whl \
    && useradd --system --uid 10001 --home /var/lib/evcharging --create-home evc \
    && mkdir -p /etc/evcharging/secrets /etc/evcharging/certs \
    && chown -R evc /etc/evcharging
USER evc
WORKDIR /var/lib/evcharging
ENTRYPOINT ["evcharging"]
CMD ["--help"]

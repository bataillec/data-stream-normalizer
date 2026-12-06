# The distribution is built by `mise run stage` (CI does it before this step): the image only packages it.
FROM eclipse-temurin:25-jre
WORKDIR /app
COPY --chmod=755 dist ./
RUN useradd --system --no-create-home app
USER app
# HTTP ingest (HTTP_PORT, off unless HTTP_ENABLED=true)
EXPOSE 8081
ENTRYPOINT ["./bin/data-stream-normalizer"]

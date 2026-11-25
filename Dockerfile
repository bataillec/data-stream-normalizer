# The distribution is built by `sbt app/stage` (CI does it before this step): the image only packages it.
FROM eclipse-temurin:25-jre
WORKDIR /app
COPY --chmod=755 app/target/universal/stage ./
RUN useradd --system --no-create-home app
USER app
ENTRYPOINT ["./bin/data-stream-normalizer"]

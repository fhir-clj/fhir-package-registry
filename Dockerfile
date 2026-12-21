FROM clojure:tools-deps AS builder

WORKDIR /app

# Release assets are named x64/arm64, not Debian's amd64/arm64. -f makes a missing
# asset fail the build instead of saving the 404 page as the binary.
ARG TAILWIND_VERSION=v4.3.5
RUN apt-get update && apt-get install -y curl \
    && case "$(dpkg --print-architecture)" in amd64) arch=x64 ;; arm64) arch=arm64 ;; *) exit 1 ;; esac \
    && curl -fsSLo /usr/local/bin/tailwindcss \
      "https://github.com/tailwindlabs/tailwindcss/releases/download/${TAILWIND_VERSION}/tailwindcss-linux-${arch}" \
    && chmod +x /usr/local/bin/tailwindcss \
    && tailwindcss --help | head -1

COPY . .

RUN --mount=target=/root/.m2,type=cache,sharing=locked \
    clojure -T:build uber


FROM bellsoft/liberica-openjre-alpine-musl:24

COPY --from=builder /app/target/fhir-registry.jar /app/fhir-registry.jar

ENTRYPOINT ["java", "-jar", "/app/fhir-registry.jar"]

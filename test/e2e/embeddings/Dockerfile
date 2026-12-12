# The fake embeddings endpoint of the end-to-end tests.
# Build from the repository root: docker build -f test/e2e/embeddings/Dockerfile -t zobik-embeddings:e2e .
FROM golang:1.27.5@sha256:69a66737734b5ce5a8fd0d5f4a6f2cfa052d4c5771d9617947b0603680551deb AS build
WORKDIR /src
# Only what the endpoint is built from, so an edit elsewhere keeps the cache.
COPY go.mod go.sum ./
COPY internal/embedding/embeddingtest internal/embedding/embeddingtest
COPY test/e2e/embeddings test/e2e/embeddings
RUN CGO_ENABLED=0 go build -trimpath -o /embeddings ./test/e2e/embeddings

FROM scratch
COPY --from=build /embeddings /embeddings
ENTRYPOINT ["/embeddings"]

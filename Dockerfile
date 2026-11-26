# One Dockerfile for all three services (DRY): pick one with --build-arg SERVICE=booking
FROM golang:1.23-alpine AS build
ARG SERVICE
WORKDIR /src
COPY . .
# `go mod tidy` resolves and verifies every dependency (writes go.sum), then build a static binary.
RUN go mod tidy && CGO_ENABLED=0 go build -ldflags "-s -w" -o /out/app ./services/${SERVICE}/cmd

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /out/app /app
USER nonroot:nonroot
ENTRYPOINT ["/app"]

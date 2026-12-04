FROM golang:1.23-alpine AS build
WORKDIR /src
COPY go.mod ./
RUN go mod download
COPY main.go ./
RUN go mod tidy && CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/connection-tester .
FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /out/connection-tester /connection-tester
EXPOSE 8080
USER nonroot:nonroot
ENTRYPOINT ["/connection-tester"]

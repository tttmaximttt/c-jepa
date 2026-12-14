FROM golang:1.26-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY *.go ./
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/cjepa-service .

FROM gcr.io/distroless/static-debian12
COPY --from=build /out/cjepa-service /cjepa-service
EXPOSE 8080
ENTRYPOINT ["/cjepa-service"]

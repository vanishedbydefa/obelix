FROM golang:1.26.5-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -o /out/obelixd ./cmd/obelixd

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /out/obelixd /obelixd
ENTRYPOINT ["/obelixd"]

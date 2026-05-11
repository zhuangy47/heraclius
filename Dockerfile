FROM golang:1.25-alpine AS builder

RUN apk add --no-cache git make

WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download

COPY . .
RUN make heraclius

FROM alpine:3.19
RUN apk add --no-cache ca-certificates
COPY --from=builder /src/bin/heraclius /usr/local/bin/heraclius

EXPOSE 9000
VOLUME ["/data"]

ENTRYPOINT ["heraclius"]
CMD ["-config", "/data/config.json"]

FROM golang:1.26 AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -o /out/ ./cmd/...

# One image, every binary; each pod picks its command.
FROM gcr.io/distroless/static-debian12
COPY --from=build /out/ /usr/local/bin/

FROM golang:1.27 AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /enron ./cmd/enron

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /enron /enron
EXPOSE 8080
ENTRYPOINT ["/enron"]

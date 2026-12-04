FROM golang:1.26.0 AS stage1
RUN apt-get update && apt-get install -y ca-certificates
WORKDIR /app
COPY go.mod go.sum ./
RUN go mod download
COPY common/ common/
COPY vector/ vector/
RUN cd vector && CGO_ENABLED=0 GOOS=linux go build -o /vector .

FROM scratch
COPY --from=stage1 /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/
COPY --from=stage1 /vector /vector
EXPOSE 50051
CMD ["/vector"]

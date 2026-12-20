FROM golang:1.26 AS build
WORKDIR /src
COPY client.go server.go ./
RUN CGO_ENABLED=0 go build -trimpath -o /client client.go && CGO_ENABLED=0 go build -trimpath -o /server server.go

FROM python:3.13-slim
WORKDIR /app
COPY --from=build /client /server ./
COPY probe.py runner.py ./
USER 65534:65534
CMD ["/app/server"]

FROM golang:1.27 AS builder
WORKDIR /app
COPY . .
RUN sed -i 's/\r$//' scripts/build-application.sh && sh scripts/build-application.sh

FROM alpine
COPY --from=builder /app/ordersystem /ordersystem
ENTRYPOINT ["/ordersystem"]
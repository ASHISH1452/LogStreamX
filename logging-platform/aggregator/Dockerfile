FROM golang:1.23

WORKDIR /app
COPY . .

RUN go mod tidy && go mod download
RUN go build -o aggregator .

EXPOSE 3000
CMD ["./aggregator"]


package main

import (
    "bytes"
    "context"
    "encoding/json"
    "fmt"
    "log"
    "os"
    "time"

    "github.com/nats-io/nats.go"
    "github.com/minio/minio-go/v7"
    "github.com/minio/minio-go/v7/pkg/credentials"
)

var (
    js     nats.JetStreamContext
    minioC *minio.Client
)

func main() {
    // -------------------------
    // 1) CONNECT TO NATS JS
    // -------------------------
    natsURL := "nats://nats:4222"
    nc, err := nats.Connect(natsURL)
    if err != nil {
        log.Fatalf("Failed to connect to NATS: %v", err)
    }
    js, err = nc.JetStream()
    if err != nil {
        log.Fatalf("Failed to init JetStream: %v", err)
    }
    log.Println("Connected to NATS + JetStream")

    // -------------------------
    // 2) CONNECT TO MINIO (S3)
    // -------------------------
    endpoint := os.Getenv("MINIO_ENDPOINT")
    if endpoint == "" {
        endpoint = "minio:9000"
    }

    minioC, err = minio.New(endpoint, &minio.Options{
        Creds:  credentials.NewStaticV4("admin", "admin123", ""),
        Secure: false,
    })
    if err != nil {
        log.Fatalf("Failed to connect MinIO: %v", err)
    }

    bucket := "hot-logs"
    exists, err := minioC.BucketExists(context.Background(), bucket)
    if err != nil || !exists {
        log.Fatalf("Bucket '%s' does not exist. Error=%v", bucket, err)
    }
    log.Println("Connected to MinIO bucket:", bucket)

    // -------------------------
    // 3) SUBSCRIBE TO NATS STREAM
    // -------------------------
    _, err = js.Subscribe("logs.stream", handleMessage)
    if err != nil {
        log.Fatalf("Failed to subscribe JetStream: %v", err)
    }

    log.Println("Aggregator ready. Listening for logs...")
    select {}
}

// ------------------------------------------
// EVERY log from NATS will come here
// ------------------------------------------
func handleMessage(m *nats.Msg) {
    var payload map[string]interface{}
    json.Unmarshal(m.Data, &payload)

    ts := time.Now()

    // S3 path → hot-logs/year/month/day/<time>.json
    objectName := fmt.Sprintf(
        "hot-logs/%d/%02d/%02d/%d.json",
        ts.Year(),
        ts.Month(),
        ts.Day(),
        ts.UnixNano(),
    )

    _, err := minioC.PutObject(
        context.Background(),
        "hot-logs",
        objectName,
        bytes.NewReader(m.Data),
        int64(len(m.Data)),
        minio.PutObjectOptions{ContentType: "application/json"},
    )

    if err != nil {
        log.Println("MinIO upload failed:", err)
        return
    }

    log.Println("Uploaded:", objectName)

    m.Ack() // Acknowledge JetStream
}


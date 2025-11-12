# Go UDP Data & File Pipeline


* **Sender:** Reads a file, chunks it, and sends it as UDP packets. It also sends basic telemetry packets.
* **Receiver:** A simple, high-speed UDP server that listens for packets and writes them to a `data/raw/` directory as fast as possible.
* **Processor:** A "serverless" style service that watches the `data/raw/` directory. When a new packet-file appears, it processes it, reassembles file chunks, and saves the final, complete file.

## 🚀 Features

* **Telemetry:** Sends simple `GeoData` and `TimeSeriesData` in a `TelemetryPacket`.
* **File Transfer:** Can send any file (images, videos, text) by breaking it into 4KB chunks.
* **Reassembly:** The `processor` reassembles the file chunks in the correct order.
* **Decoupled:** The `receiver` and `processor` are completely separate, which is a robust pattern that mimics a real-world AWS S3/Lambda architecture.

---

## 🛠️ Setup Instructions

Follow these steps to get the project running.

### 1. Prerequisites: Install Go

You must have Go (version 1.18 or later) installed on your system.

* **Install Go:** [go.dev/doc/install](https://go.dev/doc/install)

### 2. Prerequisites: Install `protoc`

`protoc` is the Protocol Buffer compiler.

* **macOS (Homebrew):**
    ```bash
    brew install protobuf
    ```
* **Linux (apt):**
    ```bash
    sudo apt update
    sudo apt install -y protobuf-compiler
    ```
* **Windows (Winget):**
    ```bash
    winget install Google.ProtocolBuffers
    ```
* **Manual Install:** Download the binary from the [Protobuf GitHub Releases](https://github.com/protocolbuffers/protobuf/releases).

Verify your installation:

```bash 
protoc --version
```

Run this in terminal : 


```bash
go install google.golang.org/protobuf/cmd/protoc-gen-go@latest
```

---

## Running the Repo

### 1. Clone your repository (replace with your URL)

```bash
git clone [https://github.com/your-username/udp-local-pipeline.git](https://github.com/your-username/udp-local-pipeline.git)

cd udp-local-pipeline
```

### 2. Compile the .proto file

This reads proto/packet.proto and generates proto/packet.pb.go

```bash
protoc --go_out=. --go_opt=paths=source_relative proto/packet.proto
```

### 3. Get Go dependencies

This reads your go.mod file and downloads the required libraries

```bash
go mod tidy
```

### 4. Just run the files in `cmd/` in different terminals.
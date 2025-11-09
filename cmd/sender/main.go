package main

import (
	"crypto/rand"
	"fmt"
	"io"
	"log"
	"net"
	"os"
	"path/filepath"
	"time"

	pb "my-pipeline/proto" // <-- Use your module name

	"google.golang.org/protobuf/proto"
)

const (
	SERVER_ADDR = "127.0.0.1:8080"
	// 4096 - ~100 bytes for Protobuf/UDP overhead
	CHUNK_SIZE = 4000
)

func generateRandomBytes(size int) []byte {
	b := make([]byte, size)
	_, _ = rand.Read(b)
	return b
}

func sendFile(conn net.Conn, filePath string) error {
	file, err := os.Open(filePath)
	if err != nil {
		return fmt.Errorf("could not open file: %v", err)
	}
	defer file.Close()

	fileInfo, _ := file.Stat()
	fileSize := fileInfo.Size()
	fileName := filepath.Base(filePath)

	// Calculate total chunks
	totalChunks := int32(fileSize / CHUNK_SIZE)
	if fileSize%CHUNK_SIZE != 0 {
		totalChunks++
	}

	log.Printf("Sending file '%s' (%d bytes) in %d chunks...", fileName, fileSize, totalChunks)

	buffer := make([]byte, CHUNK_SIZE)
	for i := int32(1); i <= totalChunks; i++ {
		bytesRead, err := file.Read(buffer)
		if err == io.EOF {
			break
		}
		if err != nil {
			return fmt.Errorf("error reading file chunk: %v", err)
		}

		chunkPacket := &pb.FileChunkPacket{
			FileName:    fileName,
			ChunkNumber: i,
			TotalChunks: totalChunks,
			Data:        buffer[:bytesRead],
		}

		udpPacket := &pb.UdpPacket{
			Payload: &pb.UdpPacket_FileChunk{
				FileChunk: chunkPacket,
			},
		}

		data, err := proto.Marshal(udpPacket)
		if err != nil {
			log.Printf("Failed to marshal chunk %d: %v", i, err)
			continue
		}

		_, err = conn.Write(data)
		if err != nil {
			log.Printf("Failed to send chunk %d: %v", i, err)
		}

		// *** THIS IS THE MOST IMPORTANT FIX ***
		// Your 3210-packet file WILL fail with packet loss
		// if this value is too low. 50ms is safe.
		time.Sleep(50 * time.Millisecond)

		if i%100 == 0 { // Log progress every 100 packets
			log.Printf("Sent chunk %d/%d for %s", i, totalChunks, fileName)
		}
	}
	log.Printf("Finished sending file %s", fileName)
	return nil
}

func sendTelemetry(conn net.Conn) {
	telemetryPacket := &pb.TelemetryPacket{
		TsData: &pb.TimeSeriesData{
			Timestamp: time.Now().Unix(),
			Value:     float64(time.Now().Second()),
		},
		GeoData: &pb.GeoData{
			Latitude:  12.9716,
			Longitude: 77.5946,
		},
		ExtraInfo: generateRandomBytes(32),
	}

	udpPacket := &pb.UdpPacket{
		Payload: &pb.UdpPacket_Telemetry{
			Telemetry: telemetryPacket,
		},
	}

	data, err := proto.Marshal(udpPacket)
	if err != nil {
		log.Printf("Failed to marshal telemetry: %v", err)
		return
	}

	_, err = conn.Write(data)
	if err != nil {
		log.Printf("Failed to send telemetry: %v", err)
	}
	log.Printf("Sent telemetry packet (%d bytes)", len(data))
}

func main() {
	conn, err := net.Dial("udp", SERVER_ADDR)
	if err != nil {
		log.Fatalf("Failed to connect to server: %v", err)
	}
	defer conn.Close()

	log.Printf("Connected to server %s...", SERVER_ADDR)

	// Make sure you have a file at this path!
	err = sendFile(conn, "files_to_send/test_image.jpg")
	if err != nil {
		log.Printf("Error sending file: %v", err)
	}

	time.Sleep(2 * time.Second) // Wait a bit

	for {
		sendTelemetry(conn)
		time.Sleep(2 * time.Second)
	}
}

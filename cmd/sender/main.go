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

	"github.com/google/uuid"
	"google.golang.org/protobuf/proto"
)

const (
	SERVER_ADDR       = "127.0.0.1:8080"
	CHUNK_SIZE        = 4000
	FILES_TO_SEND_DIR = "files_to_send"
	// CRITICAL: 50ms is a safe delay for 3000+ packets.
	// Lower this (e.g., 20ms) for more speed, but risk packet loss.
	DELAY_PER_PACKET = 50 * time.Millisecond
)

// sendFile now generates a unique ID and sends one file.
func sendFile(conn net.Conn, filePath string) error {
	file, err := os.Open(filePath)
	if err != nil {
		return fmt.Errorf("could not open file: %v", err)
	}
	defer file.Close()

	fileInfo, _ := file.Stat()
	fileSize := fileInfo.Size()
	fileName := filepath.Base(filePath)

	// *** NEW: Generate a Unique ID for this file transfer ***
	fileID := uuid.New().String()

	totalChunks := int32(fileSize / CHUNK_SIZE)
	if fileSize%CHUNK_SIZE != 0 {
		totalChunks++
	}

	log.Printf("Sending file '%s' (ID: %s) in %d chunks...", fileName, fileID, totalChunks)

	buffer := make([]byte, CHUNK_SIZE)
	for i := int32(1); i <= totalChunks; i++ {
		bytesRead, err := file.Read(buffer)
		if err == io.EOF {
			break
		}
		if err != nil {
			return fmt.Errorf("error reading file chunk: %v", err)
		}

		// *** NEW: Use the updated FileChunkPacket structure ***
		chunkPacket := &pb.FileChunkPacket{
			FileId:      fileID,   // Add the unique ID
			FileName:    fileName, // Add the original name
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

		time.Sleep(DELAY_PER_PACKET)

		if i%100 == 0 { // Log progress
			log.Printf("Sent chunk %d/%d for %s (ID: %s)", i, totalChunks, fileName, fileID)
		}
	}
	log.Printf("Finished sending file %s (ID: %s)", fileName, fileID)
	return nil
}

// sendTelemetry is unchanged
func sendTelemetry(conn net.Conn) {
	// ... (This function is identical to the previous version) ...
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

// generateRandomBytes is unchanged
func generateRandomBytes(size int) []byte {
	b := make([]byte, size)
	_, _ = rand.Read(b)
	return b
}

// *** NEW: main() now scans the directory ***
func main() {
	conn, err := net.Dial("udp", SERVER_ADDR)
	if err != nil {
		log.Fatalf("Failed to connect to server: %v", err)
	}
	defer conn.Close()
	log.Printf("Connected to server %s...", SERVER_ADDR)

	// Scan the directory
	files, err := os.ReadDir(FILES_TO_SEND_DIR)
	if err != nil {
		log.Fatalf("Failed to read directory %s: %v", FILES_TO_SEND_DIR, err)
	}

	log.Printf("Found %d files to send...", len(files))

	// Loop over all files and send them one by one
	for _, file := range files {
		if file.IsDir() {
			continue // Skip directories
		}

		filePath := filepath.Join(FILES_TO_SEND_DIR, file.Name())
		err := sendFile(conn, filePath)
		if err != nil {
			log.Printf("Error sending file %s: %v", filePath, err)
		}
		time.Sleep(1 * time.Second) // Pause between files
	}

	log.Println("All files sent. Switching to telemetry mode.")

	// Now send telemetry
	for {
		sendTelemetry(conn)
		time.Sleep(2 * time.Second)
	}
}

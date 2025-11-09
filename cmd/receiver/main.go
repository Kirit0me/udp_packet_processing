package main

import (
	"fmt"
	"log"
	"net"
	"os"
	"time"

	"github.com/google/uuid"
)

const (
	UDP_PORT        = ":8080"
	MAX_PACKET_SIZE = 4096
	RAW_DIR         = "data/raw" // Save location
)

func main() {
	// Create raw dir if it doesn't exist
	os.MkdirAll(RAW_DIR, 0755)

	addr, err := net.ResolveUDPAddr("udp", UDP_PORT)
	if err != nil {
		log.Fatalf("Failed to resolve UDP address: %v", err)
	}

	conn, err := net.ListenUDP("udp", addr)
	if err != nil {
		log.Fatalf("Failed to listen on UDP port: %v", err)
	}
	defer conn.Close()

	log.Printf("UDP server listening on %s", UDP_PORT)
	log.Printf("Writing raw packets to %s/", RAW_DIR)

	buffer := make([]byte, MAX_PACKET_SIZE)

	for {
		// Read a packet
		n, _, err := conn.ReadFromUDP(buffer)
		if err != nil {
			log.Printf("Error reading from UDP: %v", err)
			continue
		}

		// Copy the data
		packetData := make([]byte, n)
		copy(packetData, buffer[:n])

		// Generate a unique filename
		filename := fmt.Sprintf("%s/%s-%s.bin",
			RAW_DIR,
			time.Now().UTC().Format("20060102150405.000000"), // Added microseconds
			uuid.New().String(),
		)

		// Write the raw bytes to the file
		err = os.WriteFile(filename, packetData, 0644)
		if err != nil {
			log.Printf("Failed to write raw file: %v", err)
			continue
		}
		// This log is helpful to see packets arriving
		log.Printf("Received %d bytes, saved raw packet to %s", n, filename)
	}
}

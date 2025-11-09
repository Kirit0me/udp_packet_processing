package main

import (
	"fmt"
	"log"
	"os"
	"path/filepath"
	"sort"
	"strconv"

	pb "my-pipeline/proto" // <-- Use your module name

	"github.com/fsnotify/fsnotify"
	"google.golang.org/protobuf/proto"
)

const (
	RAW_DIR         = "data/raw"
	PROCESSED_DIR   = "data/processed"
	REASSEMBLY_DIR  = "data/reassembly"
	FINAL_FILES_DIR = "data/final_files"
)

// processFile reads, processes, and moves a single file.
func processFile(filePath string) {
	log.Printf("Processing file: %s", filePath)

	data, err := os.ReadFile(filePath)
	if err != nil {
		// This can happen if the file was already processed by a stray event.
		// It's safe to just ignore it.
		log.Printf("Could not read file %s (may be gone): %v", filePath, err)
		return
	}

	// Move file to processed directory
	newPath := filepath.Join(PROCESSED_DIR, filepath.Base(filePath))
	err = os.Rename(filePath, newPath)
	if err != nil {
		log.Printf("Failed to move file %s to processed: %v", filePath, err)
		return
	}

	// Now, process the data
	packet := &pb.UdpPacket{}
	if err := proto.Unmarshal(data, packet); err != nil {
		log.Printf("Failed to unmarshal packet %s: %v", newPath, err)
		return
	}

	// Route to the correct handler
	switch p := packet.Payload.(type) {
	case *pb.UdpPacket_Telemetry:
		handleTelemetryPacket(p.Telemetry)
	case *pb.UdpPacket_FileChunk:
		handleFileChunkPacket(p.FileChunk)
	default:
		log.Println("Received an unknown or empty packet type")
	}
}

// handleTelemetryPacket logs telemetry data
func handleTelemetryPacket(tel *pb.TelemetryPacket) {
	if tel.TsData != nil && tel.GeoData != nil {
		log.Printf("[Telemetry] T=%d, V=%.2f, Lat=%.6f, Lon=%.6f, Extra=%d bytes",
			tel.TsData.Timestamp,
			tel.TsData.Value,
			tel.GeoData.Latitude,
			tel.GeoData.Longitude,
			len(tel.ExtraInfo),
		)
	} else {
		log.Println("[Telemetry] Malformed packet")
	}
}

// handleFileChunkPacket saves a chunk and checks if reassembly is possible
func handleFileChunkPacket(chunk *pb.FileChunkPacket) {
	// This is the log you were missing.
	log.Printf("[FileChunk] Got chunk %d/%d for %s", chunk.ChunkNumber, chunk.TotalChunks, chunk.FileName)

	// Create a dedicated directory for this file's chunks
	fileReassemblyDir := filepath.Join(REASSEMBLY_DIR, chunk.FileName)
	if err := os.MkdirAll(fileReassemblyDir, 0755); err != nil {
		log.Printf("Failed to create reassembly dir: %v", err)
		return
	}

	// Save the chunk data, named by its number
	chunkPath := filepath.Join(fileReassemblyDir, fmt.Sprintf("%d.chunk", chunk.ChunkNumber))
	if err := os.WriteFile(chunkPath, chunk.Data, 0644); err != nil {
		log.Printf("Failed to write chunk: %v", err)
		return
	}

	// After saving, check if we have all the chunks
	attemptReassembly(fileReassemblyDir, chunk.FileName, int(chunk.TotalChunks))
}

// attemptReassembly checks a reassembly folder and builds the final file
func attemptReassembly(dir, fileName string, totalChunks int) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		log.Printf("Could not read reassembly dir %s: %v", dir, err)
		return
	}

	// Check if we have the right number of chunks
	if len(entries) != totalChunks {
		// Not ready yet. This is normal.
		return
	}

	// --- WE HAVE ALL THE CHUNKS! ---
	log.Printf("All %d chunks received for %s! Reassembling...", totalChunks, fileName)

	// Sort them numerically (1, 2, ... 10, 11)
	var chunkPaths []int
	for _, entry := range entries {
		name := entry.Name()
		numStr := name[:len(name)-len(filepath.Ext(name))]
		num, _ := strconv.Atoi(numStr)
		chunkPaths = append(chunkPaths, num)
	}
	sort.Ints(chunkPaths)

	// Create the final file
	finalPath := filepath.Join(FINAL_FILES_DIR, fileName)
	finalFile, err := os.Create(finalPath)
	if err != nil {
		log.Printf("Failed to create final file %s: %v", finalPath, err)
		return
	}
	defer finalFile.Close()

	// Loop from 1 to totalChunks, read, and append
	for _, chunkNum := range chunkPaths {
		chunkPath := filepath.Join(dir, fmt.Sprintf("%d.chunk", chunkNum))
		chunkData, err := os.ReadFile(chunkPath)
		if err != nil {
			log.Printf("FATAL: Could not read chunk %s for reassembly: %v", chunkPath, err)
			finalFile.Close()
			os.Remove(finalPath) // Delete corrupt file
			return
		}

		_, err = finalFile.Write(chunkData)
		if err != nil {
			log.Printf("FATAL: Could not write to final file: %v", err)
			return
		}
	}

	log.Printf("✅ Successfully reassembled file: %s", finalPath)

	// Clean up the temporary reassembly directory
	os.RemoveAll(dir)
}

// --- Main Watcher Loop (Simplified) ---
func main() {
	// Create all our directories on startup
	os.MkdirAll(RAW_DIR, 0755)
	os.MkdirAll(PROCESSED_DIR, 0755)
	os.MkdirAll(REASSEMBLY_DIR, 0755)
	os.MkdirAll(FINAL_FILES_DIR, 0755)

	watcher, err := fsnotify.NewWatcher()
	if err != nil {
		log.Fatal(err)
	}
	defer watcher.Close()

	// This is the simplified loop. No extra goroutines, no mutex.
	go func() {
		for {
			select {
			case event, ok := <-watcher.Events:
				if !ok {
					return
				}
				// We ONLY act on the Create event.
				// This is the cleanest way.
				if event.Op&fsnotify.Create == fsnotify.Create {
					// Process the file directly.
					// We don't need to worry about Write events,
					// because processFile() will move the file,
					// making subsequent events fail (which is fine).
					processFile(event.Name)
				}
			case err, ok := <-watcher.Errors:
				if !ok {
					return
				}
				log.Println("Watcher error:", err)
			}
		}
	}()

	// Add the raw directory to the watcher
	err = watcher.Add(RAW_DIR)
	if err != nil {
		log.Fatal(err)
	}

	log.Println("Processor started, watching", RAW_DIR)
	// Block main goroutine forever
	<-make(chan struct{})
}

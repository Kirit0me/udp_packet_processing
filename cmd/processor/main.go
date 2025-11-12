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

// processFile is unchanged from our last good version
func processFile(filePath string) {
	log.Printf("Processing file: %s", filePath)

	data, err := os.ReadFile(filePath)
	if err != nil {
		log.Printf("Could not read file %s (may be gone): %v", filePath, err)
		return
	}

	newPath := filepath.Join(PROCESSED_DIR, filepath.Base(filePath))
	err = os.Rename(filePath, newPath)
	if err != nil {
		log.Printf("Failed to move file %s to processed: %v", filePath, err)
		return
	}

	packet := &pb.UdpPacket{}
	if err := proto.Unmarshal(data, packet); err != nil {
		log.Printf("Failed to unmarshal packet %s: %v", newPath, err)
		return
	}

	switch p := packet.Payload.(type) {
	case *pb.UdpPacket_Telemetry:
		handleTelemetryPacket(p.Telemetry)
	case *pb.UdpPacket_FileChunk:
		handleFileChunkPacket(p.FileChunk) // This function is updated below
	default:
		log.Println("Received an unknown or empty packet type")
	}
}

// handleTelemetryPacket is unchanged
func handleTelemetryPacket(tel *pb.TelemetryPacket) {
	// ... (This function is identical to the previous version) ...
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

// *** UPDATED: handleFileChunkPacket now uses FileId ***
func handleFileChunkPacket(chunk *pb.FileChunkPacket) {
	log.Printf("[FileChunk] Got chunk %d/%d for %s (ID: %s)",
		chunk.ChunkNumber,
		chunk.TotalChunks,
		chunk.FileName,
		chunk.FileId,
	)

	// *** NEW: Reassembly dir is based on the unique FileId ***
	fileReassemblyDir := filepath.Join(REASSEMBLY_DIR, chunk.FileId)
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

	// After saving, check if we have all the chunks.
	// We pass the FileId-based dir, but the original FileName for the final step.
	attemptReassembly(fileReassemblyDir, chunk.FileName, int(chunk.TotalChunks))
}

// attemptReassembly is unchanged. It's already generic enough to work.
func attemptReassembly(dir, fileName string, totalChunks int) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		log.Printf("Could not read reassembly dir %s: %v", dir, err)
		return
	}

	if len(entries) != totalChunks {
		return // Not ready yet
	}

	log.Printf("All %d chunks received for %s! Reassembling...", totalChunks, fileName)

	var chunkPaths []int
	for _, entry := range entries {
		name := entry.Name()
		numStr := name[:len(name)-len(filepath.Ext(name))]
		num, _ := strconv.Atoi(numStr)
		chunkPaths = append(chunkPaths, num)
	}
	sort.Ints(chunkPaths)

	// *** Final file is saved with its original name ***
	finalPath := filepath.Join(FINAL_FILES_DIR, fileName)
	finalFile, err := os.Create(finalPath)
	if err != nil {
		log.Printf("Failed to create final file %s: %v", finalPath, err)
		return
	}
	defer finalFile.Close()

	for _, chunkNum := range chunkPaths {
		chunkPath := filepath.Join(dir, fmt.Sprintf("%d.chunk", chunkNum))
		chunkData, err := os.ReadFile(chunkPath)
		if err != nil {
			log.Printf("FATAL: Could not read chunk %s: %v", chunkPath, err)
			finalFile.Close()
			os.Remove(finalPath)
			return
		}

		_, err = finalFile.Write(chunkData)
		if err != nil {
			log.Printf("FATAL: Could not write to final file: %v", err)
			return
		}
	}

	log.Printf("✅ Successfully reassembled file: %s", finalPath)

	// Clean up the temporary reassembly directory (which was named after the FileId)
	os.RemoveAll(dir)
}

// main() watcher loop is unchanged from our last good version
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

	go func() {
		for {
			select {
			case event, ok := <-watcher.Events:
				if !ok {
					return
				}
				if event.Op&fsnotify.Create == fsnotify.Create {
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

	err = watcher.Add(RAW_DIR)
	if err != nil {
		log.Fatal(err)
	}

	log.Println("Processor started, watching", RAW_DIR)
	<-make(chan struct{})
}

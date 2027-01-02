package main

import (
	"context"
	"log"
	"os"

	"github.com/mrchypark/galpi/internal/artifact"
	"github.com/mrchypark/galpi/internal/handoff"
)

func main() {
	if len(os.Args) == 2 && os.Args[1] == "handoff" {
		log.Fatal(handoff.Run(context.Background()))
	}
	artifact.Main()
}

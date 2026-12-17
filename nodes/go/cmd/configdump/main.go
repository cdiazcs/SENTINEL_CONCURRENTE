// Volcado canónico de la configuración común, para compararlo con Python y Java.
//
//	go run ./nodes/go/cmd/configdump dump config/cluster.example.conf
//	go run ./nodes/go/cmd/configdump dump-local config/local.example.conf
package main

import (
	"fmt"
	"os"

	"sentinel-concurrent/nodes/go/config"
)

func main() {
	if len(os.Args) != 3 || (os.Args[1] != "dump" && os.Args[1] != "dump-local") {
		fmt.Fprintln(os.Stderr, "Uso: configdump dump|dump-local <archivo>")
		os.Exit(2)
	}
	var out string
	if os.Args[1] == "dump" {
		c, err := config.LoadCluster(os.Args[2])
		if err != nil {
			fmt.Fprintln(os.Stderr, "ERROR", err)
			os.Exit(1)
		}
		out = c.Dump()
	} else {
		l, err := config.LoadLocal(os.Args[2])
		if err != nil {
			fmt.Fprintln(os.Stderr, "ERROR", err)
			os.Exit(1)
		}
		out = l.Dump()
	}
	fmt.Println(out)
}

// Nodo Go de SENTINEL-D: v0.1 (PING/ECHO) y v0.2 (borrador) en el mismo puerto, solo biblioteca estándar.
//
//	go run nodes/go/main.go -host 127.0.0.1 -port 9103 [-id go-9103] [-v1-only]
//	go run nodes/go/main.go -config config/local.example.conf
//
// Una goroutine por conexión, limitadas por un semáforo; Ctrl+C o SIGTERM cierran de forma ordenada.
package main

import (
	"flag"
	"fmt"
	"log"
	"net"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"sentinel-concurrent/nodes/go/app"
	"sentinel-concurrent/nodes/go/config"
	"sentinel-concurrent/nodes/go/transport"
)

func main() {
	os.Exit(run())
}

func run() int {
	host := flag.String("host", "", "dirección de escucha (por defecto 127.0.0.1)")
	port := flag.Int("port", 0, "puerto (por defecto 9103)")
	id := flag.String("id", "", "sid v0.2 de este nodo (por defecto go-<puerto>)")
	cfgPath := flag.String("config", "", "archivo local (config/local.example.conf)")
	v1Only := flag.Bool("v1-only", false, "atender solo v0.1")
	maxConns := flag.Int("max-connections", 128, "conexiones simultáneas (semáforo)")
	readTimeout := flag.Duration("read-timeout", 10*time.Second, "plazo de lectura por trama")
	flag.Parse()

	bindHost, bindPort, nodeID := "127.0.0.1", 9103, ""
	if *cfgPath != "" {
		local, err := config.LoadLocal(*cfgPath)
		if err != nil {
			fmt.Fprintln(os.Stderr, "Error de configuración:", err)
			return 2
		}
		me := local.Node()
		bindHost, bindPort, nodeID = me.Host, me.Port, me.ID
		if local.BindHost != "" {
			bindHost = local.BindHost
		}
		*readTimeout = time.Duration(local.Cluster.Timeouts["read"]) * time.Millisecond
	}
	if *host != "" {
		bindHost = *host
	}
	if *port != 0 {
		bindPort = *port
	}
	if *id != "" {
		nodeID = *id
	}
	if nodeID == "" {
		nodeID = "go-" + strconv.Itoa(bindPort)
	}

	var srv *transport.Server
	handler, ok := app.NewHandler(nodeID, *v1Only, func() transport.Stats { return srv.Stats() })
	if !ok {
		fmt.Fprintln(os.Stderr, "Error: -id debe cumplir [A-Za-z0-9][A-Za-z0-9._-]{0,63}:", nodeID)
		return 2
	}
	address := net.JoinHostPort(bindHost, strconv.Itoa(bindPort))
	srv = transport.NewServer(address, handler.Handle)
	srv.MaxConnections = *maxConns
	srv.ReadTimeout = *readTimeout
	srv.Logger = log.New(os.Stderr, "go-node ", log.LstdFlags)
	if err := srv.Start(); err != nil {
		fmt.Fprintf(os.Stderr, "Error: no se pudo escuchar en %s -> %v\n", address, err)
		return 1
	}

	sig := make(chan os.Signal, 1)
	signal.Notify(sig, os.Interrupt, syscall.SIGTERM)
	go func() {
		<-sig
		srv.Close()
	}()

	fmt.Println("Go TCP", srv.ListenAddr().String())
	srv.Serve()
	clean := srv.Close()
	fmt.Printf("Go node %s: servidor detenido %+v (cierre completo=%v)\n", nodeID, srv.Stats(), clean)
	return 0
}

package main

import (
	"context"
	"errors"
	"net"
	"net/http"
	"strconv"
	"time"

	"github.com/99xiangqin/dating-gateway/internal/transport"
	"github.com/99xiangqin/dating-shared/config"
	"github.com/99xiangqin/dating-shared/dependencies"
	"github.com/99xiangqin/dating-shared/service"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/zeromicro/go-zero/core/conf"
	"github.com/zeromicro/go-zero/core/proc"
	"github.com/zeromicro/go-zero/rest"
)

func main() {
	service.Run([]string{"api", "admin", "websocket"}, prepare)
}

func prepare(c config.Config, clients *dependencies.Clients) (service.Process, error) {
	gateway, err := transport.NewGateway(c)
	if err != nil {
		return service.Process{}, err
	}
	start := func() error { return runAPI(c, gateway) }
	if c.Role == "websocket" {
		start = func() error { return runWebSocket(c, gateway, clients) }
	}
	return service.Process{Start: start, Check: gateway.Check, Close: gateway.Close}, nil
}

func runAPI(c config.Config, gateway *transport.Gateway) error {
	var rc rest.RestConf
	if err := conf.FillDefault(&rc); err != nil {
		return err
	}
	rc.ServiceConf, rc.Host, rc.Port = c.ServiceConf, c.HTTP.Host, c.HTTP.Port
	rc.Timeout, rc.MaxBytes = c.HTTP.TimeoutMS, c.HTTP.MaxBytes
	// 内置 HTTP 熔断器会把有意返回的 501 占位响应当成服务故障。
	rc.Middlewares.Breaker = false
	rc.Middlewares.Log = false
	rc.Middlewares.Gunzip = false
	server, err := rest.NewServer(rc)
	if err != nil {
		return err
	}
	defer server.Stop()
	gateway.Register(server)
	server.Start()
	return nil
}

func runWebSocket(c config.Config, gateway *transport.Gateway, clients *dependencies.Clients) error {
	if err := c.ServiceConf.SetUp(); err != nil {
		return err
	}
	sockets, err := transport.NewWebSocketGateway(gateway, c.WebSocket)
	if err != nil {
		return err
	}
	gauge := prometheus.NewGaugeFunc(prometheus.GaugeOpts{Name: "dating_ws_connections", Help: "Open WebSocket sessions including handshakes."}, func() float64 { return float64(sockets.Active()) })
	if err := prometheus.Register(gauge); err != nil {
		return err
	}
	defer prometheus.Unregister(gauge)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go sockets.RunInboxWakeups(ctx, clients.Redis)
	mux := http.NewServeMux()
	mux.Handle("GET /v1/ws", sockets)
	server := &http.Server{Addr: net.JoinHostPort(c.HTTP.Host, strconv.Itoa(c.HTTP.Port)), Handler: mux, ReadHeaderTimeout: 3 * time.Second, IdleTimeout: 30 * time.Second, MaxHeaderBytes: 16384}
	wait := proc.AddWrapUpListener(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
		defer cancel()
		_ = server.Shutdown(ctx)
		_ = sockets.Close(ctx)
	})
	err = server.ListenAndServe()
	if errors.Is(err, http.ErrServerClosed) {
		wait()
		return nil
	}
	return err
}

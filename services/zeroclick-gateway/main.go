package main

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	sellers "cdn.zeroclick.io/sdks/sellers-go"
)

// loadEnvFileIfPresent reads KEY=VALUE entries from a local 0600 file without
// overriding variables already set in the process environment.
func loadEnvFileIfPresent(path string) error {
	if path == "" {
		return nil
	}
	info, err := os.Stat(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if info.Mode().Perm()&0o077 != 0 {
		return fmt.Errorf("refusing to read %s with permissions %#o: run chmod 600 %s", path, info.Mode().Perm(), path)
	}
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()

	sc := bufio.NewScanner(f)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		if strings.HasPrefix(line, "export ") {
			line = strings.TrimSpace(strings.TrimPrefix(line, "export "))
		}
		k, v, ok := strings.Cut(line, "=")
		if !ok {
			continue
		}
		k = strings.TrimSpace(k)
		v = strings.TrimSpace(v)
		if len(v) >= 2 && ((v[0] == '\'' && v[len(v)-1] == '\'') || (v[0] == '"' && v[len(v)-1] == '"')) {
			v = v[1 : len(v)-1]
		}
		if k == "" {
			continue
		}
		if _, exists := os.LookupEnv(k); !exists {
			_ = os.Setenv(k, v)
		}
	}
	return sc.Err()
}

func envOrDefault(key, fallback string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return fallback
}

func main() {
	envFile := envOrDefault("ENV_FILE", defaultEnvFile)
	if err := loadEnvFileIfPresent(envFile); err != nil {
		log.Fatalf("load env file: %v", err)
	}

	signingSecrets, err := sellers.SecretsFromEnv()
	if err != nil {
		log.Fatalf("load ZEROCLICK_SIGNING_SECRETS: %v", err)
	}

	masterKeyRaw := os.Getenv("GATEWAY_MASTER_KEY")
	masterKey, err := ParseMasterKey(masterKeyRaw)
	if err != nil {
		log.Fatalf("load GATEWAY_MASTER_KEY: %v", err)
	}
	cipher, err := NewKeyCipher(masterKey)
	if err != nil {
		log.Fatalf("init key cipher: %v", err)
	}

	housePub := strings.TrimSpace(os.Getenv("DRIVE9_HOUSE_TIDBCLOUD_PUBLIC_KEY"))
	housePriv := strings.TrimSpace(os.Getenv("DRIVE9_HOUSE_TIDBCLOUD_PRIVATE_KEY"))
	if housePub == "" || housePriv == "" {
		log.Fatal("DRIVE9_HOUSE_TIDBCLOUD_PUBLIC_KEY and DRIVE9_HOUSE_TIDBCLOUD_PRIVATE_KEY are required")
	}

	plans, err := LoadPlanCatalog(strings.TrimSpace(os.Getenv("PLANS_CONFIG_FILE")))
	if err != nil {
		log.Fatalf("load plans config: %v", err)
	}

	stateFile := envOrDefault("STATE_FILE", defaultStateFile)
	store, err := NewFileStore(stateFile)
	if err != nil {
		log.Fatalf("init state store: %v", err)
	}

	drive9Server := envOrDefault("DRIVE9_SERVER", defaultDrive9Server)
	regionCode := envOrDefault("DRIVE9_REGION_CODE", defaultRegionCode)
	listenAddr := envOrDefault("LISTEN_ADDR", defaultListenAddr)

	d9Client := NewHTTPDrive9Client(drive9Server, housePub, housePriv, &http.Client{Timeout: 60 * time.Second})
	gw, err := NewGateway(GatewayConfig{
		ListenAddr:     listenAddr,
		RegionCode:     regionCode,
		Drive9Server:   drive9Server,
		SigningSecrets: signingSecrets,
		Plans:          plans,
		AdminToken:     strings.TrimSpace(os.Getenv("GATEWAY_ADMIN_TOKEN")),
	}, store, cipher, d9Client)
	if err != nil {
		log.Fatalf("init gateway: %v", err)
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	go gw.Run(ctx)

	srv := &http.Server{
		Addr:              listenAddr,
		Handler:           gw.Handler(),
		ReadHeaderTimeout: 10 * time.Second,
	}

	go func() {
		<-ctx.Done()
		shutCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutCtx)
	}()

	log.Printf("drive9-zeroclick-gateway listening on %s (region=%s drive9=%s)", listenAddr, regionCode, drive9Server)
	if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		log.Fatalf("server error: %v", err)
	}
}

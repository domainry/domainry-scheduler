package main

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	monitoringsdk "github.com/domainry/domainry-monitoring-sdk"
	monitoringcontract "github.com/domainry/domainry-monitoring-sdk/contract"
	monitoringtargethttp "github.com/domainry/domainry-monitoring-sdk/targethttp"
)

type monitoringProviderStub struct {
	descriptor monitoringcontract.OwnerDescriptor
}

func (stub monitoringProviderStub) Descriptor() monitoringcontract.OwnerDescriptor {
	return stub.descriptor
}
func (stub monitoringProviderStub) Observe(context.Context) (monitoringcontract.OwnerObservation, error) {
	return monitoringcontract.OwnerObservation{Descriptor: stub.descriptor, ObservedAt: time.Now().UTC(), Status: monitoringcontract.OwnerStatusHealthy}, nil
}

func TestConfigurationFromEnvironmentBuildsSQLiteDefaults(t *testing.T) {
	t.Setenv("SCHEDULER_DATABASE_DRIVER", "sqlite")
	t.Setenv("SCHEDULER_DATABASE_DSN", "")
	t.Setenv("SCHEDULER_WORKER_ID", "worker-a")
	t.Setenv("SCHEDULER_RUNTIME_ID", "runtime-a")
	t.Setenv("SCHEDULER_SAAS_TOKEN", "control-token")
	t.Setenv("SCHEDULER_RUNTIME_ENDPOINT", "https://runtime.example")
	t.Setenv("SCHEDULER_RUNTIME_SIGNING_SECRET", "runtime-signing-secret")
	t.Setenv("SCHEDULER_OPERATIONS_ACCESS_TOKEN", "operations-token")
	config, err := configurationFromEnvironment()
	if err != nil {
		t.Fatal(err)
	}
	if config.sqlDriver != "sqlite" || config.storeDriver != "sqlite" || config.databaseDSN != "scheduler.db" || config.httpAddress != ":8080" || config.maxPendingTriggers != 10_000 || config.dispatchTimeout != 5*time.Minute {
		t.Fatalf("unexpected configuration: %+v", config)
	}
	if _, err := newDispatchGateway(config); err != nil {
		t.Fatalf("build Runtime-bound dispatch gateway: %v", err)
	}
}

func TestConfigurationFromEnvironmentValidatesCapacityAndDispatchTimeout(t *testing.T) {
	for key, value := range map[string]string{
		"SCHEDULER_DATABASE_DRIVER": "sqlite", "SCHEDULER_WORKER_ID": "worker-a", "SCHEDULER_RUNTIME_ID": "runtime-a",
		"SCHEDULER_SAAS_TOKEN": "token", "SCHEDULER_RUNTIME_ENDPOINT": "https://runtime.example", "SCHEDULER_RUNTIME_SIGNING_SECRET": "secret",
		"SCHEDULER_OPERATIONS_ACCESS_TOKEN": "operations-token",
		"SCHEDULER_MAX_PENDING_TRIGGERS":    "77", "SCHEDULER_DISPATCH_TIMEOUT": "45s",
	} {
		t.Setenv(key, value)
	}
	config, err := configurationFromEnvironment()
	if err != nil || config.maxPendingTriggers != 77 || config.dispatchTimeout != 45*time.Second {
		t.Fatalf("config=%+v err=%v", config, err)
	}
	t.Setenv("SCHEDULER_MAX_PENDING_TRIGGERS", "0")
	if _, err = configurationFromEnvironment(); err == nil {
		t.Fatal("zero trigger backlog limit accepted")
	}
	t.Setenv("SCHEDULER_MAX_PENDING_TRIGGERS", "77")
	t.Setenv("SCHEDULER_DISPATCH_TIMEOUT", "31m")
	if _, err = configurationFromEnvironment(); err == nil {
		t.Fatal("unbounded dispatch timeout accepted")
	}
}

func TestConfigurationFromEnvironmentRejectsIncompleteProductionConfig(t *testing.T) {
	t.Setenv("SCHEDULER_DATABASE_DRIVER", "postgres")
	t.Setenv("SCHEDULER_DATABASE_DSN", "")
	t.Setenv("SCHEDULER_WORKER_ID", "")
	t.Setenv("SCHEDULER_RUNTIME_ID", "")
	t.Setenv("SCHEDULER_SAAS_TOKEN", "")
	t.Setenv("SCHEDULER_RUNTIME_ENDPOINT", "")
	t.Setenv("SCHEDULER_RUNTIME_SIGNING_SECRET", "")
	_, err := configurationFromEnvironment()
	if err == nil || !strings.Contains(err.Error(), "configuration are required") {
		t.Fatalf("err=%v", err)
	}
}

func TestOpenOwnedDatabaseRejectsInMemorySQLite(t *testing.T) {
	_, err := openOwnedDatabase(t.Context(), configuration{storeDriver: "sqlite", sqlDriver: "sqlite", databaseDSN: ":memory:"})
	if err == nil || !strings.Contains(err.Error(), "requires a file database") {
		t.Fatalf("err=%v", err)
	}
}

func TestSchedulerHTTPHandlerKeepsMonitoringOnProtectedSingleListener(t *testing.T) {
	descriptor := monitoringcontract.SealOwnerDescriptor(monitoringcontract.OwnerDescriptor{Owner: "scheduler", Module: "scheduler", Service: "domainry-scheduler", Topology: "saas", FreshnessSeconds: 30})
	host := standaloneMonitoringHost{identity: monitoringcontract.Identity{ServiceName: "domainry-scheduler", ServiceVersion: "test"}, provider: monitoringProviderStub{descriptor: descriptor}}
	target, err := monitoringtargethttp.New(monitoringtargethttp.Config{Application: monitoringsdk.ApplicationRef{RuntimeID: "runtime-a"}, Host: host, Token: "operations-token"})
	if err != nil {
		t.Fatal(err)
	}
	public := http.HandlerFunc(func(response http.ResponseWriter, _ *http.Request) { response.WriteHeader(http.StatusNoContent) })
	handler := schedulerHTTPHandler(public, target.Routes(), nil)

	unauthorized := httptest.NewRecorder()
	handler.ServeHTTP(unauthorized, httptest.NewRequest(http.MethodGet, monitoringsdk.InternalDescriptorPath, nil))
	if unauthorized.Code != http.StatusUnauthorized {
		t.Fatalf("unprotected descriptor status=%d", unauthorized.Code)
	}
	authorizedRequest := httptest.NewRequest(http.MethodGet, monitoringsdk.InternalSnapshotPath, nil)
	authorizedRequest.Header.Set("Authorization", "Bearer operations-token")
	authorized := httptest.NewRecorder()
	handler.ServeHTTP(authorized, authorizedRequest)
	if authorized.Code != http.StatusOK {
		t.Fatalf("authorized snapshot status=%d body=%s", authorized.Code, authorized.Body.String())
	}
	publicResponse := httptest.NewRecorder()
	handler.ServeHTTP(publicResponse, httptest.NewRequest(http.MethodGet, "/live", nil))
	if publicResponse.Code != http.StatusNoContent {
		t.Fatalf("public route status=%d", publicResponse.Code)
	}
}

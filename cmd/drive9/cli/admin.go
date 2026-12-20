package cli

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"
	"text/tabwriter"

	"github.com/mem9-ai/drive9/pkg/client"
	"github.com/mem9-ai/drive9/pkg/publishedfs"
)

func Admin(args []string) error {
	if len(args) == 0 {
		return fmt.Errorf("%s", adminUsage())
	}
	switch args[0] {
	case "-h", "-help", "--help", "help":
		_, _ = fmt.Fprintln(os.Stdout, adminUsage())
		return nil
	case "tenant", "tenants":
		return adminTenant(args[1:])
	case "pool":
		return adminTenantPool(args[1:])
	case "object-backend":
		return adminObjectBackend(args[1:])
	case "migration":
		return AdminMigration(args[1:])
	default:
		return fmt.Errorf("unknown admin command %q\n%s", args[0], adminUsage())
	}
}

func adminTenant(args []string) error {
	if len(args) == 0 {
		return fmt.Errorf("%s", adminTenantUsage())
	}
	switch args[0] {
	case "-h", "-help", "--help", "help":
		_, _ = fmt.Fprintln(os.Stdout, adminTenantUsage())
		return nil
	case "create":
		return adminTenantCreate(args[1:])
	case "list":
		return adminTenantList(args[1:], false)
	case "get":
		return adminTenantGet(args[1:])
	case "delete":
		return adminTenantDelete(args[1:])
	case "publish":
		return adminTenantPublish(args[1:])
	case "restore-jobs":
		return adminTenantRestoreJobs(args[1:])
	case "set-quota":
		return quotaSet(args[1:])
	case "generate-token":
		return adminTenantGenerateToken(args[1:])
	case "extract-config":
		return adminTenantExtractConfig(args[1:])
	case "embedding-config":
		return adminTenantEmbeddingConfig(args[1:])
	case "object-namespace":
		return adminTenantObjectNamespace(args[1:])
	case "logs":
		return adminTenantLogs(args[1:])
	case "backup":
		return adminTenantBackup(args[1:])
	case "events":
		return adminTenantEvents(args[1:])
	case "pool":
		return adminTenantPool(args[1:])
	default:
		return fmt.Errorf("unknown admin tenant command %q\n%s", args[0], adminTenantUsage())
	}
}

func adminTenantCreate(args []string) error {
	serverFlag := ""
	serverGiven := false
	regionCodeFlag := ""
	regionCodeGiven := false
	publicKeyFlag := ""
	publicKeyGiven := false
	privateKeyFlag := ""
	privateKeyGiven := false
	var maxStorageSize *int64
	var maxFileSize *int64
	var maxFileCount *int64
	var tidbCloudSpendingLimit *int64
	fromPublished := ""
	fromPublishedGiven := false
	requestID := ""
	requestIDGiven := false
	asJSON := false

	for i := 0; i < len(args); i++ {
		switch args[i] {
		case "-h", "-help", "--help", "help":
			_, _ = fmt.Fprintln(os.Stdout, adminTenantCreateUsage())
			return nil
		case "--server":
			if i+1 >= len(args) {
				return fmt.Errorf("--server requires an argument")
			}
			i++
			serverFlag = args[i]
			serverGiven = true
		case "--region-code":
			if i+1 >= len(args) {
				return fmt.Errorf("--region-code requires an argument")
			}
			i++
			regionCodeFlag = args[i]
			regionCodeGiven = true
		case "--tidbcloud-public-key":
			if i+1 >= len(args) {
				return fmt.Errorf("--tidbcloud-public-key requires an argument")
			}
			i++
			publicKeyFlag = args[i]
			publicKeyGiven = true
		case "--tidbcloud-private-key":
			if i+1 >= len(args) {
				return fmt.Errorf("--tidbcloud-private-key requires an argument")
			}
			i++
			privateKeyFlag = args[i]
			privateKeyGiven = true
		case "--max-storage-size":
			if i+1 >= len(args) {
				return fmt.Errorf("--max-storage-size requires an argument")
			}
			i++
			v, err := parsePositiveQuotaInt64Flag("--max-storage-size", args[i])
			if err != nil {
				return err
			}
			maxStorageSize = &v
		case "--max-file-size":
			if i+1 >= len(args) {
				return fmt.Errorf("--max-file-size requires an argument")
			}
			i++
			v, err := parsePositiveQuotaInt64Flag("--max-file-size", args[i])
			if err != nil {
				return err
			}
			maxFileSize = &v
		case "--max-file-count":
			if i+1 >= len(args) {
				return fmt.Errorf("--max-file-count requires an argument")
			}
			i++
			v, err := parseNonNegativeQuotaInt64Flag("--max-file-count", args[i])
			if err != nil {
				return err
			}
			maxFileCount = &v
		case "--tidbcloud-spending-limit":
			if i+1 >= len(args) {
				return fmt.Errorf("--tidbcloud-spending-limit requires an argument")
			}
			i++
			v, err := parseNonNegativeQuotaInt64Flag("--tidbcloud-spending-limit", args[i])
			if err != nil {
				return err
			}
			tidbCloudSpendingLimit = &v
		case "--from-published":
			if fromPublishedGiven {
				return fmt.Errorf("--from-published specified multiple times")
			}
			if i+1 >= len(args) || strings.HasPrefix(args[i+1], "-") {
				return fmt.Errorf("--from-published requires an argument")
			}
			i++
			fromPublished = args[i]
			fromPublishedGiven = true
		case "--request-id":
			if requestIDGiven {
				return fmt.Errorf("--request-id specified multiple times")
			}
			if i+1 >= len(args) || strings.HasPrefix(args[i+1], "-") {
				return fmt.Errorf("--request-id requires an argument")
			}
			i++
			requestID = args[i]
			requestIDGiven = true
		case "--json":
			asJSON = true
		default:
			return fmt.Errorf("unknown flag %q\n%s", args[i], adminTenantCreateUsage())
		}
	}
	if err := rejectEmptyFlag("server", strings.TrimSpace(serverFlag), serverGiven); err != nil {
		return err
	}
	if err := rejectEmptyFlag("region-code", strings.TrimSpace(regionCodeFlag), regionCodeGiven); err != nil {
		return err
	}
	if err := rejectEmptyFlag("tidbcloud-public-key", strings.TrimSpace(publicKeyFlag), publicKeyGiven); err != nil {
		return err
	}
	if err := rejectEmptyFlag("tidbcloud-private-key", strings.TrimSpace(privateKeyFlag), privateKeyGiven); err != nil {
		return err
	}
	if fromPublishedGiven {
		if err := publishedfs.ValidateID(fromPublished); err != nil {
			return fmt.Errorf("--from-published: %w", err)
		}
	} else if requestIDGiven {
		return fmt.Errorf("--request-id requires --from-published")
	}
	if requestIDGiven {
		if err := publishedfs.ValidateRequestID(requestID); err != nil {
			return fmt.Errorf("--request-id: %w", err)
		}
	}
	if fromPublishedGiven && requestID == "" {
		generated, err := publishedfs.NewRequestID()
		if err != nil {
			return err
		}
		requestID = generated
	}
	controlPlane, err := resolveAdminControlPlane(serverFlag, regionCodeFlag, publicKeyFlag, privateKeyFlag)
	if err != nil {
		return err
	}
	createReq := client.AdminTenantCreateRequest{
		PublicKey:              controlPlane.PublicKey,
		PrivateKey:             controlPlane.PrivateKey,
		MaxStorageSize:         maxStorageSize,
		MaxFileSize:            maxFileSize,
		MaxFileCount:           maxFileCount,
		TiDBCloudSpendingLimit: tidbCloudSpendingLimit,
	}
	if fromPublishedGiven {
		createReq.FromPublished = &fromPublished
		createReq.RequestID = requestID
		fmt.Fprintf(os.Stderr, "request_id=%s\n", requestID)
	}
	out, err := client.New(controlPlane.Server, "").AdminCreateTenant(context.Background(), createReq)
	if err != nil {
		if fromPublishedGiven {
			return sourcedCreateError(fromPublished, requestID, err)
		}
		return quotaAPIError("create admin tenant", err)
	}
	if asJSON {
		enc := json.NewEncoder(os.Stdout)
		enc.SetIndent("", "  ")
		if !fromPublishedGiven {
			return enc.Encode(adminTenantCreateLegacyJSON{
				TenantID:      out.TenantID,
				APIKey:        out.APIKey,
				Status:        out.Status,
				CloudProvider: out.CloudProvider,
				Region:        out.Region,
			})
		}
		return enc.Encode(out)
	}
	if fromPublishedGiven {
		return printAdminTenantCreateFromPublishedResponse(out)
	}
	return printAdminTenantCreateResponse(out)
}

func adminTenantList(args []string, includeQuotaDefault bool) error {
	serverFlag := ""
	serverGiven := false
	regionCodeFlag := ""
	regionCodeGiven := false
	publicKeyFlag := ""
	publicKeyGiven := false
	privateKeyFlag := ""
	privateKeyGiven := false
	pageSize := 0
	page := 0
	includeQuota := includeQuotaDefault
	asJSON := false
	for i := 0; i < len(args); i++ {
		switch args[i] {
		case "-h", "-help", "--help", "help":
			_, _ = fmt.Fprintln(os.Stdout, adminTenantListUsage())
			return nil
		case "--server":
			if i+1 >= len(args) {
				return fmt.Errorf("--server requires an argument")
			}
			i++
			serverFlag = args[i]
			serverGiven = true
		case "--region-code":
			if i+1 >= len(args) {
				return fmt.Errorf("--region-code requires an argument")
			}
			i++
			regionCodeFlag = args[i]
			regionCodeGiven = true
		case "--tidbcloud-public-key":
			if i+1 >= len(args) {
				return fmt.Errorf("--tidbcloud-public-key requires an argument")
			}
			i++
			publicKeyFlag = args[i]
			publicKeyGiven = true
		case "--tidbcloud-private-key":
			if i+1 >= len(args) {
				return fmt.Errorf("--tidbcloud-private-key requires an argument")
			}
			i++
			privateKeyFlag = args[i]
			privateKeyGiven = true
		case "--page-size":
			if i+1 >= len(args) {
				return fmt.Errorf("--page-size requires an argument")
			}
			i++
			v, err := parsePositiveQuotaInt64Flag("--page-size", args[i])
			if err != nil {
				return err
			}
			pageSize = int(v)
		case "--page":
			if i+1 >= len(args) {
				return fmt.Errorf("--page requires an argument")
			}
			i++
			v, err := parsePositiveQuotaInt64Flag("--page", args[i])
			if err != nil {
				return err
			}
			page = int(v)
		case "--include-quota":
			includeQuota = true
		case "--json":
			asJSON = true
		default:
			return fmt.Errorf("unknown flag %q\n%s", args[i], adminTenantListUsage())
		}
	}
	if err := rejectEmptyFlag("server", strings.TrimSpace(serverFlag), serverGiven); err != nil {
		return err
	}
	if err := rejectEmptyFlag("region-code", strings.TrimSpace(regionCodeFlag), regionCodeGiven); err != nil {
		return err
	}
	if err := rejectEmptyFlag("tidbcloud-public-key", strings.TrimSpace(publicKeyFlag), publicKeyGiven); err != nil {
		return err
	}
	if err := rejectEmptyFlag("tidbcloud-private-key", strings.TrimSpace(privateKeyFlag), privateKeyGiven); err != nil {
		return err
	}
	controlPlane, err := resolveAdminControlPlane(serverFlag, regionCodeFlag, publicKeyFlag, privateKeyFlag)
	if err != nil {
		return err
	}
	requestQuota := includeQuota
	if !asJSON {
		requestQuota = true
	}
	out, err := client.New(controlPlane.Server, "").AdminListTenants(context.Background(), client.AdminTenantListRequest{
		PublicKey:    controlPlane.PublicKey,
		PrivateKey:   controlPlane.PrivateKey,
		PageSize:     pageSize,
		Page:         page,
		IncludeQuota: requestQuota,
	})
	if err != nil {
		return quotaAPIError("list admin tenants", err)
	}
	if asJSON {
		enc := json.NewEncoder(os.Stdout)
		enc.SetIndent("", "  ")
		return enc.Encode(out)
	}
	return printAdminTenantList(out, requestQuota)
}

func adminTenantGet(args []string) error {
	tenantID, server, publicKey, privateKey, asJSON, err := parseAdminTenantIDCommand(args, adminTenantGetUsage())
	if err != nil {
		if errors.Is(err, errHelpRequested{}) {
			return nil
		}
		return err
	}
	out, err := client.New(server, "").AdminGetTenant(context.Background(), client.QuotaRequest{
		TenantID: tenantID, PublicKey: publicKey, PrivateKey: privateKey,
	})
	if err != nil {
		return quotaAPIError("get admin tenant", err)
	}
	if out == nil {
		return fmt.Errorf("admin tenant get response is empty")
	}
	if asJSON {
		enc := json.NewEncoder(os.Stdout)
		enc.SetIndent("", "  ")
		return enc.Encode(out)
	}
	return printAdminTenantTable([]client.AdminTenant{*out}, true)
}

func printAdminTenantList(out *client.AdminTenantListResponse, includeQuota bool) error {
	if out == nil {
		return fmt.Errorf("admin tenant list response is empty")
	}
	if err := printAdminTenantTable(out.Tenants, includeQuota); err != nil {
		return err
	}
	if out.NextPage != 0 {
		w := tabwriter.NewWriter(os.Stdout, 0, 4, 2, ' ', 0)
		_, _ = fmt.Fprintf(w, "next_page=%d\tpage=%d\tpage_size=%d\n", out.NextPage, out.Page, out.PageSize)
		return w.Flush()
	}
	return nil
}

func printAdminTenantTable(tenants []client.AdminTenant, includeQuota bool) error {
	w := tabwriter.NewWriter(os.Stdout, 0, 4, 2, ' ', 0)
	if includeQuota {
		_, _ = fmt.Fprintln(w, quotaTableHeader(true))
		for _, t := range tenants {
			_, _ = fmt.Fprintln(w, quotaTableRow(t.TenantID, t.Status, t.Kind, t.Quota, true))
		}
	} else {
		_, _ = fmt.Fprintln(w, "TENANT_ID\tSTATUS\tKIND")
		for _, t := range tenants {
			_, _ = fmt.Fprintf(w, "%s\t%s\t%s\n", t.TenantID, t.Status, t.Kind)
		}
	}
	return w.Flush()
}

func adminTenantDelete(args []string) error {
	tenantID, server, publicKey, privateKey, asJSON, err := parseAdminTenantIDCommand(args, adminTenantDeleteUsage())
	if err != nil {
		if errors.Is(err, errHelpRequested{}) {
			return nil
		}
		return err
	}
	out, err := client.New(server, "").AdminDeleteTenant(context.Background(), client.AdminTenantDeleteRequest{
		TenantID: tenantID, PublicKey: publicKey, PrivateKey: privateKey,
	})
	if err != nil {
		return quotaAPIError("delete admin tenant", err)
	}
	if asJSON {
		enc := json.NewEncoder(os.Stdout)
		enc.SetIndent("", "  ")
		return enc.Encode(out)
	}
	return printAdminTenantDeleteResponse(out)
}

func adminTenantPool(args []string) error {
	if len(args) == 0 {
		return fmt.Errorf("%s", adminTenantPoolUsage())
	}
	switch args[0] {
	case "-h", "-help", "--help", "help":
		_, _ = fmt.Fprintln(os.Stdout, adminTenantPoolUsage())
		return nil
	case "create":
		return adminTenantPoolCreate(args[1:])
	case "get":
		return adminTenantPoolGet(args[1:])
	case "update":
		return adminTenantPoolUpdate(args[1:])
	case "delete":
		return adminTenantPoolDelete(args[1:])
	default:
		return fmt.Errorf("unknown admin pool command %q\n%s", args[0], adminTenantPoolUsage())
	}
}

func adminTenantPoolCreate(args []string) error {
	req, server, asJSON, err := parseAdminTenantPoolCommand(args, adminTenantPoolCreateUsage(), true)
	if err != nil {
		if errors.Is(err, errHelpRequested{}) {
			return nil
		}
		return err
	}
	if req.PoolSize == nil || *req.PoolSize <= 0 {
		return fmt.Errorf("--pool-size must be positive")
	}
	out, err := client.New(server, "").AdminCreateTenantPool(context.Background(), req)
	if err != nil {
		return quotaAPIError("create admin tenant pool", err)
	}
	return printAdminTenantPoolResponse(out, asJSON)
}

func adminTenantPoolGet(args []string) error {
	req, server, asJSON, err := parseAdminTenantPoolCommand(args, adminTenantPoolGetUsage(), false)
	if err != nil {
		if errors.Is(err, errHelpRequested{}) {
			return nil
		}
		return err
	}
	out, err := client.New(server, "").AdminGetTenantPool(context.Background(), req)
	if err != nil {
		return quotaAPIError("get admin tenant pool", err)
	}
	return printAdminTenantPoolResponse(out, asJSON)
}

func adminTenantPoolUpdate(args []string) error {
	req, server, asJSON, err := parseAdminTenantPoolCommand(args, adminTenantPoolUpdateUsage(), true)
	if err != nil {
		if errors.Is(err, errHelpRequested{}) {
			return nil
		}
		return err
	}
	if req.PoolSize == nil || *req.PoolSize <= 0 {
		return fmt.Errorf("--pool-size must be positive")
	}
	out, err := client.New(server, "").AdminUpdateTenantPool(context.Background(), req)
	if err != nil {
		return quotaAPIError("update admin tenant pool", err)
	}
	return printAdminTenantPoolResponse(out, asJSON)
}

func adminTenantPoolDelete(args []string) error {
	req, server, asJSON, err := parseAdminTenantPoolCommand(args, adminTenantPoolDeleteUsage(), false)
	if err != nil {
		if errors.Is(err, errHelpRequested{}) {
			return nil
		}
		return err
	}
	out, err := client.New(server, "").AdminDeleteTenantPool(context.Background(), req)
	if err != nil {
		return quotaAPIError("delete admin tenant pool", err)
	}
	return printAdminTenantPoolResponse(out, asJSON)
}

func parseAdminTenantPoolCommand(args []string, usage string, allowPoolSize bool) (req client.AdminTenantPoolRequest, server string, asJSON bool, err error) {
	serverFlag := ""
	serverGiven := false
	regionCodeFlag := ""
	regionCodeGiven := false
	publicKeyFlag := ""
	publicKeyGiven := false
	privateKeyFlag := ""
	privateKeyGiven := false
	poolSizeGiven := false
	for i := 0; i < len(args); i++ {
		switch args[i] {
		case "-h", "-help", "--help", "help":
			_, _ = fmt.Fprintln(os.Stdout, usage)
			return req, "", false, errHelpRequested{}
		case "--server":
			if i+1 >= len(args) {
				return req, "", false, fmt.Errorf("--server requires an argument")
			}
			i++
			serverFlag = args[i]
			serverGiven = true
		case "--region-code":
			if i+1 >= len(args) {
				return req, "", false, fmt.Errorf("--region-code requires an argument")
			}
			i++
			regionCodeFlag = args[i]
			regionCodeGiven = true
		case "--tidbcloud-public-key":
			if i+1 >= len(args) {
				return req, "", false, fmt.Errorf("--tidbcloud-public-key requires an argument")
			}
			i++
			publicKeyFlag = args[i]
			publicKeyGiven = true
		case "--tidbcloud-private-key":
			if i+1 >= len(args) {
				return req, "", false, fmt.Errorf("--tidbcloud-private-key requires an argument")
			}
			i++
			privateKeyFlag = args[i]
			privateKeyGiven = true
		case "--pool-size":
			if !allowPoolSize {
				return req, "", false, fmt.Errorf("unknown flag %q\n%s", args[i], usage)
			}
			if i+1 >= len(args) {
				return req, "", false, fmt.Errorf("--pool-size requires an argument")
			}
			i++
			v, parseErr := parseNonNegativeQuotaInt64Flag("--pool-size", args[i])
			if parseErr != nil {
				return req, "", false, parseErr
			}
			poolSize := int(v)
			req.PoolSize = &poolSize
			poolSizeGiven = true
		case "--json":
			asJSON = true
		default:
			return req, "", false, fmt.Errorf("unknown flag %q\n%s", args[i], usage)
		}
	}
	if allowPoolSize && !poolSizeGiven {
		return req, "", false, fmt.Errorf("--pool-size is required")
	}
	if err := rejectEmptyFlag("server", strings.TrimSpace(serverFlag), serverGiven); err != nil {
		return req, "", false, err
	}
	if err := rejectEmptyFlag("region-code", strings.TrimSpace(regionCodeFlag), regionCodeGiven); err != nil {
		return req, "", false, err
	}
	if err := rejectEmptyFlag("tidbcloud-public-key", strings.TrimSpace(publicKeyFlag), publicKeyGiven); err != nil {
		return req, "", false, err
	}
	if err := rejectEmptyFlag("tidbcloud-private-key", strings.TrimSpace(privateKeyFlag), privateKeyGiven); err != nil {
		return req, "", false, err
	}
	controlPlane, err := resolveAdminControlPlane(serverFlag, regionCodeFlag, publicKeyFlag, privateKeyFlag)
	if err != nil {
		return req, "", false, err
	}
	req.PublicKey, req.PrivateKey = controlPlane.PublicKey, controlPlane.PrivateKey
	return req, controlPlane.Server, asJSON, nil
}

func parseAdminTenantIDCommand(args []string, usage string) (tenantID, server, publicKey, privateKey string, asJSON bool, err error) {
	serverFlag := ""
	serverGiven := false
	regionCodeFlag := ""
	regionCodeGiven := false
	publicKeyFlag := ""
	publicKeyGiven := false
	privateKeyFlag := ""
	privateKeyGiven := false
	tenantGiven := false
	for i := 0; i < len(args); i++ {
		switch args[i] {
		case "-h", "-help", "--help", "help":
			_, _ = fmt.Fprintln(os.Stdout, usage)
			return "", "", "", "", false, errHelpRequested{}
		case "--server":
			if i+1 >= len(args) {
				return "", "", "", "", false, fmt.Errorf("--server requires an argument")
			}
			i++
			serverFlag = args[i]
			serverGiven = true
		case "--region-code":
			if i+1 >= len(args) {
				return "", "", "", "", false, fmt.Errorf("--region-code requires an argument")
			}
			i++
			regionCodeFlag = args[i]
			regionCodeGiven = true
		case "--tenant-id":
			if i+1 >= len(args) {
				return "", "", "", "", false, fmt.Errorf("--tenant-id requires an argument")
			}
			i++
			tenantID = args[i]
			tenantGiven = true
		case "--tidbcloud-public-key":
			if i+1 >= len(args) {
				return "", "", "", "", false, fmt.Errorf("--tidbcloud-public-key requires an argument")
			}
			i++
			publicKeyFlag = args[i]
			publicKeyGiven = true
		case "--tidbcloud-private-key":
			if i+1 >= len(args) {
				return "", "", "", "", false, fmt.Errorf("--tidbcloud-private-key requires an argument")
			}
			i++
			privateKeyFlag = args[i]
			privateKeyGiven = true
		case "--json":
			asJSON = true
		default:
			return "", "", "", "", false, fmt.Errorf("unknown flag %q\n%s", args[i], usage)
		}
	}
	if err := rejectEmptyFlag("server", strings.TrimSpace(serverFlag), serverGiven); err != nil {
		return "", "", "", "", false, err
	}
	if err := rejectEmptyFlag("region-code", strings.TrimSpace(regionCodeFlag), regionCodeGiven); err != nil {
		return "", "", "", "", false, err
	}
	if err := rejectEmptyFlag("tenant-id", strings.TrimSpace(tenantID), tenantGiven); err != nil {
		return "", "", "", "", false, err
	}
	if err := rejectEmptyFlag("tidbcloud-public-key", strings.TrimSpace(publicKeyFlag), publicKeyGiven); err != nil {
		return "", "", "", "", false, err
	}
	if err := rejectEmptyFlag("tidbcloud-private-key", strings.TrimSpace(privateKeyFlag), privateKeyGiven); err != nil {
		return "", "", "", "", false, err
	}
	target, err := resolveAdminTenantTarget(serverFlag, regionCodeFlag, tenantID, publicKeyFlag, privateKeyFlag)
	if err != nil {
		return "", "", "", "", false, err
	}
	return target.TenantID, target.Server, target.PublicKey, target.PrivateKey, asJSON, nil
}

func adminTiDBCloudKeys(publicKeyFlag, privateKeyFlag string) (string, string) {
	envPublicKey := consumeEnv(EnvTiDBCloudPublicKey)
	envPrivateKey := consumeEnv(EnvTiDBCloudPrivateKey)
	publicKey := strings.TrimSpace(publicKeyFlag)
	if publicKey == "" {
		publicKey = envPublicKey
	}
	privateKey := strings.TrimSpace(privateKeyFlag)
	if privateKey == "" {
		privateKey = envPrivateKey
	}
	return publicKey, privateKey
}

type errHelpRequested struct{}

func (errHelpRequested) Error() string { return "help requested" }

func adminUsage() string {
	return `usage: drive9 admin <command> [arguments]

commands:
  tenant create [flags]             create a TiDBCloud Mode tenant
  tenant publish --tenant-id ID     permanently publish the whole Drive (irreversible)
  tenant restore-jobs --tenant-id SOURCE --restore-id ID  show a sourced-create job
  tenant list [flags]               list TiDBCloud Mode tenants
  tenant get --tenant-id ID         show one tenant and quota
  tenant delete --tenant-id ID      delete one tenant
  tenant set-quota --tenant-id ID   set quota for one tenant
  tenant generate-token --tenant-id ID  generate a tenant API key
  tenant extract-config <get|set>   get or update media extract config
  tenant embedding-config <get|set>  get or replace embedding config
  tenant object-namespace <get|set|clear>  bind a customer object prefix id
  tenant logs --tenant-id ID        query one tenant's logs
  tenant events --tenant-id ID      read one filesystem's change event log
  tenant backup <command>           backup and restore a tenant (see: drive9 admin tenant backup help)
  object-backend <add|get|ls|update|rm>  org object-store credentials
  migration <command> [flags]       cross-cloud tenant migration operations
  pool <command> [flags]            manage the tenant pool

global admin flags:
  --server URL                     server URL (default: active context server)
  --region-code CODE               TiDBCloud Mode region code; ignored when --server is set
  --tidbcloud-public-key KEY       TiDB Cloud public key
  --tidbcloud-private-key KEY      TiDB Cloud private key
  --json                           output result as JSON when supported

examples:
  drive9 admin tenant create --region-code aws-ap-southeast-1 \
    --tidbcloud-public-key <public-key> \
    --tidbcloud-private-key <private-key>

  drive9 admin tenant list --region-code aws-ap-southeast-1 \
    --tidbcloud-public-key <public-key> \
    --tidbcloud-private-key <private-key>

  drive9 admin tenant get --tenant-id tnt_xxx \
    --tidbcloud-public-key <public-key> \
    --tidbcloud-private-key <private-key>

  drive9 admin tenant publish --tenant-id tnt_xxx --json \
    --tidbcloud-public-key <public-key> \
    --tidbcloud-private-key <private-key>

  drive9 admin tenant set-quota --tenant-id tnt_xxx --max-storage-size 102400 \
    --tidbcloud-public-key <public-key> \
    --tidbcloud-private-key <private-key>

  drive9 admin tenant delete --tenant-id tnt_xxx \
    --tidbcloud-public-key <public-key> \
    --tidbcloud-private-key <private-key>

  drive9 admin pool create --pool-size 10 \
    --tidbcloud-public-key <public-key> \
    --tidbcloud-private-key <private-key>

  drive9 admin object-backend add --scheme s3 --bucket example \
    --credential-kind static --access-key-id AKI... --secret-access-key ... \
    --tidbcloud-public-key <public-key> --tidbcloud-private-key <private-key>

  drive9 admin tenant object-namespace set --tenant-id tnt_xxx \
    --namespace-id customer-prefix \
    --tidbcloud-public-key <public-key> --tidbcloud-private-key <private-key>`
}

func adminTenantUsage() string {
	return `usage: drive9 admin tenant <command> [arguments]

commands:
  create [flags]                   create a TiDBCloud Mode tenant
  publish --tenant-id ID           permanently publish the whole Drive (irreversible)
  restore-jobs --tenant-id ID --restore-id ID  show a sourced-create job
  list [flags]                     list TiDBCloud Mode tenants
  get --tenant-id ID               show one tenant and quota
  delete --tenant-id ID            delete one tenant
  set-quota --tenant-id ID         set quota for one tenant
  generate-token --tenant-id ID    generate an owner or fs_scoped API key
  extract-config <get|set>         get or update media extract config
  embedding-config <get|set>       get or replace embedding config
  object-namespace <get|set|clear> bind customer object prefix id
  logs --tenant-id ID              query one tenant's logs
  events --tenant-id ID            read one filesystem's change event log
  backup <command>                 backup and restore a tenant; run: drive9 admin tenant backup help

flags:
  --server URL                     server URL (default: active context server)
  --region-code CODE               TiDBCloud Mode region code; ignored when --server is set
  --tenant-id ID                   drive9 tenant id for get/delete/publish/restore-jobs/set-quota/extract-config/embedding-config/object-namespace/logs/events/backup
  --tidbcloud-public-key KEY       TiDB Cloud public key
  --tidbcloud-private-key KEY      TiDB Cloud private key
  --keyword TEXT                   logs: only lines containing this text
  --time-range DURATION            logs: lookback window such as 20m (default 5m, max 30m)
  --limit N                        logs: maximum entries (default 100, max 1000); events: page size (default 50, max 200)
  --type EVENT                     events: repeatable or comma-joined event type
  --status STATUS                  events: started, succeeded, failed, cancelled, skipped
  --author AUTHOR                  events: exact recorded author, e.g. user@example.com
  --author-contains TEXT           events: case-insensitive substring of the author
  --start-time TIME                events: include events at or after this RFC3339 time
  --end-time TIME                  events: include events at or before this RFC3339 time
  --before-id ID                   events: read the page older than this event id
  --all                            events: follow next_before_id and print the whole log
  --max-storage-size Mi            set-quota: max confirmed+reserved storage size in Mi
  --max-file-size Mi               set-quota: max single file size in Mi
  --max-file-count N               set-quota: max confirmed file count; 0 means unlimited
  --max-media-llm-files N          set-quota: max media LLM extract files; non-negative; 0 means unlimited; omit to keep current; requires media extract config
  --max-video-llm-files N          set-quota: max video LLM extract files; non-negative; 0 means unlimited; omit to keep current; requires video extract config
  --tidbcloud-spending-limit N     set-quota: TiDB Cloud Cluster Spending Limit
  --json                           output result as JSON when supported

examples:
  drive9 admin tenant create --region-code aws-ap-southeast-1 \
    --tidbcloud-public-key <public-key> \
    --tidbcloud-private-key <private-key>

  drive9 admin tenant publish --tenant-id tnt_xxx --json \
    --tidbcloud-public-key <public-key> \
    --tidbcloud-private-key <private-key>

  drive9 admin tenant list --page-size 20 \
    --tidbcloud-public-key <public-key> \
    --tidbcloud-private-key <private-key>

  drive9 admin tenant delete --tenant-id tnt_xxx \
    --tidbcloud-public-key <public-key> \
    --tidbcloud-private-key <private-key>

  drive9 admin tenant set-quota --tenant-id tnt_xxx --max-storage-size 102400 \
    --tidbcloud-public-key <public-key> \
    --tidbcloud-private-key <private-key>`
}

func adminTenantCreateUsage() string {
	return `usage: drive9 admin tenant create [flags]

create a TiDBCloud Mode tenant using TiDB Cloud credentials. Optional quota
flags use the same units and validation as "drive9 admin tenant set-quota".
With --from-published A, wait for an independent writable B. Only the original
success returns its Owner key. A replay reports B's current status without a key.
A timeout does not cancel accepted work. Keep the request ID and check restore-jobs.
If the first key was lost, confirm ready and management access to active B, uniquely
identify and revoke that token ID, then use generate-token on B. Never guess.
The local Context is unchanged. A remains permanently read-only.

flags:
  --server URL                     server URL (default: active context server)
  --region-code CODE               TiDBCloud Mode region code; ignored when --server is set
  --tidbcloud-public-key KEY       TiDB Cloud public key
  --tidbcloud-private-key KEY      TiDB Cloud private key
  --max-storage-size Mi            max confirmed+reserved storage size in Mi
  --max-file-size Mi               max single file size in Mi; must not exceed server DRIVE9_MAX_UPLOAD_BYTES
  --max-file-count N               max confirmed file count; 0 means unlimited
  --tidbcloud-spending-limit N     TiDB Cloud Cluster Spending Limit; must be non-negative
  --from-published ID              create a writable successor from published Drive ID A
  --request-id UUID                sourced-create idempotency key (auto-generated;
                                   printed to stderr; reuse after an uncertain outcome)
  --json                           output result as JSON

examples:
  drive9 admin tenant create --region-code aws-ap-southeast-1 \
    --tidbcloud-public-key <public-key> \
    --tidbcloud-private-key <private-key>

  drive9 admin tenant create --max-storage-size 102400 --max-file-size 1024 \
    --tidbcloud-public-key <public-key> \
    --tidbcloud-private-key <private-key>

  drive9 admin tenant create --from-published A --request-id 12345678-1234-4234-a234-123456789abc --json \
    --tidbcloud-public-key <public-key> \
    --tidbcloud-private-key <private-key>`
}

func adminTenantListUsage() string {
	return `usage: drive9 admin tenant list [flags]

flags:
  --server URL                     server URL (default: active context server)
  --region-code CODE               TiDBCloud Mode region code; ignored when --server is set
  --tidbcloud-public-key KEY       TiDB Cloud public key
  --tidbcloud-private-key KEY      TiDB Cloud private key
  --page-size N                    page size; default 10, max 100
  --page N                         page number; default 1
  --include-quota                  include quota in JSON output; text output includes quota columns
  --json                           output result as JSON

examples:
  drive9 admin tenant list --page-size 20 \
    --tidbcloud-public-key <public-key> \
    --tidbcloud-private-key <private-key>

  drive9 admin tenant list --json --include-quota \
    --tidbcloud-public-key <public-key> \
    --tidbcloud-private-key <private-key>`
}

func adminTenantGetUsage() string {
	return `usage: drive9 admin tenant get --tenant-id ID [flags]

show one TiDBCloud Mode tenant. The text output includes quota columns.

flags:
  --server URL                     server URL (default: active context server)
  --region-code CODE               TiDBCloud Mode region code; ignored when --server is set
  --tenant-id ID                   drive9 tenant id
  --tidbcloud-public-key KEY       TiDB Cloud public key
  --tidbcloud-private-key KEY      TiDB Cloud private key
  --json                           output result as JSON

example:
  drive9 admin tenant get --tenant-id tnt_xxx \
    --tidbcloud-public-key <public-key> \
    --tidbcloud-private-key <private-key>`
}

func adminTenantDeleteUsage() string {
	return `usage: drive9 admin tenant delete --tenant-id ID [flags]

delete one TiDBCloud Mode tenant. This requires TiDB Cloud credentials with
cluster label patch permission.

flags:
  --server URL                     server URL (default: active context server)
  --region-code CODE               TiDBCloud Mode region code; ignored when --server is set
  --tenant-id ID                   drive9 tenant id
  --tidbcloud-public-key KEY       TiDB Cloud public key
  --tidbcloud-private-key KEY      TiDB Cloud private key
  --json                           output result as JSON

example:
  drive9 admin tenant delete --tenant-id tnt_xxx \
    --tidbcloud-public-key <public-key> \
    --tidbcloud-private-key <private-key>`
}

func adminTenantPoolUsage() string {
	return `usage: drive9 admin pool <command> [arguments]

commands:
  create --pool-size N             create a tenant pool
  get                              show the tenant pool
  update --pool-size N             update tenant pool size
  delete                           delete the tenant pool's free tenants

flags:
  --server URL                     server URL (default: active context server)
  --region-code CODE               TiDBCloud Mode region code; ignored when --server is set
  --pool-size N                    pool target free tenant count
  --tidbcloud-public-key KEY       TiDB Cloud public key
  --tidbcloud-private-key KEY      TiDB Cloud private key
  --json                           output result as JSON

examples:
  drive9 admin pool create --pool-size 10 \
    --tidbcloud-public-key <public-key> \
    --tidbcloud-private-key <private-key>

  drive9 admin pool get \
    --tidbcloud-public-key <public-key> \
    --tidbcloud-private-key <private-key>

  drive9 admin pool update --pool-size 20 \
    --tidbcloud-public-key <public-key> \
    --tidbcloud-private-key <private-key>

  drive9 admin pool delete \
    --tidbcloud-public-key <public-key> \
    --tidbcloud-private-key <private-key>`
}

func adminTenantPoolCreateUsage() string {
	return `usage: drive9 admin pool create --pool-size N [flags]

create a TiDBCloud Mode tenant pool. New pool clusters are labeled free.

flags:
  --server URL                     server URL (default: active context server)
  --region-code CODE               TiDBCloud Mode region code; ignored when --server is set
  --pool-size N                    number of free tenants to pre-create; must be positive
  --tidbcloud-public-key KEY       TiDB Cloud public key
  --tidbcloud-private-key KEY      TiDB Cloud private key
  --json                           output result as JSON`
}

func adminTenantPoolGetUsage() string {
	return `usage: drive9 admin pool get [flags]

show the TiDBCloud Mode tenant pool.

flags:
  --server URL                     server URL (default: active context server)
  --region-code CODE               TiDBCloud Mode region code; ignored when --server is set
  --tidbcloud-public-key KEY       TiDB Cloud public key
  --tidbcloud-private-key KEY      TiDB Cloud private key
  --json                           output result as JSON`
}

func adminTenantPoolUpdateUsage() string {
	return `usage: drive9 admin pool update --pool-size N [flags]

update TiDBCloud Mode tenant pool size. Increasing creates free tenants;
decreasing deletes newest free tenants.

flags:
  --server URL                     server URL (default: active context server)
  --region-code CODE               TiDBCloud Mode region code; ignored when --server is set
  --pool-size N                    target free tenant count; must be positive
  --tidbcloud-public-key KEY       TiDB Cloud public key
  --tidbcloud-private-key KEY      TiDB Cloud private key
  --json                           output result as JSON`
}

func adminTenantPoolDeleteUsage() string {
	return `usage: drive9 admin pool delete [flags]

delete the TiDBCloud Mode tenant pool's free tenants and remove the pool.

flags:
  --server URL                     server URL (default: active context server)
  --region-code CODE               TiDBCloud Mode region code; ignored when --server is set
  --tidbcloud-public-key KEY       TiDB Cloud public key
  --tidbcloud-private-key KEY      TiDB Cloud private key
  --json                           output result as JSON`
}

func printAdminTenantCreateResponse(out *client.AdminTenantCreateResponse) error {
	if out == nil {
		return fmt.Errorf("admin tenant create response is empty")
	}
	w := tabwriter.NewWriter(os.Stdout, 0, 4, 2, ' ', 0)
	_, _ = fmt.Fprintln(w, "TENANT_ID\tSTATUS\tCLOUD_PROVIDER\tREGION\tAPI_KEY")
	_, _ = fmt.Fprintf(w, "%s\t%s\t%s\t%s\t%s\n",
		out.TenantID,
		out.Status,
		emptyAsDash(out.CloudProvider),
		emptyAsDash(out.Region),
		out.APIKey,
	)
	return w.Flush()
}

func printAdminTenantPoolResponse(out *client.AdminTenantPoolResponse, asJSON bool) error {
	if out == nil {
		return fmt.Errorf("admin tenant pool response is empty")
	}
	if asJSON {
		enc := json.NewEncoder(os.Stdout)
		enc.SetIndent("", "  ")
		return enc.Encode(out)
	}
	w := tabwriter.NewWriter(os.Stdout, 0, 4, 2, ' ', 0)
	_, _ = fmt.Fprintln(w, "POOL_ID\tORGANIZATION_ID\tPOOL_SIZE\tFREE_SIZE\tSTATUS")
	_, _ = fmt.Fprintf(w, "%s\t%s\t%d\t%d\t%s\n",
		out.PoolID,
		emptyAsDash(out.OrganizationID),
		out.PoolSize,
		out.FreeSize,
		out.Status,
	)
	return w.Flush()
}

func printAdminTenantDeleteResponse(out *client.AdminTenantDeleteResponse) error {
	if out == nil {
		return fmt.Errorf("admin tenant delete response is empty")
	}
	w := tabwriter.NewWriter(os.Stdout, 0, 4, 2, ' ', 0)
	_, _ = fmt.Fprintln(w, "TENANT_ID\tSTATUS")
	_, _ = fmt.Fprintf(w, "%s\t%s\n", out.TenantID, out.Status)
	return w.Flush()
}

func emptyAsDash(value string) string {
	value = strings.TrimSpace(value)
	if value == "" {
		return "-"
	}
	return value
}

package cli

// adminTenantTarget is the resolved control-plane target for one admin tenant
// call: the server to talk to, plus the TiDB Cloud credentials and tenant the
// admin routes authorize against.
type adminTenantTarget struct {
	Server     string
	TenantID   string
	PublicKey  string
	PrivateKey string
}

// adminControlPlane is the resolved server plus the TiDB Cloud credential pair
// every admin/control-plane command needs. Commands that name no tenant (create,
// list, pool, object backends, migration) resolve this half only.
type adminControlPlane struct {
	Server     string
	PublicKey  string
	PrivateKey string
}

// resolveAdminControlPlane owns the server and TiDB Cloud credential resolution
// for the admin surface: the region inference, the server fallback chain and the
// environment fallbacks for both key pairs.
func resolveAdminControlPlane(serverFlag, regionCodeFlag, publicKeyFlag, privateKeyFlag string) (adminControlPlane, error) {
	r := ResolveCredentials()
	server, err := quotaServer(serverFlag, regionCodeFlag, r.Server, true)
	if err != nil {
		return adminControlPlane{}, err
	}
	publicKey, privateKey := adminTiDBCloudKeys(publicKeyFlag, privateKeyFlag)
	// The tenant id here is a placeholder: this half only needs the credential
	// requirement, which quotaRequest owns.
	if _, err := quotaRequest("admin", publicKey, privateKey); err != nil {
		return adminControlPlane{}, err
	}
	return adminControlPlane{Server: server, PublicKey: publicKey, PrivateKey: privateKey}, nil
}

// resolveAdminTenantTarget turns the common admin tenant flags into a target.
// It owns the region inference, the environment fallbacks for both credential
// pairs and the "TiDB Cloud credentials are required" check, so a new admin
// tenant command does not grow its own copy of them.
func resolveAdminTenantTarget(serverFlag, regionCodeFlag, tenantID, publicKeyFlag, privateKeyFlag string) (adminTenantTarget, error) {
	controlPlane, err := resolveAdminControlPlane(serverFlag, regionCodeFlag, publicKeyFlag, privateKeyFlag)
	if err != nil {
		return adminTenantTarget{}, err
	}
	req, err := quotaRequest(tenantID, controlPlane.PublicKey, controlPlane.PrivateKey)
	if err != nil {
		return adminTenantTarget{}, err
	}
	return adminTenantTarget{
		Server:     controlPlane.Server,
		TenantID:   req.TenantID,
		PublicKey:  req.PublicKey,
		PrivateKey: req.PrivateKey,
	}, nil
}

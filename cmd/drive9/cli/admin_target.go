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

// resolveAdminTenantTarget turns the common admin tenant flags into a target.
// It owns the region inference, the environment fallbacks for both credential
// pairs and the "TiDB Cloud credentials are required" check, so a new admin
// tenant command does not grow its own copy of them.
func resolveAdminTenantTarget(serverFlag, regionCodeFlag, tenantID, publicKeyFlag, privateKeyFlag string) (adminTenantTarget, error) {
	r := ResolveCredentials()
	server, err := quotaServer(serverFlag, regionCodeFlag, r.Server, true)
	if err != nil {
		return adminTenantTarget{}, err
	}
	publicKey, privateKey := adminTiDBCloudKeys(publicKeyFlag, privateKeyFlag)
	req, err := quotaRequest(tenantID, publicKey, privateKey)
	if err != nil {
		return adminTenantTarget{}, err
	}
	return adminTenantTarget{
		Server:     server,
		TenantID:   req.TenantID,
		PublicKey:  req.PublicKey,
		PrivateKey: req.PrivateKey,
	}, nil
}

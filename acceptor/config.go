package acceptor

// AuthConfig references a service extension by ID.
type AuthConfig struct {
	Authenticator string `mapstructure:"authenticator"`
	TenantHeader  string `mapstructure:"tenant_header"`
}

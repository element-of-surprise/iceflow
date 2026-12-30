//go:build iceflow_local_demo || iceflow_local_seed

package catalog

// localScope fixes the namespace for the offline seed writer and volatile local reader. Neither can select an account.
func localScope() Scope {
	return Scope{Account: "iceflowtest", Container: "warehouse", Prefix: "iceflow"}
}
